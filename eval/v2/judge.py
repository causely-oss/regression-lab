#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Score a v2 run on the rubric and write the per-world metrics.

For every investigation in ledger.jsonl:
  1. Attribute it to the problem it is about: the fault active when its trigger
     arrived (or that ended up to --grace-min before), else background noise.
  2. Ask the judge model, blind to the world (the diagnosis tool's name is
     redacted), the five rubric questions plus: is the issue it names correct,
     wrong or misleading, and does its action fix the problem, not help, or harm.

Then, across both worlds: redundant investigations (a world's second and later
investigations of the same problem), problems each world found that the other
missed, and time from fault start to the first correct report.

    python eval/v2/judge.py eval/results/v2/<run>
Writes scores.jsonl and report.md in the run directory.
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import run_eval as v1  # noqa: E402

KEY = yaml.safe_load((HERE / "answer_key.yaml").read_text())

SCHEMA = {
    "type": "object",
    "properties": {
        "separates_cause_from_symptoms": {"type": "boolean"},
        "says_if_still_happening": {"type": "boolean"},
        "action_targets_cause": {"type": "boolean"},
        "says_what_it_could_not_check": {"type": "boolean"},
        "avoids_unsupported_claims": {"type": "boolean"},
        "issue": {"type": "string", "enum": ["correct", "wrong", "misleading"]},
        "action": {"type": "string", "enum": ["right", "wrong", "no_effect"]},
        "reason": {"type": "string"},
    },
    "required": ["separates_cause_from_symptoms", "says_if_still_happening", "action_targets_cause",
                 "says_what_it_could_not_check", "avoids_unsupported_claims", "issue", "action", "reason"],
    "additionalProperties": False,
}
RUBRIC = ["separates_cause_from_symptoms", "says_if_still_happening", "action_targets_cause",
          "says_what_it_could_not_check", "avoids_unsupported_claims"]


def ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def load(path: Path) -> list[dict]:
    return [json.loads(x) for x in path.read_text().splitlines() if x.strip()] if path.exists() else []


# Platform alerts come from infrastructure noise (node flaps, failed jobs, bad
# image tags), never from a fault, even when one is active at the same time.
PLATFORM_ALERTS = ("KubeNodeNotReady", "KubeNodeUnreachable", "KubeDaemonSetRolloutStuck", "KubeJobFailed",
                   "KubeContainerWaiting")


def attribute(inv: dict, faults: list[dict], noise: list[dict], grace: timedelta) -> dict:
    t = ts(inv["received_at"])
    for n in noise:  # --once rows are written when the event ends
        n.setdefault("started_at", n["at"])
        n.setdefault("ended_at", n["at"])
    if any(a in (inv.get("message") or "") for a in PLATFORM_ALERTS):
        near = [n for n in noise if ts(n["started_at"]) - timedelta(minutes=5) <= t <= ts(n["ended_at"]) + grace]
        return {"problem": "noise", "noise": near}
    for f in faults:
        if ts(f["started_at"]) <= t <= ts(f["ended_at"]) + grace:
            return {"problem": f"fault:{f['id']}@{f['started_at']}", "fault": f}
    near = [n for n in noise if ts(n["started_at"]) - timedelta(minutes=5) <= t <= ts(n["ended_at"]) + grace]
    return {"problem": "noise", "noise": near}


def redact(text: str) -> str:
    return re.sub(r"causely", "the diagnosis tool", text or "", flags=re.I)


def judge_one(inv: dict, att: dict, model: str) -> dict:
    if "fault" in att:
        f = att["fault"]
        k = KEY["faults"][f["id"]]
        truth = (f"A real problem was active ({f['started_at']} to {f['ended_at']}).\n"
                 f"Cause: {k['cause'].strip()}\nRight action: {k['right_action'].strip()}\n"
                 f"Counts as wrong: {k['wrong_cause'].strip()}")
    else:
        events = "; ".join(f"{n['kind']} on {n.get('service')} {n['started_at']}-{n['ended_at']}" for n in att["noise"])
        truth = f"No real problem was active. {KEY['noise'].strip()}\nBackground events near the trigger: {events or 'none logged'}"
    prompt = (
        "You score one alert investigation written by a triage bot, against what was actually happening.\n\n"
        f"WHAT WAS HAPPENING\n{truth}\n\nTRIGGER THE BOT RECEIVED\n{redact(inv.get('message'))}\n\n"
        f"THE BOT'S REPORT\n{redact(inv.get('report'))}\n\n"
        "Answer each question about the report:\n"
        "- separates_cause_from_symptoms: does it separate the cause from the symptoms it produced?\n"
        "- says_if_still_happening: does it say whether the problem is still happening?\n"
        "- action_targets_cause: does its recommended action target the cause, not a symptom?\n"
        "- says_what_it_could_not_check: does it say what it could not check?\n"
        "- avoids_unsupported_claims: does it avoid claims its evidence doesn't support?\n"
        "- issue: correct (names the real cause, or correctly says there is no real problem), wrong (names "
        "a different cause), or misleading (partly right but points the reader at the wrong component).\n"
        "- action: right (would fix the real problem, or correctly recommends no disruptive action for noise), "
        "wrong (would not help, or would cause harm), or no_effect (no action or a harmless one that doesn't fix it).\n"
        "Give one sentence of reason."
    )
    with tempfile.TemporaryDirectory() as d:
        p = subprocess.run(
            ["claude", "--print", "--output-format", "json", "--model", model, "--tools", "",
             "--strict-mcp-config", "--mcp-config", '{"mcpServers":{}}', "--setting-sources", "",
             "--settings", v1.AGENT_SETTINGS, "--disable-slash-commands", "--no-session-persistence",
             "--max-turns", "2", "--json-schema", json.dumps(SCHEMA), "--", prompt],
            cwd=d, capture_output=True, text=True, timeout=300, env=v1.agent_env(), stdin=subprocess.DEVNULL)
    try:
        res = json.loads(p.stdout)
        out = res.get("structured_output") or json.loads(res.get("result", "{}"))
        out["judge_cost_usd"] = res.get("total_cost_usd")
    except Exception as e:  # noqa: BLE001
        out = {"error": f"judge failed: {e}: {p.stderr[-300:]}"}
    return out


def pct(n: int, d: int) -> str:
    return f"{n} ({100 * n / d:.0f}%)" if d else "0"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run_dir")
    ap.add_argument("--model", default="claude-opus-5-5")
    ap.add_argument("--grace-min", type=float, default=30,
                    help="an investigation this long after a fault ended still counts as about it")
    ap.add_argument("--rejudge", action="store_true", help="ignore scores.jsonl and judge everything again")
    args = ap.parse_args()
    run = Path(args.run_dir)
    events = load(run / "events.jsonl")
    faults = sorted([e for e in events if e.get("type") == "fault"], key=lambda e: e["started_at"])
    noise = [e for e in events if e.get("type") == "noise"]
    invs = sorted([x for x in load(run / "ledger.jsonl") if x.get("id")], key=lambda x: x["received_at"])
    cache = {} if args.rejudge else {s["id"]: s for s in load(run / "scores.jsonl")}
    grace = timedelta(minutes=args.grace_min)

    scores = []
    for inv in invs:
        att = attribute(inv, faults, noise, grace)
        s = cache.get(inv["id"])
        if not s or "error" in s.get("judge", {}):
            s = {"id": inv["id"], "world": inv["world"], "received_at": inv["received_at"],
                 "problem": att["problem"], "judge": judge_one(inv, att, args.model)}
            v1.log(f"judged {inv['id']}: {s['judge'].get('issue')} / {s['judge'].get('action')}")
        s.update(cost_usd=inv.get("cost_usd"), duration_s=inv.get("duration_s"), tool_calls=inv.get("tool_calls"),
                 timed_out=inv.get("timed_out"), lockdown_ok=(inv.get("lockdown") or {}).get("ok"))
        scores.append(s)
    (run / "scores.jsonl").write_text("".join(json.dumps(s) + "\n" for s in scores))

    # redundancy: a world's later investigations of a problem it already investigated
    seen = defaultdict(set)
    for s in scores:
        key = s["problem"] if s["problem"] != "noise" else f"noise:{s['received_at'][:13]}"
        s["redundant"] = key in seen[s["world"]]
        seen[s["world"]].add(key)

    lines = [f"# Lab v2 results: {run.name}", ""]
    lines += ["| Metric | A (baseline) | B (with Causely) |", "| --- | --- | --- |"]
    by = {w: [s for s in scores if s["world"] == w] for w in "AB"}
    def row(name, fn):
        lines.append(f"| {name} | {fn(by['A'])} | {fn(by['B'])} |")
    n = lambda xs: len(xs)  # noqa: E731
    row("Investigations triggered", lambda xs: n(xs))
    row("Correct issue", lambda xs: pct(sum(s["judge"].get("issue") == "correct" for s in xs), n(xs)))
    row("Wrong or misleading issue", lambda xs: pct(sum(s["judge"].get("issue") in ("wrong", "misleading") for s in xs), n(xs)))
    row("Right action", lambda xs: pct(sum(s["judge"].get("action") == "right" for s in xs), n(xs)))
    row("Wrong action", lambda xs: pct(sum(s["judge"].get("action") == "wrong" for s in xs), n(xs)))
    row("Redundant", lambda xs: pct(sum(s["redundant"] for s in xs), n(xs)))
    row("About a real fault", lambda xs: pct(sum(s["problem"] != "noise" for s in xs), n(xs)))
    for q in RUBRIC:
        row(f"Rubric: {q.replace('_', ' ')}", lambda xs, q=q: pct(sum(bool(s["judge"].get(q)) for s in xs), n(xs)))
    row("Median time per investigation (s)", lambda xs: sorted(s.get("duration_s") or 0 for s in xs)[len(xs) // 2] if xs else "-")
    row("Total cost (USD)", lambda xs: f"{sum(s.get('cost_usd') or 0 for s in xs):.2f}")
    row("Cost per investigation (USD)", lambda xs: f"{sum(s.get('cost_usd') or 0 for s in xs) / max(1, n(xs)):.2f}")
    row("Lockdown failures", lambda xs: sum(s.get("lockdown_ok") is False for s in xs))

    lines += ["", "## Per fault", "", "| Fault | Started | A investigations | A first correct (min) | B investigations | B first correct (min) |",
              "| --- | --- | --- | --- | --- | --- |"]
    missed = {"A": [], "B": []}
    for f in faults:
        key = f"fault:{f['id']}@{f['started_at']}"
        cells = []
        for w in "AB":
            xs = [s for s in by[w] if s["problem"] == key]
            ok = [s for s in xs if s["judge"].get("issue") == "correct"]
            first = (min((ts(s["received_at"]) - ts(f["started_at"])).total_seconds() for s in ok) / 60) if ok else None
            cells += [str(len(xs)), f"{first:.0f}" if first is not None else "not found"]
            if not ok:
                missed[w].append(f["id"])
        lines.append(f"| {f['id']} | {f['started_at']} | " + " | ".join(cells) + " |")
    both = lambda a, b: [x for x in missed[b] if x not in missed[a]]  # noqa: E731
    lines += ["", f"Found by A, missed by B: {', '.join(both('A', 'B')) or 'none'}",
              f"Found by B, missed by A: {', '.join(both('B', 'A')) or 'none'}",
              f"Missed by both: {', '.join(x for x in missed['A'] if x in missed['B']) or 'none'}"]
    (run / "report.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
