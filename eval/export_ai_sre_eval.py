#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Write the agent sessions of one or more ledgers as an ai-sre-eval dataset
(https://github.com/causely-oss/ai-sre-eval): GenAI traces, gold labels,
a run manifest and dataset.yaml.

Usage: python eval/export_ai_sre_eval.py eval/results/<ledger>.jsonl [more ...] \\
         --name <dataset> [--out DIR] [--causely-skill DIR] [--batch ID]

  --out           default eval/.runtime/ai-sre-eval/<name>
  --causely-skill the skill dir alert-mode runs used; its text goes into arm B's
                  system instructions (checked against the hash each row records)

Then, from an ai-sre-eval checkout:
  uv run ai-sre-eval validate <out>   (free)
  uv run ai-sre-eval prepare  <out>   (free)
  uv run ai-sre-eval judge    <out>   (costs money)
  uv run ai-sre-eval report   <out>

Each trace is the one eval/export_genai_otlp.py writes, plus the attributes
ai-sre-eval reads:
  ai_sre_eval.scenario   the fault id (labels.yaml has one label per fault)
  ai_sre_eval.arm        no-causely (arm A) or causely (arm B)
  ai_sre_eval.run_index  1, 2, ... per scenario and arm, in start order (an alert
                         run is one alert of one injection, so a scenario has
                         several runs per rep)
  ai_sre_eval.batch      --batch, default the dataset name
  ai_sre_eval.config.*   model, tools (the arm's MCP servers), instructions (hash of
                         the system prompt with the cluster name taken out), skill,
                         trigger, max_turns
Rows without a stream file (skipped faults, sessions that never ran) are left out.
Traces hold full tool results, so the default output stays under eval/.runtime/.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from collections import defaultdict
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from export_genai_otlp import attrs, build, instructions  # noqa: E402
from run_eval import ARM_SERVERS, EVAL, ROOT, RUNTIME, skill_text  # noqa: E402

ARMS = {"A": "no-causely", "B": "causely"}
LABELS = EVAL / "ai-sre-eval" / "labels.yaml"


def short_hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("ledgers", nargs="+")
    ap.add_argument("--name", required=True, help="dataset name")
    ap.add_argument("--out", help="dataset dir (default eval/.runtime/ai-sre-eval/<name>)")
    ap.add_argument("--causely-skill", help="the skill dir alert-mode runs used")
    ap.add_argument("--batch", help="ai_sre_eval.batch (default: the dataset name)")
    args = ap.parse_args()
    out = Path(args.out) if args.out else RUNTIME / "ai-sre-eval" / args.name
    traces = out / "traces"
    if traces.exists():
        shutil.rmtree(traces)
    traces.mkdir(parents=True)
    skill = skill_text(args.causely_skill) if args.causely_skill else None

    rows = []
    for path in args.ledgers:
        for line in open(path):
            if line.strip():
                row = json.loads(line)
                stream = ROOT / row["stream_file"] if row.get("stream_file") else None
                if row.get("arm") and not row.get("error") and stream and stream.exists():
                    rows.append((row, stream))
    rows.sort(key=lambda rs: (rs[0]["started_at"], rs[0]["fault"], rs[0]["arm"]))
    if skill and any(r.get("causely_skill") not in (None, short_hash(skill)) for r, _ in rows):
        sys.exit("--causely-skill does not match the skill hash recorded in the ledger rows")
    if not skill and any(r.get("causely_skill") for r, _ in rows):
        sys.exit("some rows ran with a Causely skill: pass the same dir as --causely-skill")

    counter: dict = defaultdict(int)
    manifest, triggers, scenarios = [], defaultdict(set), set()
    for row, stream in rows:
        doc = build(row, stream, skill)
        if doc is None:
            continue
        arm = row["arm"]
        scenario = row["fault"]
        counter[(scenario, arm)] += 1
        cluster = row.get("cluster") or "<cluster>"
        prompt_hash = short_hash(instructions(row, arm, skill).replace(cluster, "<cluster>"))
        trigger = row.get("trigger") or "prompt"
        res = doc["resourceSpans"][0]["resource"]["attributes"]
        res += attrs({
            "ai_sre_eval.scenario": scenario, "ai_sre_eval.arm": ARMS[arm],
            "ai_sre_eval.run_index": counter[(scenario, arm)], "ai_sre_eval.batch": args.batch or args.name,
            "ai_sre_eval.config.model": row.get("model"),
            "ai_sre_eval.config.tools": "+".join(sorted(ARM_SERVERS[arm])),
            "ai_sre_eval.config.instructions": prompt_hash,
            "ai_sre_eval.config.skill": row.get("causely_skill") or "none",
            "ai_sre_eval.config.trigger": trigger,
            "ai_sre_eval.config.max_turns": row.get("max_turns")})
        root = doc["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
        run_id = next(a["value"]["stringValue"] for a in root["attributes"] if a["key"] == "gen_ai.conversation.id")
        (traces / f"{run_id}.json").write_text(json.dumps(doc, indent=1))
        manifest.append({"run_id": run_id, "cost_usd": row.get("cost_usd"), "duration_s": row.get("duration_s"),
                         "finished": "yes" if row.get("result_subtype") == "success" else "no"})
        scenarios.add(scenario)
        triggers[scenario].add(("alert" if trigger == "alerts" else "handoff",
                                "one firing alert from the fault, per run (in the trace's input)"
                                if trigger == "alerts" else row["prompt"].strip()))

    gold = yaml.safe_load(LABELS.read_text())
    tiers = {f["id"]: f["tier"] for f in yaml.safe_load((EVAL / "prompts.yaml").read_text())["faults"]}
    labels = {}
    for scenario in sorted(scenarios):
        kinds = sorted(triggers[scenario])
        label = {"trigger": {"type": kinds[0][0], "text": kinds[0][1] if len(kinds) == 1
                             else "; ".join(t for _, t in kinds)},
                 "tier": {"healthy": "gold_healthy"}.get(tiers.get(scenario), "gold_injected"), **gold[scenario]}
        labels[scenario] = label
    (out / "labels.yaml").write_text(
        "# Written by eval/export_ai_sre_eval.py from eval/ai-sre-eval/labels.yaml.\n"
        + yaml.safe_dump(labels, sort_keys=False, allow_unicode=True, width=110))
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1))
    (out / "dataset.yaml").write_text(yaml.safe_dump({
        "name": args.name, "traces": "traces", "trace_glob": "*.json", "labels": "labels.yaml",
        "manifest": "manifest.json",
        "arms": {"causely": "With Causely MCP", "no-causely": "Without Causely"},
        "compare": ["causely", "no-causely"],
        # Arm B has the Causely server, a first step that points at it, and (alert mode) the skill.
        "factor": ["tools", "instructions", "skill"],
        "not_asked": ["A4"],  # the task asks for root cause, evidence, impact and fix, not the expected effect
    }, sort_keys=False))
    print(f"wrote {len(manifest)} traces, {len(labels)} labels to {out}")
    for (scenario, arm), n in sorted(counter.items()):
        print(f"  {scenario:34} {ARMS[arm]:11} {n} runs")


if __name__ == "__main__":
    main()
