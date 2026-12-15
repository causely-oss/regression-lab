#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Turn the agent sessions of a run into OTLP/JSON traces that follow the
OpenTelemetry GenAI semantic conventions (gen-ai-dev, as read by agentevals).

Usage: python eval/export_genai_otlp.py eval/results/<ledger>.jsonl [more ledgers ...]
       [--out DIR]   (default eval/.runtime/traces)

One file per session, <cluster>-<stream file name>.otlp.json, holding one trace:

  invoke_agent arm-<A|B>   root; system instructions, the task, the final report,
                           summed token usage, lab.* attributes (fault, arm,
                           cluster, grade, ...)
    chat <model>           one per model response: input and cache token
                           counts, finish reason, output messages (text and
                           tool_call parts). No output token count: the CLI's
                           per-event usage is the one from the start of the
                           stream, so it undercounts. The root carries the
                           session's real totals.
    execute_tool <tool>    one per tool call: name, call id, arguments, result;
                           MCP tools carry mcp.server.name

Timing is real: the claude CLI stamps every assistant and user event in its
stream-json output. A chat span runs from the event before the response (the
last tool result, or the session start) to the response's last event; a tool
span from the tool_use event to its tool_result. The session starts at the
ledger's started_at and ends after the result's duration_ms.

Rows without a stream file (baseline not clean, sessions that never ran) are
skipped. Traces hold full tool results, so they stay under eval/.runtime/.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_eval import CAUSELY_WINDOW_MIN, NAMESPACE, ROOT, RUNTIME, first_step, platform, server_of, skill_text, tool_result_text  # noqa: E402

PROVIDER = "anthropic"
CLIENT, INTERNAL = 3, 1


def ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def nanos(t: datetime) -> str:
    return str(int(t.timestamp() * 1_000_000_000))


def hexid(seed: str, n: int) -> str:
    """Deterministic ids, so re-exporting a session gives the same trace."""
    return hashlib.sha256(seed.encode()).hexdigest()[: n * 2]


def val(v):
    if isinstance(v, bool):
        return {"boolValue": v}
    if isinstance(v, int):
        return {"intValue": str(v)}
    if isinstance(v, float):
        return {"doubleValue": v}
    if isinstance(v, (list, tuple)):
        if any(isinstance(x, (dict, list)) for x in v):  # structured GenAI messages travel as JSON strings
            return {"stringValue": json.dumps(v, default=str)}
        return {"arrayValue": {"values": [val(x) for x in v]}}
    return {"stringValue": v if isinstance(v, str) else json.dumps(v, default=str)}


def attrs(d: dict) -> list:
    return [{"key": k, "value": val(v)} for k, v in d.items() if v is not None]


def msg(role: str, parts: list, finish: str | None = None) -> dict:
    m = {"role": role, "parts": parts}
    if finish:
        m["finish_reason"] = finish
    return m


def usage_of(u: dict) -> dict:
    cr = u.get("cache_read_input_tokens") or 0
    cw = u.get("cache_creation_input_tokens") or 0
    return {"i": (u.get("input_tokens") or 0) + cr + cw,  # gen_ai input tokens include cached ones
            "o": u.get("output_tokens") or 0, "cr": cr, "cw": cw}


def usage_attrs(u: dict) -> dict:
    return {"gen_ai.usage.input_tokens": u["i"], "gen_ai.usage.output_tokens": u["o"],
            "gen_ai.usage.cache_read.input_tokens": u["cr"],
            "gen_ai.usage.cache_creation.input_tokens": u["cw"]}


# Arm B's first step before rows recorded their system prompt (runs up to Dec 2026):
# Causely's diagnosis was a hypothesis to verify, and both arms shared the
# "trace it yourself" line.
LEGACY_PLATFORM_LINE = "Use tools systematically: identify what is unhealthy first, then trace to root cause.\n"
LEGACY_B = {
    "prompt": ("Start with Causely: get the active diagnoses in the '{ns}' namespace of the '{c}' cluster "
               "that started in the last {w} minutes, take the one related to the reported symptom as your "
               "leading hypothesis, then verify it with Kubernetes and Grafana before you answer. If Causely "
               "has nothing relevant, start with the reported symptom and trace its dependencies."),
    "alerts": ("You were paged by an alert from the '{ns}' namespace of the '{c}' cluster. Investigate it by "
               "following the causely-alert-triage skill below. Answer in the sections the user asks for, "
               "not the skill's output format."),
    "alerts_noskill": ("Start with Causely: find the alert you were paged with using get_alerts (in the "
                       "'{ns}' namespace of the '{c}' cluster) and call investigate_alert on it. Take the issue "
                       "Causely linked to it as your leading hypothesis, then verify it with Kubernetes and "
                       "Grafana before you answer. If the alert has no linked issue, get the active diagnoses "
                       "in that namespace and cluster that started in the last {w} minutes and take the one "
                       "related to the alert; if Causely has nothing relevant, start with the alert and trace "
                       "its dependencies."),
}


def instructions(row: dict, arm: str, skill: str | None = None) -> str:
    """The system prompt the session ran with: recorded in the row since rows carry
    it; for older rows, rebuilt with the wording those runs used."""
    if row.get("system_prompt"):
        return row["system_prompt"]
    cluster = row.get("cluster") or "<cluster>"
    trigger = row.get("trigger") or "prompt"
    has_skill = bool(arm == "B" and row.get("causely_skill"))
    base = platform(cluster, "A")  # both arms had the arm A preamble then
    if arm == "B":
        legacy = LEGACY_B[("alerts" if has_skill else "alerts_noskill") if trigger == "alerts" else "prompt"]
        step = legacy.format(ns=NAMESPACE, c=cluster, w=CAUSELY_WINDOW_MIN)
    else:
        step = first_step(arm, cluster, trigger)
    text = f"{base}\n{step}"
    if has_skill and skill:
        text += "\n\n" + skill
    return text


def build(row: dict, stream: Path, skill: str | None = None) -> dict | None:
    events = []
    for line in stream.read_text().splitlines():
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    init = next((e for e in events if e.get("type") == "system" and e.get("subtype") == "init"), {})
    result = next((e for e in events if e.get("type") == "result"), {})
    session = result.get("session_id") or init.get("session_id") or stream.stem
    model = init.get("model") or row.get("model")
    arm = row["arm"]
    tid = hexid(session, 16)
    root_id = hexid(session + "/root", 8)

    stamped = [e for e in events if e.get("timestamp")]
    t0 = ts(row["started_at"]) if row.get("started_at") else (ts(stamped[0]["timestamp"]) if stamped else None)
    if t0 is None:
        return None
    t_end = t0 + timedelta(milliseconds=result.get("duration_ms") or 0)
    if stamped:
        t_end = max(t_end, ts(stamped[-1]["timestamp"]))

    spans = []

    def span(name, start, end, a, parent=root_id, error=None, kind=CLIENT):
        s = {"traceId": tid, "spanId": hexid(f"{session}/{name}/{len(spans)}", 8), "parentSpanId": parent,
             "name": name, "kind": kind, "startTimeUnixNano": nanos(start),
             "endTimeUnixNano": nanos(max(end, start)), "attributes": attrs(a)}
        if error:
            s["status"] = {"code": 2, "message": error}
            s["attributes"] += attrs({"error.type": error})
        spans.append(s)

    # Group assistant events by message id (the CLI emits one event per content
    # block, all carrying the message's usage); note when each response began.
    responses, order = {}, []
    last_t = t0
    uses, results = {}, {}
    for e in events:
        t = e.get("type")
        et = ts(e["timestamp"]) if e.get("timestamp") else None
        if t == "assistant":
            m = e.get("message", {})
            mid = m.get("id") or f"anon-{len(order)}"
            if mid not in responses:
                responses[mid] = {"start": last_t, "end": et or last_t, "blocks": [], "usage": {}, "stop": None}
                order.append(mid)
            r = responses[mid]
            r["end"] = et or r["end"]
            r["usage"] = m.get("usage") or r["usage"]
            r["stop"] = m.get("stop_reason") or r["stop"]
            for b in m.get("content", []):
                r["blocks"].append(b)
                if b.get("type") == "tool_use":
                    uses[b["id"]] = (b, et or r["end"])
        elif t == "user":
            content = e.get("message", {}).get("content", [])
            for b in content if isinstance(content, list) else []:
                if isinstance(b, dict) and b.get("type") == "tool_result":
                    results[b.get("tool_use_id")] = (b, et or last_t)
            if et:
                last_t = et

    for mid in order:
        r = responses[mid]
        parts, n_tools = [], 0
        for b in r["blocks"]:
            if b.get("type") == "text" and b.get("text"):
                parts.append({"type": "text", "content": b["text"]})
            elif b.get("type") == "thinking" and b.get("thinking"):
                parts.append({"type": "reasoning", "content": b["thinking"]})
            elif b.get("type") == "tool_use":
                n_tools += 1
                parts.append({"type": "tool_call", "id": b["id"], "name": b["name"], "arguments": b.get("input")})
        finish = "tool_call" if n_tools else {"max_tokens": "length"}.get(r["stop"], "stop")
        u = usage_attrs(usage_of(r["usage"]))
        u.pop("gen_ai.usage.output_tokens")
        span(f"chat {model}", r["start"], r["end"], {
            "gen_ai.operation.name": "chat", "gen_ai.provider.name": PROVIDER,
            "gen_ai.request.model": model, "gen_ai.response.model": model, "gen_ai.response.id": mid,
            "gen_ai.response.finish_reasons": [finish], **u,
            "gen_ai.output.messages": [msg("assistant", parts, finish)] if parts else None})

    for uid, (b, start) in uses.items():
        res, end = results.get(uid, (None, start))
        server = server_of(b["name"])
        a = {"gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": b["name"], "gen_ai.tool.call.id": uid,
             "gen_ai.tool.type": "extension" if server != "builtin" else "function",
             "gen_ai.tool.call.arguments": b.get("input"),
             "gen_ai.tool.call.result": tool_result_text(res) if res else None}
        if server != "builtin":
            a["mcp.server.name"] = server
        span(f"execute_tool {b['name']}", start, end, a, kind=INTERNAL,
             error="tool_error" if res and res.get("is_error") else ("no_result" if not res else None))

    report = result.get("result") or ""
    grade = row.get("grade") or {}
    root = {"traceId": tid, "spanId": root_id, "name": f"invoke_agent arm-{arm}", "kind": CLIENT,
            "startTimeUnixNano": nanos(t0), "endTimeUnixNano": nanos(t_end),
            "attributes": attrs({
                "gen_ai.operation.name": "invoke_agent", "gen_ai.provider.name": PROVIDER,
                "gen_ai.agent.name": f"arm-{arm}", "gen_ai.conversation.id": session,
                "gen_ai.request.model": model,
                "gen_ai.system_instructions": [{"type": "text", "content": instructions(row, arm, skill)}],
                "gen_ai.input.messages": [msg("user", [{"type": "text", "content": row.get("prompt", "")}])],
                "gen_ai.output.messages": [msg("assistant", [{"type": "text", "content": report}], "stop")]
                if report else None,
                **usage_attrs(usage_of(result.get("usage") or {})),
                "lab.run_id": row.get("run_id"), "lab.fault": row.get("fault"), "lab.tier": row.get("tier"),
                "lab.arm": arm, "lab.rep": row.get("rep"), "lab.cluster": row.get("cluster"),
                "lab.minutes_from_injection": row.get("minutes_from_injection"),
                "lab.grade": grade.get("verdict"), "lab.grade_reason": grade.get("reason"),
                "lab.cost_usd": result.get("total_cost_usd"), "lab.turns": result.get("num_turns"),
                "lab.leak_hits": json.dumps(row.get("leak_hits") or {}),
                "lab.lockdown_ok": (row.get("lockdown") or {}).get("ok")}),
            }
    if result.get("is_error"):
        root["status"] = {"code": 2, "message": str(result.get("subtype"))}
    spans.insert(0, root)
    for s in spans[1:]:  # every child under the root, in time order
        s["parentSpanId"] = root_id
    spans[1:] = sorted(spans[1:], key=lambda s: int(s["startTimeUnixNano"]))
    resource = {"attributes": attrs({
        "service.name": "regression-lab-eval", "service.instance.id": session,
        "agentevals.session_name": f"{row.get('fault')}-r{row.get('rep')}-{arm}"})}
    return {"resourceSpans": [{"resource": resource, "scopeSpans": [
        {"scope": {"name": "regression-lab.export_genai_otlp"}, "spans": spans}]}]}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("ledgers", nargs="+")
    ap.add_argument("--out", default=str(RUNTIME / "traces"))
    ap.add_argument("--causely-skill", help="the skill dir the runs used (its text goes into arm B's system "
                    "instructions for rows that record a causely_skill)")
    args = ap.parse_args()
    skill = skill_text(args.causely_skill) if args.causely_skill else None
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    n = skipped = 0
    for path in args.ledgers:
        for line in open(path):
            if not line.strip():
                continue
            row = json.loads(line)
            stream = ROOT / row["stream_file"] if row.get("stream_file") else None
            if row.get("error") or not stream or not stream.exists():
                skipped += 1
                continue
            doc = build(row, stream, skill)
            if doc is None:
                skipped += 1
                continue
            dest = out / f"{row.get('cluster') or 'cluster'}-{stream.stem}.otlp.json"
            dest.write_text(json.dumps(doc, indent=1))
            n += 1
            spans = doc["resourceSpans"][0]["scopeSpans"][0]["spans"]
            print(f"  {dest.name}  {len(spans)} spans")
    print(f"wrote {n} traces to {out}" + (f" ({skipped} rows skipped)" if skipped else ""))


if __name__ == "__main__":
    main()
