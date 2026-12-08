#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Summarize an eval ledger (eval/results/ledger_*.jsonl) as an A vs B table.

Grades come from run_eval.py's blind grader (Correct / Partial / Wrong); there
is no interactive scoring any more.

Usage: python eval/report.py eval/results/ledger_<run>.jsonl [more ledgers ...]

Several ledgers (e.g. one per cluster when the faults are split) are merged
into one table.
"""
import json
import sys
from collections import defaultdict
from statistics import mean


def main() -> None:
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    rows = [json.loads(l) for path in sys.argv[1:] for l in open(path) if l.strip()]
    clusters = sorted({r.get("cluster", "?") for r in rows})
    print(f"ledgers: {len(sys.argv) - 1}  rows: {len(rows)}  clusters: {', '.join(clusters)}\n")
    errors = [r for r in rows if r.get("error")]
    rows = [r for r in rows if not r.get("error")]
    groups = defaultdict(list)
    for r in rows:
        groups[(r["fault"], r["arm"])].append(r)
    hdr = f"{'fault':34} {'arm':3} {'n':>2} {'C/P/W':>7} {'turns':>6} {'calls':>6} {'min':>6} {'$':>6} {'1stCausely':>10} {'leaks':>5}"
    print(hdr)
    print("-" * len(hdr))
    for (fault, arm), rs in sorted(groups.items()):
        v = [r.get("grade", {}).get("verdict") for r in rs]
        cpw = f"{v.count('Correct')}/{v.count('Partial')}/{v.count('Wrong')}"
        fc = [r["first_causely_call_position"] for r in rs if r.get("first_causely_call_position")]
        print(f"{fault:34} {arm:3} {len(rs):>2} {cpw:>7} "
              f"{mean(r['turns'] or 0 for r in rs):>6.1f} {mean(r['tool_calls'] for r in rs):>6.1f} "
              f"{mean(r['duration_s'] for r in rs) / 60:>6.1f} {mean(r['cost_usd'] or 0 for r in rs):>6.2f} "
              f"{(mean(fc) if fc else 0):>10.1f} {sum(sum(r['leak_hits'].values()) for r in rs):>5}")
    for arm in sorted({r["arm"] for r in rows}):
        rs = [r for r in rows if r["arm"] == arm]
        c = sum(r.get("grade", {}).get("verdict") == "Correct" for r in rs)
        print(f"\nArm {arm}: {c}/{len(rs)} correct, mean ${mean(r['cost_usd'] or 0 for r in rs):.2f}, "
              f"mean {mean(r['duration_s'] for r in rs) / 60:.1f} min, "
              f"lockdown violations {sum(not r['lockdown']['ok'] for r in rs)}")
    if errors:
        print(f"\n{len(errors)} runs skipped: " + ", ".join(f"{e['fault']} ({e['error']})" for e in errors))


if __name__ == "__main__":
    main()
