#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Restrict the runtime config endpoint to loopback and keep it out of telemetry.

Applied to generate_services.py's templates and to the committed Go sources
(the generator has drifted from the committed files, see k8s/patch-otel-*.py,
so a full regeneration is not byte-faithful). Idempotent.

  * adminConfigHandler answers only requests from 127.0.0.0/8 or ::1; anything
    else gets a plain 404, indistinguishable from an unknown route.
  * otelhttp's filter skips /admin/ so no span, span attribute or OTLP metric
    is emitted for config calls.
  * The inventory consumer pause/resume log lines are removed.
"""
from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SERVICES = ROOT / "environment" / "services"
GENERATOR = ROOT / "generate_services.py"

GUARD_FN = '''
// isLoopback reports whether the request originated inside the pod.
func isLoopback(r *http.Request) bool {
\ta := r.RemoteAddr
\treturn strings.HasPrefix(a, "127.") || strings.HasPrefix(a, "[::1]:")
}
'''

FILTER_OLD = 'return r.URL.Path != "/metrics" && r.URL.Path != "/health"'
FILTER_NEW = 'return r.URL.Path != "/metrics" && r.URL.Path != "/health" && !strings.HasPrefix(r.URL.Path, "/admin/")'

PAUSE_LOG = re.compile(r'\n[ \t]*(?:\\t)*log\.Printf\("WARN: Kafka consumer (?:PAUSED|RESUMED)"\)')


def patch_text(src: str, escaped: bool) -> str:
    """escaped=True for the generator, where tabs are written as \\t."""
    tab = "\\t" if escaped else "\t"
    guard = GUARD_FN.replace("\\t", tab)
    # 1. guard at the top of adminConfigHandler
    head = "func adminConfigHandler(w http.ResponseWriter, r *http.Request) {\n"
    check = f"{tab}if !isLoopback(r) {{\n{tab}{tab}http.NotFound(w, r)\n{tab}{tab}return\n{tab}}}\n"
    if head in src and "isLoopback(r)" not in src:
        # every template / file that defines the handler gets its own helper
        src = src.replace(head, guard.lstrip("\n") + "\n" + head + check)
    elif head in src and "func isLoopback" not in src:
        sys.exit("guard present without helper; refusing")
    # 2. otelhttp filter
    if "!strings.HasPrefix(r.URL.Path, \"/admin/\")" not in src:
        src = src.replace(FILTER_OLD, FILTER_NEW)
    # 3. pause/resume log lines
    src = PAUSE_LOG.sub("", src)
    return src


def main() -> None:
    # Optional argument: a services directory to patch instead of this repo's
    # (used by eval/run_eval.py on a neutral-branch export before building).
    services = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else SERVICES
    changed = []
    for f in sorted(services.glob("*/main.go")):
        old = f.read_text()
        new = patch_text(old, escaped=False)
        if new != old:
            f.write_text(new)
            changed.append(str(f))
    if services != SERVICES:
        print(f"patched {len(changed)} files")
        return
    g_old = GENERATOR.read_text()
    g_new = patch_text(g_old, escaped=True)
    if g_new != g_old:
        GENERATOR.write_text(g_new)
        changed.append(str(GENERATOR))
    print(f"patched {len(changed)} files")
    for c in changed:
        print("  ", c)


if __name__ == "__main__":
    main()
