#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Lab v2: two triage bots watch one noisy cluster over a window.

  World A (baseline)     woken by every new Alertmanager alert group; Grafana + Kubernetes.
  World B (with Causely) woken by every Causely webhook notification; + the Causely MCP.

One process does it all, from the operator machine:
  - an HTTP receiver for both trigger streams (Grafana -> /alertmanager, the Causely
    mediator's generic webhook -> /causely), each authenticated with a bearer token;
  - background noise for the whole run (eval/v2/lab.py NOISE);
  - after the warm-up, faults at random times across the window, one at a time;
  - a worker pool per world that runs one agent session per trigger.

Everything is logged under eval/results/v2/<run>/: events.jsonl (faults and noise:
the judge's answer key), triggers.jsonl (every notification received),
ledger.jsonl (one row per investigation) and streams/. Score it with judge.py.

    python eval/v2/run_v2.py --cluster <name> --kube-context kind-<name> --kind-cluster <name> \
        --warmup-min 360 --hours 48 --receiver-token-file <file>
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import queue
import random
import signal
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))
import run_eval as v1  # noqa: E402
import lab  # noqa: E402
import prompts  # noqa: E402

RESULTS = v1.RESULTS / "v2"


def now() -> datetime:
    return datetime.now(timezone.utc)


def iso(t: datetime | None = None) -> str:
    return (t or now()).strftime("%Y-%m-%dT%H:%M:%SZ")


class Log:
    def __init__(self, path: Path):
        self.path, self.lock = path, threading.Lock()

    def write(self, row: dict) -> None:
        with self.lock, self.path.open("a") as f:
            f.write(json.dumps({"at": iso(), **row}) + "\n")


class Run:
    def __init__(self, args):
        self.args = args
        self.dir = RESULTS / args.run_id
        (self.dir / "streams").mkdir(parents=True, exist_ok=True)
        self.events = Log(self.dir / "events.jsonl")
        self.triggers = Log(self.dir / "triggers.jsonl")
        self.ledger = Log(self.dir / "ledger.jsonl")
        self.stop = threading.Event()
        self.window_open = threading.Event()
        self.window_end: datetime | None = None
        self.active_touch: set = set()
        self.q = {"A": queue.Queue(), "B": queue.Queue()}
        self.seen: dict[str, datetime] = {}
        self.active_groups: set = set()
        self.lock = threading.Lock()
        self.spent = 0.0
        self.token = Path(args.receiver_token_file).read_text().strip()
        self.env = env = v1.Env(args)
        self.cluster = lab.Cluster(args.kube_context, env.env)
        self.mcp = None if (args.no_agents or args.self_test) else v1.Mcp(args, env)

    # ── triggers ────────────────────────────────────────────────────────────
    def on_alertmanager(self, p: dict) -> None:
        key = p.get("groupKey") or json.dumps(p.get("groupLabels"), sort_keys=True)
        firing = p.get("status") == "firing"
        with self.lock:
            new = firing and key not in self.active_groups
            if firing:
                self.active_groups.add(key)
            else:
                self.active_groups.discard(key)
        self.triggers.write({"world": "A", "key": key, "status": p.get("status"), "new": new,
                             "in_window": self.window_open.is_set(), "payload": p})
        if new and self.window_open.is_set() and not self.stop.is_set():
            self.q["A"].put({"world": "A", "key": key, "received_at": iso(),
                             "message": prompts.alertmanager_message(p)})

    def on_causely(self, p: dict) -> None:
        if p.get("objectId"):
            key = f"{p.get('object_type')}:{p['objectId']}"
        else:
            al = p.get("alertLabels") or p.get("labels") or {}
            key = "alert:" + hashlib.sha1(json.dumps([p.get("alertName") or p.get("name"), al],
                                                     sort_keys=True).encode()).hexdigest()[:16]
        cleared = p.get("type") == "ProblemCleared"
        with self.lock:
            last = self.seen.get(key)
            new = not cleared and (last is None or now() - last > timedelta(hours=12))
            if new:
                self.seen[key] = now()
        self.triggers.write({"world": "B", "key": key, "type": p.get("type"), "new": new,
                             "in_window": self.window_open.is_set(), "payload": p})
        if new and self.window_open.is_set() and not self.stop.is_set():
            self.q["B"].put({"world": "B", "key": key, "received_at": iso(),
                             "message": prompts.causely_message(p, self.args.cluster)})

    def serve(self) -> ThreadingHTTPServer:
        run = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):  # quiet
                pass

            def do_POST(self):
                if self.headers.get("Authorization", "") not in (f"Bearer {run.token}", run.token):
                    self.send_response(401)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()
                self.wfile.flush()
                try:
                    p = json.loads(body or b"{}")
                except json.JSONDecodeError:
                    run.triggers.write({"error": "bad json", "path": self.path, "body": body[:500].decode("utf-8", "replace")})
                    return
                if self.path.startswith("/alertmanager"):
                    run.on_alertmanager(p)
                elif self.path.startswith("/causely"):
                    for item in p if isinstance(p, list) else [p]:
                        run.on_causely(item)

        srv = ThreadingHTTPServer((self.args.listen, self.args.port), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        v1.log(f"receiver on {self.args.listen}:{self.args.port} (/alertmanager, /causely)")
        return srv

    # ── agents ──────────────────────────────────────────────────────────────
    def worker(self, world: str) -> None:
        while not (self.stop.is_set() and self.q[world].empty()):
            try:
                t = self.q[world].get(timeout=5)
            except queue.Empty:
                continue
            if self.spent >= self.args.max_cost_usd:
                self.ledger.write({**t, "skipped": "cost cap reached"})
                continue
            self.investigate(t)

    def investigate(self, t: dict) -> None:
        world = t["world"]
        inv_id = f"{world}-{now():%m%d-%H%M%S}-{random.randint(100, 999)}"
        stream = self.dir / "streams" / f"{inv_id}.jsonl"
        cmd = [
            "claude", "--print", "--output-format", "stream-json", "--verbose",
            "--model", self.args.model, "--max-turns", str(self.args.max_turns),
            "--no-session-persistence", "--strict-mcp-config", "--mcp-config", str(self.mcp.paths[world]),
            "--setting-sources", "", "--settings", v1.AGENT_SETTINGS, "--tools", "",
            "--disallowedTools", ",".join(v1.DENY_TOOLS), "--permission-mode", "bypassPermissions",
            "--append-system-prompt", prompts.system_prompt(world, self.args.cluster),
            "--disable-slash-commands", "--", t["message"],
        ]
        started = now()
        with tempfile.TemporaryDirectory() as d, stream.open("w") as out:
            try:
                subprocess.run(cmd, cwd=d, stdout=out, stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL,
                               env=v1.agent_env(), timeout=self.args.session_timeout_min * 60)
                timed_out = False
            except subprocess.TimeoutExpired:
                timed_out = True
        parsed = v1.parse_stream(stream, world)
        with self.lock:
            self.spent += parsed.get("cost_usd") or 0
        self.ledger.write({"id": inv_id, **t, "started_at": iso(started), "ended_at": iso(),
                           "timed_out": timed_out, "model": self.args.model, **parsed})
        v1.log(f"   {inv_id} done: {parsed.get('tool_calls')} calls, ${parsed.get('cost_usd') or 0:.2f} "
               f"(total ${self.spent:.2f})")

    # ── faults and noise ────────────────────────────────────────────────────
    def noise_loop(self, kind: str) -> None:
        fn, mean = lab.NOISE[kind]
        while not self.stop.is_set():
            if self.stop.wait(random.expovariate(1 / (mean * 60))):
                return
            with self.lock:
                avoid = set(self.active_touch)
            start = iso()
            try:
                ev = fn(self.cluster, avoid)
            except Exception as e:  # noqa: BLE001
                ev = {"kind": kind, "error": str(e)[:300]}
            if ev:
                self.events.write({"type": "noise", "started_at": start, "ended_at": iso(), **ev})

    def fault_loop(self) -> None:
        faults = lab.all_faults()
        rng = random.Random(self.args.seed)
        rng.shuffle(faults)
        skip = set((self.args.skip_faults or "").split(","))
        faults = [f for f in faults if f.id not in skip][: self.args.faults]
        slot = self.args.hours * 3600 / max(1, len(faults))
        t0 = time.time()
        for i, f in enumerate(faults):
            latest = slot - f.minutes * 60 - self.args.cooldown_min * 60
            at = t0 + i * slot + rng.uniform(0, max(0, latest))
            if self.stop.wait(max(0, at - time.time())):
                return
            self.run_fault(f)

    def run_fault(self, f: lab.Fault) -> None:
        with self.lock:
            self.active_touch |= f.touches
        start = now()
        detail, err = {}, None
        try:
            detail = f.start(self.cluster) or {}
            v1.log(f"FAULT {f.id} started ({f.culprit}, {f.minutes:.0f} min)")
            end = time.time() + f.minutes * 60
            while time.time() < end and not self.stop.is_set():
                self.stop.wait(30)
                try:
                    f.tick(self.cluster, time.time() - start.timestamp())
                except Exception as e:  # noqa: BLE001
                    v1.log(f"   tick {f.id}: {e}")
        except Exception as e:  # noqa: BLE001
            err = str(e)[:400]
            v1.log(f"FAULT {f.id} failed: {err}")
        finally:
            try:
                f.stop(self.cluster)
            except Exception as e:  # noqa: BLE001
                err = (err or "") + f" | restore failed: {e}"[:300]
            with self.lock:
                self.active_touch -= f.touches
            self.events.write({"type": "fault", "id": f.id, "culprit": f.culprit, "started_at": iso(start),
                               "ended_at": iso(), "detail": detail, "error": err})
            v1.log(f"FAULT {f.id} restored")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cluster", required=True, help="cluster name as Causely knows it")
    ap.add_argument("--kube-context", required=True)
    ap.add_argument("--kind-cluster")
    ap.add_argument("--run-id", default=f"pilot-{datetime.now():%Y%m%d-%H%M}")
    ap.add_argument("--warmup-min", type=float, default=360, help="Causely's watch time before the window opens")
    ap.add_argument("--hours", type=float, default=48, help="length of the window")
    ap.add_argument("--faults", type=int, default=10)
    ap.add_argument("--cooldown-min", type=float, default=30, help="minimum quiet gap after each fault")
    ap.add_argument("--seed", type=int)
    ap.add_argument("--no-noise", action="store_true")
    ap.add_argument("--skip-faults", help="comma-separated fault ids already run (when restarting a pilot)")
    ap.add_argument("--noise-only", help="comma-separated noise kinds: run only these, for --hours, into an "
                                         "existing --run-id (no receiver, faults or agents)")
    ap.add_argument("--once", help="fire one noise event of this kind now and exit (to check its alerts)")
    ap.add_argument("--no-agents", action="store_true", help="log triggers, run no investigations")
    ap.add_argument("--self-test", action="store_true",
                    help="inject and restore every fault once, --self-test-min each, then exit (no agents)")
    ap.add_argument("--self-test-min", type=float, default=1.5)
    ap.add_argument("--only", help="comma-separated fault ids for --self-test")
    ap.add_argument("--listen", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8787)
    ap.add_argument("--receiver-token-file", required=True)
    ap.add_argument("--workers", type=int, default=3, help="concurrent investigations per world")
    ap.add_argument("--max-cost-usd", type=float, default=300)
    ap.add_argument("--model", default="claude-sonnet-5-5")
    ap.add_argument("--max-turns", type=int, default=40)
    ap.add_argument("--session-timeout-min", type=float, default=20)
    ap.add_argument("--grafana-url", default="http://localhost:3000")
    ap.add_argument("--prometheus-url", default="http://localhost:9090")
    ap.add_argument("--causely-url", default="https://api.causely.app/mcp")
    ap.add_argument("--grafana-mcp-bin")
    ap.add_argument("--k8s-mcp-bin")
    ap.add_argument("--npx-bin")
    args = ap.parse_args()

    if args.noise_only or args.once:
        args.no_agents = True
        run = Run(args)
        kinds = [args.once] if args.once else args.noise_only.split(",")
        unknown = [k for k in kinds if k not in lab.NOISE]
        if unknown:
            raise SystemExit(f"unknown noise kinds: {unknown}")
        if args.once:
            start = iso()
            ev = lab.NOISE[args.once][0](run.cluster, set())
            run.events.write({"type": "noise", "started_at": start, "ended_at": iso(), **(ev or {})})
            v1.log(f"noise: {ev}")
            return
        signal.signal(signal.SIGINT, lambda *_: run.stop.set())
        signal.signal(signal.SIGTERM, lambda *_: run.stop.set())
        ts = [threading.Thread(target=run.noise_loop, args=(k,), daemon=True) for k in kinds]
        for t in ts:
            t.start()
        v1.log(f"noise only ({', '.join(kinds)}) into {run.dir} for {args.hours:.1f} h")
        run.stop.wait(args.hours * 3600)
        run.stop.set()
        for t in ts:
            t.join(timeout=1500)
        return
    if not (args.no_agents or args.self_test):
        v1.preflight_login(args.model)
    run = Run(args)
    (run.dir / "config.json").write_text(json.dumps(
        {k: v for k, v in vars(args).items() if "token" not in k}, indent=2))
    run.events.write({"type": "run", "event": "start", "warmup_min": args.warmup_min, "hours": args.hours})
    srv = run.serve()

    def shutdown(*_):
        run.stop.set()
    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    threads = [threading.Thread(target=run.worker, args=(w,), daemon=True)
               for w in ("A", "B") for _ in range(0 if (args.no_agents or args.self_test) else args.workers)]
    if not (args.no_noise or args.self_test):
        threads += [threading.Thread(target=run.noise_loop, args=(k,), daemon=True) for k in lab.NOISE]
    for t in threads:
        t.start()

    if args.self_test:
        for f in lab.all_faults():
            if args.only and f.id not in args.only.split(","):
                continue
            f.minutes = args.self_test_min
            run.run_fault(f)
            if run.stop.wait(60):
                break
        run.stop.set()
        srv.shutdown()
        v1.log(f"self-test done: see {run.dir / 'events.jsonl'}")
        return

    # Warm-up is measured from when Causely started watching the cluster, so a
    # restarted harness does not start it over.
    while not run.stop.is_set():
        age = run.env.causely_agent_age_min() or 0
        if age >= args.warmup_min:
            break
        v1.log(f"warm-up: Causely has watched {age:.0f} of {args.warmup_min:.0f} min; noise on, no investigations")
        run.stop.wait(min(600, (args.warmup_min - age) * 60 + 5))
    if not run.stop.is_set():
        run.window_open.set()
        run.window_end = now() + timedelta(hours=args.hours)
        run.events.write({"type": "run", "event": "window_open", "until": iso(run.window_end)})
        v1.log(f"window open until {iso(run.window_end)}")
        ft = threading.Thread(target=run.fault_loop, daemon=True)
        ft.start()
        threads.append(ft)
        run.stop.wait(args.hours * 3600)
        run.window_open.clear()
        run.events.write({"type": "run", "event": "window_closed"})
    run.stop.set()
    v1.log("stopping: waiting for running investigations and the active fault to finish")
    for t in threads:
        t.join(timeout=args.session_timeout_min * 60 + 60)
    srv.shutdown()
    run.events.write({"type": "run", "event": "end", "spent_usd": round(run.spent, 2)})
    v1.log(f"done; spent ${run.spent:.2f}; results in {run.dir}")


if __name__ == "__main__":
    main()
