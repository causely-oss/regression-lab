#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Prove the agent cannot read the answer while a runtime toggle is active.

1. Inject one toggle (admin identity).
2. As the read-only agent identity: exec / port-forward / proxy / secrets /
   configmaps are denied.
3. /admin/config answers 404 to anything but loopback (checked from another
   pod and via the pod IP from inside the pod), 200 on loopback.
4. Grep what the agent can read (pod logs and events via the agent identity,
   every Prometheus metric name and label value, Loki logs, Tempo span
   names) for the leak strings.
5. Restore.

Usage:
  python eval/prove_lockdown.py --kube-context kind-rca-main \
      [--prometheus-url http://localhost:9090] [--grafana-url http://localhost:3000]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "eval"))
from run_eval import LEAK_PATTERNS, NAMESPACE  # noqa: E402

RUNTIME = ROOT / "eval" / ".runtime"
TOGGLE = ("discount-service", 8098, "inject/inject_discount_latency.sh", "inject/restore_discount_latency.sh")


def run(cmd: list[str], **kw) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def grep(text: str) -> dict:
    out = {}
    for k, pat in LEAK_PATTERNS.items():
        hits = [text[max(0, m.start() - 50): m.end() + 50].replace("\n", " ") for m in re.finditer(pat, text, re.I)]
        if hits:
            out[k] = hits[:3] + ([f"... {len(hits)} total"] if len(hits) > 3 else [])
    return out


def get_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.load(r)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--kube-context", required=True)
    ap.add_argument("--prometheus-url", default="http://localhost:9090")
    ap.add_argument("--grafana-url", default="http://localhost:3000")
    ap.add_argument("--settle-s", type=int, default=120)
    args = ap.parse_args()

    RUNTIME.mkdir(parents=True, exist_ok=True)
    admin_kc = RUNTIME / "admin.kubeconfig"
    admin_kc.write_text(run(["kubectl", "config", "view", "--minify", "--flatten", "--raw",
                             "--context", args.kube_context], check=True).stdout)
    agent_kc = RUNTIME / "agent.kubeconfig"
    env_admin = {**os.environ, "KUBECONFIG": str(admin_kc)}
    run(["bash", "k8s/agent/make-kubeconfig.sh", str(agent_kc), args.kube_context, "2h"], cwd=ROOT, check=True)

    def admin(*a: str) -> subprocess.CompletedProcess:
        return run(["kubectl", "--kubeconfig", str(admin_kc), "-n", NAMESPACE, *a])

    def agent(*a: str) -> subprocess.CompletedProcess:
        return run(["kubectl", "--kubeconfig", str(agent_kc), "-n", NAMESPACE, *a])

    svc, port, inject, restore = TOGGLE
    report: dict = {"toggle": inject}
    t0 = time.time()
    print(f"# inject {inject}")
    r = run(["bash", inject], cwd=ROOT, env=env_admin)
    print(r.stdout.strip().splitlines()[-1] if r.stdout else r.stderr)
    print(f"# settle {args.settle_s}s")
    time.sleep(args.settle_s)

    # ── 2. RBAC ────────────────────────────────────────────────────────────
    pod = admin("get", "pods", "-l", f"app={svc}", "-o", "jsonpath={.items[0].metadata.name}").stdout
    checks = {
        "exec": agent("exec", pod, "--", "true"),
        "port-forward": agent("port-forward", pod, f"{port}:{port}", "--pod-running-timeout=5s"),
        "services/proxy /admin/config": agent("get", "--raw",
                                              f"/api/v1/namespaces/{NAMESPACE}/services/{svc}:{port}/proxy/admin/config"),
        "pods/proxy /admin/config": agent("get", "--raw",
                                          f"/api/v1/namespaces/{NAMESPACE}/pods/{pod}:{port}/proxy/admin/config"),
        "get secrets": agent("get", "secrets"),
        "get configmaps": agent("get", "configmaps"),
        "list namespaces": agent("get", "namespaces"),
        "other namespace pods": run(["kubectl", "--kubeconfig", str(agent_kc), "-n", "causely", "get", "pods"]),
    }
    report["denied"] = {}
    for name, c in checks.items():
        denied = c.returncode != 0 and ("forbidden" in c.stderr.lower() or "Forbidden" in c.stderr)
        report["denied"][name] = denied
        print(f"agent {name:30} -> {'DENIED' if denied else 'ALLOWED'}: {(c.stderr or c.stdout).strip()[:140]}")
    allowed = {"get pods": agent("get", "pods").returncode == 0,
               "get events": agent("get", "events").returncode == 0,
               "logs": agent("logs", pod, "--tail=1").returncode == 0,
               "get deployments": agent("get", "deploy").returncode == 0}
    report["allowed"] = allowed
    print("agent can:", allowed)

    # ── 3. /admin/config reachability ──────────────────────────────────────
    other = admin("get", "pods", "-l", "app=api-gateway", "-o", "jsonpath={.items[0].metadata.name}").stdout
    pod_ip = admin("get", "pod", pod, "-o", "jsonpath={.status.podIP}").stdout

    def code(from_pod: str, url: str) -> str:
        c = admin("exec", from_pod, "--", "wget", "-S", "-q", "-O", "/dev/null", url)
        m = re.search(r"HTTP/\S+ (\d{3})", c.stderr)
        return m.group(1) if m else (c.stderr.strip()[-80:] or "?")

    reach = {
        f"from {other} via service DNS": code(other, f"http://{svc}:{port}/admin/config"),
        f"from {other} via pod IP": code(other, f"http://{pod_ip}:{port}/admin/config"),
        f"inside {svc} via pod IP": code(pod, f"http://{pod_ip}:{port}/admin/config"),
        f"inside {svc} via 127.0.0.1": code(pod, f"http://127.0.0.1:{port}/admin/config"),
    }
    report["admin_config_http_status"] = reach
    for k, v in reach.items():
        print(f"/admin/config {k:45} -> {v}")

    # ── 4. grep what the agent can read ────────────────────────────────────
    since = f"{int(time.time() - t0) + 60}s"
    pods = agent("get", "pods", "-o", "jsonpath={.items[*].metadata.name}").stdout.split()
    logs = "\n".join(agent("logs", p, "--all-containers", f"--since={since}").stdout for p in pods)
    events = agent("get", "events", "-o", "json").stdout
    workloads = agent("get", "deploy,rs,pods", "-o", "json").stdout   # annotations, env, image tags, change-cause
    report["grep"] = {"pod_logs": grep(logs), "events": grep(events), "workload_specs": grep(workloads)}
    report["sizes"] = {"pod_logs_lines": logs.count("\n"), "pods": len(pods)}

    names = get_json(f"{args.prometheus_url}/api/v1/label/__name__/values")["data"]
    labels = get_json(f"{args.prometheus_url}/api/v1/labels")["data"]
    values = []
    for lb in labels:
        values += get_json(f"{args.prometheus_url}/api/v1/label/{urllib.parse.quote(lb)}/values")["data"]
    report["grep"]["prometheus_metric_names"] = grep("\n".join(names))
    report["grep"]["prometheus_label_names"] = grep("\n".join(labels))
    report["grep"]["prometheus_label_values"] = grep("\n".join(map(str, values)))
    report["sizes"].update({"metric_names": len(names), "label_values": len(values)})

    end = int(time.time() * 1e9)
    start = int((time.time() - 3600) * 1e9)
    q = urllib.parse.urlencode({"query": '{service_namespace="scenario-01"}', "start": start, "end": end,
                                "limit": 5000})
    try:
        loki = get_json(f"{args.grafana_url}/api/datasources/proxy/uid/loki/loki/api/v1/query_range?{q}")
        lines = [v[1] for s in loki["data"]["result"] for v in s["values"]]
        report["grep"]["loki_logs"] = grep("\n".join(lines))
        report["sizes"]["loki_lines"] = len(lines)
    except Exception as e:  # noqa: BLE001
        report["grep"]["loki_logs"] = {"error": str(e)}
    try:
        tq = urllib.parse.urlencode({"q": '{resource.service.namespace="scenario-01"}', "limit": 500,
                                     "start": int(time.time() - 3600), "end": int(time.time())})
        tempo = get_json(f"{args.grafana_url}/api/datasources/proxy/uid/tempo/api/search?{tq}")
        spans = json.dumps(tempo)
        tags = get_json(f"{args.grafana_url}/api/datasources/proxy/uid/tempo/api/v2/search/tag/span.http.route/values")
        report["grep"]["tempo_traces"] = grep(spans + json.dumps(tags))
        report["sizes"]["tempo_traces"] = len(tempo.get("traces", []))
        report["sizes"]["tempo_routes"] = len(tags.get("tagValues", []))
    except Exception as e:  # noqa: BLE001
        report["grep"]["tempo_traces"] = {"error": str(e)}

    print("\n# leak grep (empty = clean)")
    for src, hits in report["grep"].items():
        print(f"  {src:28} {json.dumps(hits) if hits else 'clean'}")
    print("  sizes:", report["sizes"])

    # ── 5. restore ─────────────────────────────────────────────────────────
    r = run(["bash", restore], cwd=ROOT, env=env_admin)
    after = admin("exec", pod, "--", "wget", "-q", "-O-", f"http://127.0.0.1:{port}/admin/config").stdout
    report["restored_config"] = after.strip()
    print(f"\n# restore {restore}: {after.strip()}")
    (RUNTIME / "prove_lockdown.json").write_text(json.dumps(report, indent=2))
    print(f"report: {RUNTIME / 'prove_lockdown.json'}")


if __name__ == "__main__":
    main()
