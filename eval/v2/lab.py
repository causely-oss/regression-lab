# SPDX-License-Identifier: Apache-2.0
"""Faults and background noise for the v2 lab (operator side only).

Everything here runs from the operator machine with an admin kubeconfig pinned
to one context. Nothing it creates in the cluster carries a fault or scenario
name: deploys look like deploys (a new APP_VERSION), the connection hog is a
"report-export" batch pod, scanner traffic comes from an "uptime-probe" pod.

Each fault and noise action returns an event dict for the event log, which is
the judge's answer key. Restores put back exactly what the action changed.
"""
from __future__ import annotations

import json
import random
import secrets
import shlex
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path

NAMESPACE = "scenario-01"
ROOT = Path(__file__).resolve().parent.parent.parent

PORTS = {  # generate_services.py SERVICES
    "frontend": 8080, "api-gateway": 8081, "checkout": 8082, "payments-api": 8083, "auth-service": 8084,
    "orders-service": 8085, "inventory-service": 8086, "shipping-service": 8087, "search-service": 8088,
    "ranking-service": 8089, "profile-service": 8090, "billing-service": 8091, "payment-adapter": 8092,
    "ingest-service": 8093, "processing-service": 8094, "recommendation-service": 8095,
    "delivery-service": 8096, "pricing-service": 8097, "discount-service": 8098, "user-service": 8099,
    "notification-service": 8100, "cart-service": 8101, "catalog-service": 8102, "review-service": 8103,
    "loyalty-service": 8104, "audit-service": 8105, "session-service": 8106, "analytics-service": 8107,
    "email-service": 8108, "cache-service": 8109, "reporting-service": 8110, "fraud-detection": 8111,
    "tax-service": 8112, "warehouse-service": 8113, "media-service": 8114, "external-payment-api": 8115,
}
CONSUMERS = ["orders-service", "inventory-service", "shipping-service", "processing-service",
             "recommendation-service", "notification-service", "audit-service", "analytics-service"]


class Cluster:
    def __init__(self, kube_context: str, env: dict):
        self.ctx, self.env = kube_context, env

    def k(self, *a: str, timeout: int = 120, check: bool = False, ns: str | None = NAMESPACE,
          stdin: str | None = None) -> str:
        cmd = ["kubectl", "--context", self.ctx] + (["-n", ns] if ns else []) + list(a)
        p = subprocess.run(cmd, env=self.env, capture_output=True, text=True, timeout=timeout, input=stdin)
        if check and p.returncode:
            raise RuntimeError(f"{' '.join(cmd)}: {p.stderr.strip()[:400]}")
        return p.stdout

    def sh(self, cmd: str, timeout: int = 900) -> None:
        subprocess.run(cmd, shell=True, cwd=ROOT, env={**self.env, "KUBE_CONTEXT": self.ctx, "NAMESPACE": NAMESPACE},
                       timeout=timeout, check=True, capture_output=True, text=True)

    def pods(self, svc: str) -> list[str]:
        out = self.k("get", "pods", "-l", f"app={svc}", "-o",
                     "jsonpath={range .items[?(@.status.phase=='Running')]}{.metadata.name}{'\\n'}{end}")
        return [p for p in out.split() if p]

    def toggle(self, svc: str, **params) -> None:
        """Set runtime toggles (/admin/config, loopback only) on every pod of a service."""
        q = "&".join(f"{k}={v}" for k, v in params.items())
        for pod in self.pods(svc):
            self.k("exec", pod, "-c", svc, "--", "wget", "-q", "-O-", "--post-data", "",
                   f"http://localhost:{PORTS[svc]}/admin/config?{q}", timeout=60)

    def db_delay(self, ms: int) -> None:
        self.k("exec", "deploy/payments-db", "-c", "postgres", "--", "psql", "-U", "postgres", "-d", "payments",
               "-c", f"UPDATE system_config SET value='{int(ms)}' WHERE key='query_delay_ms';", check=True)

    def new_version(self, svc: str) -> str:
        """Roll out `svc` as a new version (what a deploy looks like to every observer)."""
        v = secrets.token_hex(4)
        self.k("set", "env", f"deploy/{svc}", f"APP_VERSION={v}", check=True)
        self.k("rollout", "status", f"deploy/{svc}", "--timeout=300s", timeout=330)
        return v

    def container_resources(self, svc: str) -> dict:
        d = json.loads(self.k("get", "deploy", svc, "-o", "json", check=True))
        return d["spec"]["template"]["spec"]["containers"][0].get("resources", {})

    def set_resources(self, svc: str, res: dict) -> None:
        # JSON patch "add" replaces the whole resources block: a strategic merge of
        # the original ({} here) would leave the injected limit in place.
        patch = [{"op": "add", "path": "/spec/template/spec/containers/0/resources", "value": res}]
        self.k("patch", "deploy", svc, "--type=json", "-p", json.dumps(patch), check=True)
        self.k("rollout", "status", f"deploy/{svc}", "--timeout=300s", timeout=330)


# ── faults ───────────────────────────────────────────────────────────────────

@dataclass
class Fault:
    """One injected fault. `start` changes the cluster; `tick` runs every 30s
    while it is active (pulsed faults); `stop` restores. `culprit` is the
    service or component a correct investigation must name."""
    id: str
    culprit: str
    minutes: float
    touches: set = field(default_factory=set)  # services noise must leave alone while active

    def start(self, c: Cluster) -> dict: return {}
    def tick(self, c: Cluster, t: float) -> None: pass
    def stop(self, c: Cluster) -> None: pass


class Pulsed(Fault):
    """On for `on_s`, off for `off_s`, repeated: an intermittent fault."""
    on_s, off_s = 240, 120

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self._on = None

    def set(self, c: Cluster, on: bool) -> None: raise NotImplementedError

    def tick(self, c: Cluster, t: float) -> None:
        on = (t % (self.on_s + self.off_s)) < self.on_s
        if on != self._on:
            self.set(c, on)
            self._on = on

    def start(self, c: Cluster) -> dict:
        self.tick(c, 0)
        return {"pattern": f"on {self.on_s}s / off {self.off_s}s"}

    def stop(self, c: Cluster) -> None:
        self.set(c, False)


class DbSlow(Pulsed):
    def __init__(self):
        super().__init__("db-slow", "payments-db", 40, {"payments-db", "payments-api"})
        self.ms = 60  # baseline ~20ms per payment query

    def set(self, c, on): c.db_delay(self.ms if on else 20)


class Backend5xx(Pulsed):
    on_s, off_s = 90, 180

    def __init__(self, svc="pricing-service"):
        super().__init__("backend-5xx-bursts", svc, 30, {svc})

    def set(self, c, on): c.toggle(self.culprit, error_rate=0.15 if on else 0.0)


class MemoryLeak(Fault):
    def __init__(self):
        super().__init__("memory-leak-oom", "recommendation-service", 45, {"recommendation-service"})

    def start(self, c):
        c.sh("bash eval/regression.sh deploy recommendation-service chore/service-resource-rightsizing resources")
        return {"how": "resources regression deployed from a neutral branch"}

    def stop(self, c): c.sh("bash eval/regression.sh restore recommendation-service")


class BadDeploy(Fault):
    def __init__(self, svc="catalog-service"):
        super().__init__("bad-deploy-errors", svc, 40, {svc})

    def start(self, c):
        v = c.new_version(self.culprit)
        c.toggle(self.culprit, error_rate=0.03)
        return {"version": v}

    def tick(self, c, t):  # new pods (HPA, restarts) come up without the toggle
        c.toggle(self.culprit, error_rate=0.03)

    def stop(self, c):
        c.toggle(self.culprit, error_rate=0.0)
        c.new_version(self.culprit)  # the rollback is a deploy too


class Cascade(Fault):
    def __init__(self):
        super().__init__("cascade-chain", "recommendation-service", 40, {"recommendation-service"})

    def start(self, c):
        c.toggle(self.culprit, latency_ms=250)
        return {}

    def tick(self, c, t): c.toggle(self.culprit, latency_ms=250)
    def stop(self, c): c.toggle(self.culprit, latency_ms=0)


class DbRestart(Fault):
    def __init__(self):
        super().__init__("db-restart", "payments-db", 15, {"payments-db", "payments-api"})

    def start(self, c):
        c.k("delete", "pod", "-l", "app=payments-db", "--wait=false", check=True)
        return {"how": "database pod restarted (maintenance-style)"}


class CpuThrottle(Fault):
    def __init__(self, svc="pricing-service", limit="15m"):
        super().__init__("cpu-throttle", svc, 40, {svc})
        self.limit, self._orig = limit, None

    def start(self, c):
        self._orig = c.container_resources(self.culprit)
        res = json.loads(json.dumps(self._orig))
        res.setdefault("limits", {})["cpu"] = self.limit
        if "requests" in res and "cpu" in res["requests"]:
            res["requests"]["cpu"] = self.limit
        c.set_resources(self.culprit, res)
        return {"cpu_limit": self.limit, "was": self._orig}

    def stop(self, c):
        if self._orig is not None:
            c.set_resources(self.culprit, self._orig)


class ConnHog(Fault):
    """A batch job opens connections until Postgres runs out (max_connections)."""
    POD = "report-export"

    def __init__(self, conns=96):
        super().__init__("db-connections-exhausted", "report-export", 35, {"payments-db", "payments-api"})
        self.conns = conns

    ROLE = "reporting"

    def psql(self, c: Cluster, sql: str) -> None:
        c.k("exec", "deploy/payments-db", "-c", "postgres", "--", "psql", "-U", "postgres", "-d", "payments",
            "-tAc", sql, check=True)

    def start(self, c):
        # A normal (non-superuser) login, like a real reporting job: it can take
        # every regular slot but not superuser_reserved_connections, so admin
        # access (and the restore) still works.
        self.psql(c, f"DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='{self.ROLE}') THEN "
                     f"CREATE ROLE {self.ROLE} LOGIN PASSWORD 'reporting'; END IF; END $$; "
                     f"GRANT CONNECT ON DATABASE payments TO {self.ROLE};")
        script = (f"for i in $(seq 1 {self.conns}); do "
                  f"psql -h payments-db -U {self.ROLE} -d payments -c 'SELECT pg_sleep(100000)' >/dev/null 2>&1 & "
                  "sleep 0.2; done; wait")
        c.k("run", self.POD, "--image=postgres:16-alpine", "--restart=Never", "--env=PGPASSWORD=reporting",
            "--labels=app=report-export,team=finance", "--command", "--", "sh", "-c", script, check=True)
        return {"connections": self.conns}

    def stop(self, c):
        c.k("delete", "pod", self.POD, "--ignore-not-found", "--wait=false")
        # Server-side sessions outlive the client pod: end them explicitly.
        self.psql(c, f"SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE usename='{self.ROLE}';")


class CachePressure(Fault):
    def __init__(self):
        super().__init__("cache-pressure", "redis", 35, {"redis"})

    def start(self, c):
        c.sh("bash inject/inject_redis_pressure.sh")
        return {}

    def stop(self, c): c.sh("bash inject/restore_redis_pressure.sh")


class ThirdPartySlow(Fault):
    def __init__(self):
        super().__init__("third-party-slow", "external-payment-api", 40, {"external-payment-api"})

    def start(self, c):
        c.toggle(self.culprit, latency_ms=600)  # baseline ~150ms
        return {}

    def tick(self, c, t): c.toggle(self.culprit, latency_ms=600)
    def stop(self, c): c.toggle(self.culprit, latency_ms=0)


def all_faults() -> list[Fault]:
    return [DbSlow(), Backend5xx(), MemoryLeak(), BadDeploy(), Cascade(), DbRestart(),
            CpuThrottle(), ConnHog(), CachePressure(), ThirdPartySlow()]


# ── noise ────────────────────────────────────────────────────────────────────
# Each noise kind fires at random, `every` minutes apart on average (exponential
# gaps), and avoids services an active fault touches.

def _pick(pool: list[str], avoid: set) -> str | None:
    pool = [s for s in pool if s not in avoid]
    return random.choice(pool) if pool else None


def noise_deploy(c: Cluster, avoid: set) -> dict | None:
    svc = _pick([s for s in PORTS if s != "external-payment-api"], avoid)
    return svc and {"kind": "routine-deploy", "service": svc, "version": c.new_version(svc)}


def noise_pod_restart(c: Cluster, avoid: set) -> dict | None:
    svc = _pick(list(PORTS), avoid)
    pods = c.pods(svc) if svc else []
    if not pods:
        return None
    # Crash the process in place (Go dumps its stack and exits on SIGQUIT), so the
    # container restarts in the same pod, like a real crash. Deleting the pod would
    # make a new pod, which no restart alert sees.
    c.k("exec", pods[0], "-c", svc, "--", "kill", "-QUIT", "1")
    return {"kind": "pod-restart", "service": svc, "pod": pods[0]}


def noise_latency_blip(c: Cluster, avoid: set) -> dict | None:
    svc = _pick(list(PORTS), avoid)
    if not svc:
        return None
    ms, secs = random.randint(40, 120), random.randint(180, 360)
    c.toggle(svc, latency_ms=ms)
    time.sleep(secs)
    c.toggle(svc, latency_ms=0)
    return {"kind": "latency-blip", "service": svc, "latency_ms": ms, "seconds": secs}


def noise_consumer_pause(c: Cluster, avoid: set) -> dict | None:
    svc = _pick(CONSUMERS, avoid)
    if not svc:
        return None
    secs = random.randint(240, 480)
    c.toggle(svc, pause_consumer="true")
    time.sleep(secs)
    c.toggle(svc, pause_consumer="false")
    return {"kind": "consumer-pause", "service": svc, "seconds": secs}


def noise_scanner(c: Cluster, avoid: set) -> dict | None:
    secs = random.randint(300, 900)
    paths = ["/wp-login.php", "/.env", "/admin", "/phpmyadmin", "/.git/config", "/api/v1/../../etc/passwd",
             "/xmlrpc.php", "/actuator/env", "/server-status", "/cgi-bin/luci"]
    loop = " ".join(shlex.quote(p) for p in paths)
    script = (f"end=$(( $(date +%s) + {secs} )); while [ $(date +%s) -lt $end ]; do "
              f"for p in {loop}; do curl -s -o /dev/null http://frontend:{PORTS['frontend']}$p; done; sleep 0.1; done")
    c.k("delete", "pod", "uptime-probe", "--ignore-not-found", "--wait=true", timeout=120)
    c.k("run", "uptime-probe", "--image=curlimages/curl:8.11.1", "--restart=Never",
        "--command", "--", "sh", "-c", script, check=True)
    return {"kind": "scanner-traffic", "service": "frontend", "seconds": secs}


# Infrastructure noise: the platform alerts every cluster fires now and then
# (needs eval/v2/kube-state-metrics.yaml). Causely maps none of them to a
# symptom, so World B gets them as pass-through alerts.

def noise_node_flap(c: Cluster, avoid: set) -> dict | None:
    """A worker node that stops reporting: NotReady, unreachable taints, and the
    DaemonSets that want a pod on it stay short. Nothing of the app runs there."""
    node, secs = f"edge-worker-{random.randint(1, 4)}", random.randint(480, 1200)
    c.k("apply", "-f", "-", ns=None, check=True, stdin=json.dumps({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": node, "labels": {"kubernetes.io/hostname": node, "kubernetes.io/os": "linux",
                                              "node-role.kubernetes.io/worker": ""}}}))
    try:
        time.sleep(secs)
    finally:
        c.k("delete", "node", node, "--ignore-not-found", "--wait=false", ns=None)
    return {"kind": "node-flap", "service": node, "seconds": secs}


def noise_failed_job(c: Cluster, avoid: set) -> dict | None:
    """A nightly batch job that fails on its own (bad input file), cleaned up later."""
    name = f"nightly-reconcile-{int(time.time()) % 100000}"
    c.k("apply", "-f", "-", check=True, stdin=json.dumps({
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "labels": {"app": "nightly-reconcile", "team": "finance"}},
        "spec": {"backoffLimit": 0, "ttlSecondsAfterFinished": random.randint(900, 1800),
                 "template": {"metadata": {"labels": {"app": "nightly-reconcile"}}, "spec": {
                     "restartPolicy": "Never",
                     "containers": [{"name": "reconcile", "image": "curlimages/curl:8.11.1", "command": ["sh", "-c",
                                     "echo 'reading s3://finance-exports/daily.csv'; sleep 20; "
                                     "echo 'ERROR: daily.csv not found (export not published yet)'; exit 1"]}]}}}}))
    return {"kind": "failed-job", "service": name}


def noise_bad_image(c: Cluster, avoid: set) -> dict | None:
    """A canary pod someone started with an image tag that was never pushed."""
    svc = _pick([s for s in PORTS if s != "external-payment-api"], avoid) or "frontend"
    pod, secs = f"{svc}-canary", random.randint(600, 1200)
    c.k("run", pod, f"--image=regression-lab/{svc}:canary-missing", "--image-pull-policy=Always",
        "--restart=Never", f"--labels=app={svc}-canary,track=canary", check=True)
    try:
        time.sleep(secs)
    finally:
        c.k("delete", "pod", pod, "--ignore-not-found", "--wait=false")
    return {"kind": "bad-image", "service": svc, "pod": pod, "seconds": secs}


INFRA_NOISE = {
    "node-flap": (noise_node_flap, 240),
    "failed-job": (noise_failed_job, 300),
    "bad-image": (noise_bad_image, 360),
}

NOISE = {  # kind: (function, mean minutes between events)
    "routine-deploy": (noise_deploy, 240),
    "pod-restart": (noise_pod_restart, 180),
    "latency-blip": (noise_latency_blip, 90),
    "consumer-pause": (noise_consumer_pause, 300),
    "scanner-traffic": (noise_scanner, 150),
    **INFRA_NOISE,
}
