#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""
A/B benchmark: the same on-call agent with and without the Causely MCP.

  Arm A: Grafana MCP + Kubernetes MCP (read-only agent identity)
  Arm B: the same two + Causely MCP

Both arms run with --strict-mcp-config (only the servers in eval/mcp/arm-*.json
load), with no built-in tools (no Bash/Read/Write/Edit/Glob/Grep/WebFetch/
WebSearch), no user/project settings, from an empty temp directory, so the
agent can reach the platform only through those MCP servers and cannot read
this repo, the inject scripts or kubectl.

Per (fault, rep): reset every toggle and regression (no rollout restarts) ->
wait for all pods Ready, no firing alerts and no active Causely diagnosis that
would fall inside arm B's 60-minute window -> inject -> wait --start-delay-min
-> snapshot Causely diagnoses -> start both arms together with the identical
prompt -> restore, reset and confirm -> grade each report blind -> append one
ledger row per arm.

With --trigger alerts the arms are prompted by alerts instead of the fault's
prompt: after the same wait, every alert labelled ab_alert="true" that is
firing in Grafana (rules from eval/alerts/rules.yaml, loaded with
eval/alerts/apply.py) gets its own arm A and arm B session, all started
together, each prompted with that one alert. Each report is graded against the
fault's ground truth; ledger rows carry the alert.

Prerequisites (operator machine):
  * admin kubectl context for the cluster (--kube-context)
  * Grafana reachable at --grafana-url (+ GRAFANA_SERVICE_ACCOUNT_TOKEN or
    GRAFANA_USERNAME/GRAFANA_PASSWORD) and Prometheus at --prometheus-url
  * mcp-grafana, kubernetes-mcp-server (--k8s-mcp-bin) and the claude CLI
  * Arm B: CAUSELY_MCP_CLIENT_BASIC (base64 client_id:secret) or a cached
    mcp-remote OAuth login for https://api.causely.app/mcp

Usage:
  python eval/run_eval.py --faults toggle-db-latency,regression-billing-timeout --reps 1
  python eval/run_eval.py --dry-run
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).parent))
import mcp_client  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
EVAL = ROOT / "eval"
RUNTIME = EVAL / ".runtime"
RESULTS = EVAL / "results"

NAMESPACE = "scenario-01"

# The window arm B is told to read Causely diagnoses in (see first_step("B")).
CAUSELY_WINDOW_MIN = 60
# The limits Redis starts with (k8s/02-data-stores.yaml); every restore puts them back.
REDIS_CONFIG = {"maxmemory": "268435456", "maxmemory-policy": "allkeys-lru"}
# The baseline gate ignores diagnoses younger than this. Causely can keep one
# short "Service Congested" diagnosis hopping between healthy services (each
# ends after ~2 min as the next starts), so there is always a fresh one; the
# gate is there for leftovers of earlier faults, which last much longer.
CAUSELY_GATE_MIN_AGE_MIN = 5
# --ignore-stale-issues: how long an ignore takes to reach Causely's read tools,
# and the extra time an ignore outlives the run so it lapses even if we crash.
IGNORE_PROPAGATE_TIMEOUT_S = 300
IGNORE_MARGIN_MIN = 30


# Several clusters can report to one Causely tenant, all with a 'scenario-01'
# namespace (faults split between clusters). Both arms are
# told which cluster they are on, so arm B's Causely query does not pick up the
# faults running on the other clusters at the same time.
def platform(cluster: str, arm: str = "A") -> str:
    # Arm B is told to take Causely's diagnosis as the answer (first_step), so it
    # does not get the "trace it yourself" line.
    return (
        "You are diagnosing issues in a 36-service Go microservices platform running in Kubernetes "
        f"in the '{NAMESPACE}' namespace of the '{cluster}' cluster. Services cover checkout, payments, "
        "search, catalog, orders, auth, cart, and streaming flows. Data stores: PostgreSQL (payments-db), "
        "Redis, Kafka.\n"
        + ("Use tools systematically: identify what is unhealthy first, then trace to root cause.\n"
           if arm == "A" else "")
        + "End with: root cause, evidence, and remediation recommendation."
    )


# Some Causely diagnoses carry no remediation text; B must still give a fix
# rather than leave the section empty.
DEFAULT_FIX = (
    "If Causely's diagnosis has no remediation, give the standard fix for that kind of problem on the "
    "root-cause service yourself (for example roll back its most recent change, restart it, or scale it), "
    "without re-investigating. ")

# Causely can show symptoms (slow paths, a deploy) before it raises a diagnosis,
# so arm B falls back to them instead of calling the system healthy. Only the
# reported service's own symptoms count: healthy clusters always carry a few
# routine ones on shared dependencies (Redis cache misses, fragmentation).
SYMPTOM_FALLBACK = (
    "If no active diagnosis is related, get Causely's active symptoms in that namespace and cluster "
    "(get_symptoms). They point to a fault only if the service behind {what}, or a request path "
    "through it, has its own latency or error symptom; symptoms on its dependencies alone are routine "
    "background, not a fault. If it does, the likely root cause is the deepest service on that path "
    "whose slowness or errors are not explained by one of its own dependencies: report it, with any "
    "recent VersionChanged on that service as the likely change. ")


def first_step(arm: str, cluster: str, trigger: str = "prompt", skill: bool = False) -> str:
    if arm == "A":
        return "Start with the reported symptom and trace its dependencies."
    if trigger == "alerts" and skill:
        # The Causely alert-triage skill (appended below) decides how to read the
        # alert and its linked issue; this only says where the alert lives.
        return (f"You were paged by an alert from the '{NAMESPACE}' namespace of the '{cluster}' cluster. "
                "Investigate it by following the causely-alert-triage skill below. Answer in the sections "
                "the user asks for, not the skill's output format. This session is read-only: Causely's "
                "write tools (submit_feedback, generate_ticket) are not available, so skip any step that "
                "uses them and make your full answer your final message.")
    if trigger == "alerts":
        # Causely ingests the same alerts (eval/alerts routes them to the mediator),
        # so arm B starts from the alert it was paged with, not from all diagnoses.
        return (f"Start with Causely: find the alert you were paged with using get_alerts (in the "
                f"'{NAMESPACE}' namespace of the '{cluster}' cluster) and call investigate_alert on it. "
                "The issue Causely linked to it is the root cause: report it as such, and take the fix from "
                "Causely's diagnosis. " + DEFAULT_FIX + "Do not re-verify Causely's findings with Kubernetes or Grafana. If the "
                f"alert has no linked issue, get the active diagnoses in that namespace and cluster that "
                f"started in the last {CAUSELY_WINDOW_MIN} minutes and take the one related to the alert. "
                + SYMPTOM_FALLBACK.format(what="the alert") +
                "Only if Causely has nothing relevant, start with the alert and trace its dependencies.")
    return (f"Start with Causely: get the active diagnoses in the '{NAMESPACE}' namespace of the "
            f"'{cluster}' cluster that started in the last {CAUSELY_WINDOW_MIN} minutes. The one related "
            "to the reported symptom is the root cause: report it as such, and take the fix from Causely's "
            "diagnosis (get_diagnosis_details has the causal chain and remediation). " + DEFAULT_FIX + "Do not re-verify "
            "Causely's findings with Kubernetes or Grafana. "
            + SYMPTOM_FALLBACK.format(what="the reported symptom") +
            "If neither a diagnosis nor such a symptom is related, the system is not currently faulty in that "
            "area: say so. Only if Causely has no data on the affected services, start with the reported "
            "symptom and trace its dependencies.")
ARM_SERVERS = {"A": {"grafana", "kubernetes"}, "B": {"grafana", "kubernetes", "causely"}}

# Built-in tools the agent must never have. --tools "" already removes all of
# them; the explicit deny list is belt and braces.
DENY_TOOLS = ["Bash", "Read", "Write", "Edit", "Glob", "Grep", "WebFetch", "WebSearch",
              "NotebookEdit", "Agent", "Task"]

# Causely MCP tools that change the tenant. The benchmark must never write to
# it, so arm B gets only the read tools.
CAUSELY_WRITE_TOOLS = ["set_service_tier", "clear_service_tier", "ignore_issue", "unignore_issue",
                       "create_snapshot", "delete_snapshot", "create_threshold_configuration",
                       "update_threshold_configuration", "delete_threshold_configuration",
                       "submit_feedback", "generate_ticket"]
DENY_TOOLS += [f"mcp__causely__{t}" for t in CAUSELY_WRITE_TOOLS]

# Plugins built into the claude CLI load even with --setting-sources "". Turn
# them off through --settings (which still applies). cc-plugin-sec-default is
# the organization's managed security layer: it cannot be disabled from a user
# setting and has no skills, hooks, MCP servers or prompt content, so it is the
# only plugin allowed. Any other plugin
# fails the lockdown check, so a CLI update that adds one is caught.
BUILTIN_PLUGINS_OFF = ["cc-plugin-agents-md", "cc-plugin-telemetry", "cc-plugin-privacy",
                       "cc-plugin-plugin-authoring", "cc-plugin-verbs", "cc-plugin-easel",
                       "cc-plugin-sec-default"]
ALLOWED_PLUGINS = {"cc-plugin-sec-default"}


def agent_env() -> dict:
    """Environment for agent and grader sessions: the operator's, minus every
    CLAUDE* variable and ANTHROPIC_BASE_URL, so a harness started from inside a
    Claude Code session (desktop app, IDE, another agent) doesn't hand the agent
    that session's ids, messaging socket or notes dir.

    Agent sessions also get stdin=DEVNULL: `claude -p` adds piped stdin to the
    prompt, so an inherited stdin (e.g. `python3 - <<EOF`) reached the agent."""
    return {k: v for k, v in os.environ.items()
            if k in AGENT_AUTH_VARS
            or not (k.startswith("CLAUDE") or k == "ANTHROPIC_BASE_URL")}


# Login for a CLI authenticated by token (`claude setup-token`) rather than
# the keychain: kept, or agent sessions start "Not logged in".
AGENT_AUTH_VARS = {"CLAUDE_CODE_OAUTH_TOKEN"}


def preflight_login(model: str) -> None:
    """Fail the run before the first fault if an agent session cannot log in.
    Otherwise every arm 'succeeds' in one turn with 'Not logged in' as its
    report, gets graded Wrong, and the faults are used up."""
    with tempfile.TemporaryDirectory() as d:
        p = subprocess.run(
            ["claude", "--print", "--output-format", "json", "--model", model, "--tools", "",
             "--strict-mcp-config", "--mcp-config", '{"mcpServers":{}}', "--setting-sources", "",
             "--settings", AGENT_SETTINGS, "--no-session-persistence", "--max-turns", "1",
             "--", "Reply with just: ok"],
            cwd=d, capture_output=True, text=True, timeout=120, env=agent_env(),
            stdin=subprocess.DEVNULL)
    try:
        res = json.loads(p.stdout)
    except Exception:  # noqa: BLE001
        res = {"is_error": True, "result": (p.stdout + p.stderr)[-300:]}
    if p.returncode or res.get("is_error") or not res.get("total_cost_usd"):
        raise SystemExit(f"agent session cannot run: {str(res.get('result'))[:300]}")


AGENT_SETTINGS = json.dumps({"enabledPlugins": {f"{n}@builtin": False for n in BUILTIN_PLUGINS_OFF}})

# Strings that would tell the agent the fault is synthetic. The namespace name
# itself ("scenario-01") is given to both arms and is excluded; any other
# scenario number (or scenario-01-<suffix>) counts.
LEAK_PATTERNS = {
    "inject": r"\binject",
    "fault": r"\bfault(?!y)",   # not Causely's own "Faulty ..." diagnosis names
    "admin/config": r"admin/config",
    # "scenario-01" itself is allowed, also as in /var/log/pods/scenario-01_<pod>
    "scenario-0": r"scenario-0(?!1(?![-a-zA-Z0-9]))|scenario-1\d",
    "latency_ms": r"latency_ms",
}

AB_ALERT_LABEL = "ab_alert"   # eval/alerts/rules.yaml

ALERT_EXPRS = {  # mirrors k8s/04-observability.yaml / environment/alert_rules.yml
    "ServiceHighErrorRate": (
        f'(sum by (job) (rate(http_requests_total{{namespace="{NAMESPACE}",status=~"5.."}}[5m]))'
        f' / sum by (job) (rate(http_requests_total{{namespace="{NAMESPACE}"}}[5m]))) > 0.01'),
    "ServiceHighLatencyP95": (
        f'histogram_quantile(0.95, sum by (job, le) (rate(http_request_duration_seconds_bucket'
        f'{{namespace="{NAMESPACE}"}}[5m]))) > 0.5'),
}


# ── helpers ───────────────────────────────────────────────────────────────────

def log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def now() -> datetime:
    return datetime.now(timezone.utc)


def sh(cmd: str, env: dict, timeout: int = 900, check: bool = False) -> subprocess.CompletedProcess:
    p = subprocess.run(cmd, shell=True, cwd=ROOT, env=env, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"`{cmd}` failed ({p.returncode}): {p.stderr.strip()[-500:]}")
    return p


def render(text: str, values: dict) -> str:
    return re.sub(r"\$\{(\w+)\}", lambda m: values.get(m.group(1), ""), text)


def find_bin(explicit: str | None, name: str, globs: list[str]) -> str:
    if explicit:
        return explicit
    if shutil.which(name):
        return shutil.which(name)
    for g in globs:
        hits = sorted(Path.home().glob(g))
        if hits:
            return str(hits[-1])
    raise SystemExit(f"cannot find {name}; pass it explicitly")


# ── environment control ──────────────────────────────────────────────────────

class Env:
    def __init__(self, args):
        self.args = args
        RUNTIME.mkdir(parents=True, exist_ok=True)
        # Admin kubeconfig pinned to ONE context: every inject/restore script
        # inherits it, so nothing can drift onto another cluster.
        self.admin_kc = RUNTIME / "admin.kubeconfig"
        out = subprocess.run(["kubectl", "config", "view", "--minify", "--flatten", "--raw",
                              "--context", args.kube_context], capture_output=True, text=True, check=True)
        self.admin_kc.write_text(out.stdout)
        self.admin_kc.chmod(0o600)
        self.env = {**os.environ, "KUBECONFIG": str(self.admin_kc), "KUBE_CONTEXT": args.kube_context,
                    "NAMESPACE": NAMESPACE}
        if args.kind_cluster:
            self.env["KIND_CLUSTER"] = args.kind_cluster

    def kubectl(self, *a: str, timeout: int = 120) -> str:
        p = subprocess.run(["kubectl", "--context", self.args.kube_context, "-n", NAMESPACE, *a],
                           env=self.env, capture_output=True, text=True, timeout=timeout)
        return p.stdout

    def prom(self, expr: str) -> list:
        q = urllib.parse.urlencode({"query": expr})
        with urllib.request.urlopen(f"{self.args.prometheus_url}/api/v1/query?{q}", timeout=30) as r:
            return json.load(r)["data"]["result"]

    def pods_ready(self) -> tuple[bool, list[str]]:
        data = json.loads(self.kubectl("get", "pods", "-o", "json") or "{}")
        bad = []
        for p in data.get("items", []):
            if p["status"].get("phase") == "Succeeded":
                continue
            conds = {c["type"]: c["status"] for c in p["status"].get("conditions", [])}
            if conds.get("Ready") != "True" or p["metadata"].get("deletionTimestamp"):
                bad.append(p["metadata"]["name"])
        return (not bad and bool(data.get("items"))), bad

    def causely_agent_age_min(self) -> float | None:
        """Minutes since the oldest pod in the causely namespace started: how long
        Causely has been watching this cluster."""
        p = subprocess.run(["kubectl", "--context", self.args.kube_context, "-n", "causely", "get", "pods",
                            "-o", "jsonpath={.items[*].metadata.creationTimestamp}"],
                           env=self.env, capture_output=True, text=True, timeout=60)
        stamps = [datetime.fromisoformat(x.replace("Z", "+00:00")) for x in p.stdout.split()]
        return (now() - min(stamps)).total_seconds() / 60 if stamps else None

    def wait_warmup(self, warmup_min: float) -> None:
        """Wait until Causely has watched the cluster for warmup_min minutes, so it
        has learned normal behaviour before a fault (a fresh cluster has none)."""
        while True:
            age = self.causely_agent_age_min()
            if age is None:
                log("   warm-up: no Causely pods found; not waiting")
                return
            if age >= warmup_min:
                return
            log(f"   warm-up: Causely has watched this cluster {age:.0f} of {warmup_min:.0f} min")
            time.sleep(min(600, (warmup_min - age) * 60 + 5))

    def churn(self, window_min: float) -> list:
        """Pods created, or containers restarted, within the last window_min minutes.
        Arm B looks back that far, and a fresh pod or a restart reads as a cause."""
        data = json.loads(self.kubectl("get", "pods", "-o", "json") or "{}")
        cutoff = now() - timedelta(minutes=window_min)
        ts = lambda v: datetime.fromisoformat(v.replace("Z", "+00:00")) if v else None  # noqa: E731
        out = []
        for p in data.get("items", []):
            name = p["metadata"]["name"]
            if p["status"].get("phase") == "Succeeded":
                continue
            created = ts(p["metadata"].get("creationTimestamp"))
            if created and created > cutoff:
                out.append(f"{name} created {created:%H:%MZ}")
            for c in p["status"].get("containerStatuses") or []:
                ended = ts(((c.get("lastState") or {}).get("terminated") or {}).get("finishedAt"))
                if ended and ended > cutoff:
                    out.append(f"{name}/{c['name']} restarted {ended:%H:%MZ}")
        return out

    def redis_drift(self) -> list:
        """Differences between live Redis limits and the ones it starts with."""
        out = []
        for key, want in REDIS_CONFIG.items():
            got = self.kubectl("exec", "deploy/redis", "-c", "redis", "--", "redis-cli", "CONFIG", "GET", key)
            val = (got.split() or ["", "?"])[-1] if got else "?"
            if val != want:
                out.append(f"redis {key}={val} (want {want})")
        return out

    def grafana_alerts(self) -> list:
        """Firing (not silenced) Grafana-managed alerts labelled ab_alert="true",
        oldest first; [] if Grafana cannot be read."""
        tok = os.environ.get("GRAFANA_SERVICE_ACCOUNT_TOKEN")
        auth = (f"Bearer {tok}" if tok else "Basic " + base64.b64encode(
            f"{os.environ.get('GRAFANA_USERNAME') or 'admin'}:{os.environ.get('GRAFANA_PASSWORD') or 'admin'}"
            .encode()).decode())
        q = urllib.parse.urlencode({"filter": f'{AB_ALERT_LABEL}="true"', "active": "true",
                                    "silenced": "false", "inhibited": "false"})
        req = urllib.request.Request(f"{self.args.grafana_url}/api/alertmanager/grafana/api/v2/alerts?{q}",
                                     headers={"Authorization": auth})
        with urllib.request.urlopen(req, timeout=30) as r:
            alerts = json.load(r)
        return sorted((a for a in alerts if (a.get("status") or {}).get("state", "active") == "active"),
                      key=lambda a: (a.get("startsAt", ""), a["labels"].get("alertname", "")))

    def firing(self) -> dict:
        out = {}
        for name, expr in ALERT_EXPRS.items():
            try:
                res = self.prom(expr)
            except Exception as e:  # noqa: BLE001
                out[name] = [f"query failed: {e}"]
                continue
            if res:
                out[name] = sorted(r["metric"].get("job", "?") for r in res)
        try:  # rules loaded in Prometheus, if any
            for r in self.prom(f'ALERTS{{alertstate="firing",namespace="{NAMESPACE}"}}'):
                out.setdefault(r["metric"].get("alertname", "?"), []).append(r["metric"].get("job", "?"))
        except Exception:  # noqa: BLE001
            pass
        try:  # the alert-trigger rules in Grafana (eval/alerts), if loaded
            for a in self.grafana_alerts():
                lb = a["labels"]
                out.setdefault(lb.get("alertname", "?"), []).append(
                    "->".join(x for x in (lb.get("service_name"), lb.get("server_address")) if x) or "?")
        except Exception:  # noqa: BLE001
            pass
        return out

    def wait_clean(self, timeout_s: int, causely_recent=None, checks=None, quiet_s: float = 0) -> dict:
        """Wait for all pods Ready and no firing alert. With causely_recent (a
        callable returning the active Causely diagnoses arm B would count as
        recent), also wait until it returns none. `checks` maps a name to a
        callable returning a list of problems; each must return []. The baseline
        then has to stay clean for quiet_s seconds in a row."""
        t0 = last_log = time.time()
        clean_since = None
        while True:
            why: dict = {}
            ready, bad = self.pods_ready()
            if not ready:
                why["not_ready"] = bad[:20]
            else:
                firing = self.firing()
                if firing:
                    why["firing"] = firing
                elif causely_recent and (diags := causely_recent()):
                    why["causely_recent"] = diags
                else:
                    for name, fn in (checks or {}).items():
                        try:
                            got = fn()
                        except Exception as e:  # noqa: BLE001  (fail closed)
                            got = [f"check failed: {e}"]
                        if got:
                            why[name] = got
                            break
            if not why:
                clean_since = clean_since or time.time()
                if time.time() - clean_since >= quiet_s:
                    return {"clean": True, "waited_s": round(time.time() - t0),
                            "quiet_s": round(time.time() - clean_since)}
            else:
                clean_since = None
            if time.time() - t0 > timeout_s:
                return {"clean": False, "waited_s": round(time.time() - t0), **why}
            if time.time() - last_log >= 120:
                last_log = time.time()
                log(f"   waiting for clean baseline ({round(time.time() - t0)}s) - "
                    + (f"quiet for {round(time.time() - clean_since)}s of {round(quiet_s)}s" if not why else
                       "; ".join(f"{k}: {v}" for k, v in why.items()))[:400])
            time.sleep(30)

    def reset(self) -> None:
        """Reset every runtime toggle on every pod and roll back any regression.
        No rollout restarts: a fresh rollout of 11 services is visible to the
        agent (restartedAt, pod ages) and reads as a red herring."""
        sh("RESTART=0 bash inject/restore_all.sh", self.env, timeout=900)
        state = RUNTIME / "regression"
        if state.exists():
            for f in state.glob("*.json"):
                sh(f"bash eval/regression.sh restore {f.stem}", self.env, timeout=600)


# ── MCP configs ──────────────────────────────────────────────────────────────

class Mcp:
    def __init__(self, args, env: Env):
        self.args = args
        agent_kc = RUNTIME / "agent.kubeconfig"
        sh(f"bash k8s/agent/make-kubeconfig.sh {agent_kc} {args.kube_context} 24h", env.env, check=True)
        k8s_cfg = RUNTIME / "kubernetes.toml"
        values = {
            "MCP_GRAFANA_BIN": find_bin(args.grafana_mcp_bin, "mcp-grafana", ["go/bin/mcp-grafana"]),
            "K8S_MCP_BIN": find_bin(args.k8s_mcp_bin, "kubernetes-mcp-server",
                                    [".npm/_npx/*/node_modules/kubernetes-mcp-server-*/bin/*"]),
            "K8S_MCP_CONFIG": str(k8s_cfg),
            "AGENT_KUBECONFIG": str(agent_kc),
            "GRAFANA_URL": args.grafana_url,
            "GRAFANA_SERVICE_ACCOUNT_TOKEN": os.environ.get("GRAFANA_SERVICE_ACCOUNT_TOKEN", ""),
            "GRAFANA_USERNAME": os.environ.get("GRAFANA_USERNAME", ""),
            "GRAFANA_PASSWORD": os.environ.get("GRAFANA_PASSWORD", ""),
            "CAUSELY_MCP_URL": args.causely_url,
            "CAUSELY_MCP_CLIENT_BASIC": os.environ.get("CAUSELY_MCP_CLIENT_BASIC", ""),
        }
        k8s_cfg.write_text(render((EVAL / "mcp" / "kubernetes.toml").read_text(), values))
        self.paths = {}
        for arm in ("A", "B"):
            cfg = json.loads(render((EVAL / "mcp" / f"arm-{arm.lower()}.json").read_text(), values))
            for name, srv in cfg["mcpServers"].items():
                for k in [k for k in srv if k.startswith("__")]:
                    del srv[k]
                if "env" in srv:  # drop empty credentials so the server picks the one that is set
                    srv["env"] = {k: v for k, v in srv["env"].items() if v}
            if "causely" in cfg["mcpServers"] and not values["CAUSELY_MCP_CLIENT_BASIC"]:
                cfg["mcpServers"]["causely"] = {
                    "command": find_bin(args.npx_bin, "npx", []),
                    "args": ["-y", "mcp-remote", args.causely_url.rstrip("/") + "/"],
                }
            p = RUNTIME / f"mcp-arm-{arm.lower()}.json"
            p.write_text(json.dumps(cfg, indent=2))
            p.chmod(0o600)
            self.paths[arm] = p
        self.causely_server = json.loads(self.paths["B"].read_text())["mcpServers"]["causely"]
        self._issue_cache: dict = {}

    def causely_recent(self, minutes: float, min_age: float = 0) -> list:
        """Read-only: active diagnoses in the namespace that started within the
        last `minutes` but at least `min_age` minutes ago. A read error counts
        as not clean (fail closed)."""
        snap = self.causely_snapshot("^$")
        if "diagnoses" not in snap:
            return [{"error": snap.get("error") or "unparseable get_diagnoses result"}]
        cutoff = now() - timedelta(minutes=minutes)
        youngest = now() - timedelta(minutes=min_age)
        out = []
        for d in snap["diagnoses"]:
            try:
                started = datetime.fromisoformat(d["started_at"].replace("Z", "+00:00"))
            except (ValueError, AttributeError):
                started = None
            if started is None or cutoff <= started <= youngest:
                out.append({k: d[k] for k in ("name", "entity", "service", "started_at")})
        return out

    def _causely(self, tool: str, arguments: dict) -> dict:
        """One Causely MCP call; returns the parsed JSON result or {"error": ...}."""
        try:
            c = mcp_client.from_config(self.causely_server)
            try:
                res = c.call(tool, arguments)
            finally:
                c.close()
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)}
        raw = mcp_client.text_of(res)
        if isinstance(res, dict) and res.get("isError"):
            return {"error": raw[:500]}
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return {"error": f"unparseable {tool} result: {raw[:300]}"}

    def causely_alerts(self, cluster: str, since: datetime) -> list | dict:
        """Read-only: alerts Causely received on this cluster since `since`, newest
        record first. Each record carries the entity, symptom and linked issues."""
        res = self._causely("get_alerts", {"active_only": False, "limit": 200,
                                           "start_time": since.strftime("%Y-%m-%dT%H:%M:%SZ")})
        if "error" in res:
            return res
        out = [a for a in res.get("alerts") or []
               if ((a.get("entity") or {}).get("labels") or {}).get("causely.ai/cluster") == cluster]
        return sorted(out, key=lambda a: a.get("last_seen_at") or "", reverse=True)

    def version_changes(self, cluster: str) -> list:
        """Read-only: active VersionChanged symptoms (deploys, image or config
        changes; Causely keeps one active for about 6h) in the namespace on this
        cluster. A read error counts as not clean (fail closed)."""
        # Symptom entities carry no cluster label, so scope by cluster in the query.
        res = self._causely("get_symptoms", {"symptom_name": "VersionChanged", "namespace_names": [NAMESPACE],
                                             "cluster_names": [cluster], "active_only": True})
        if "error" in res:
            return [f"get_symptoms failed: {res['error'][:200]}"]
        return [f"{(x.get('entity') or {}).get('name')} since {x.get('started_at')}"
                for x in res.get("symptoms") or []]

    def issue_summary(self, issue_id: str) -> dict:
        """Read-only: name, entity and primary diagnosis of one Causely issue."""
        if issue_id not in self._issue_cache:
            d = self._causely("get_issue_details", {"issue_id": issue_id})
            x = (d.get("issues") or [{}])[0] if "error" not in d else {}
            e = x.get("entity") or {}
            self._issue_cache[issue_id] = {
                "id": issue_id, "name": x.get("name"), "state": x.get("state"), "entity": e.get("name"), "entity_type": e.get("type"),
                "primary_diagnosis": (x.get("primary_diagnosis") or {}).get("name"), "started_at": x.get("started_at")}
        return self._issue_cache[issue_id]

    def open_issues(self) -> list | dict:
        """Read-only: active Causely issues in the namespace on this cluster."""
        out, cursor = [], None
        while True:
            a = {"namespace_names": [NAMESPACE], "cluster_names": [self.args.cluster], "active_only": True}
            if cursor:
                a["cursor"] = cursor
            data = self._causely("get_issues", a)
            if "error" in data:
                return data
            out += data.get("issues", [])
            cursor = data.get("next_cursor")
            if not cursor:
                return out

    def ignore_stale_issues(self, minutes: float) -> list:
        """WRITES to the Causely tenant. Ignores, for `minutes`, every open issue in
        the namespace on this cluster whose primary diagnosis has ended: leftovers
        from earlier faults that stay open for a day and show up in every service
        summary arm B reads. Issues with a live diagnosis are left alone (the
        baseline gate handles those). Waits until get_issues stops listing them.
        Returns what it ignored, for the ledger and for unignore_issues()."""
        issues = self.open_issues()
        if isinstance(issues, dict):
            log(f"   ignore-stale-issues: could not list issues: {issues['error']}")
            return []
        until = (now() + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")
        done = []
        for i in issues:
            pd = i.get("primary_diagnosis") or {}
            if not pd.get("ended_at"):
                continue
            r = self._causely("ignore_issue", {"issue_id": i["id"], "until": until})
            entry = {"id": i["id"], "name": i.get("name"), "entity": (i.get("entity") or {}).get("name"),
                     "diagnosis_ended_at": pd.get("ended_at"), "until": until}
            if "error" in r:
                entry["error"] = r["error"]
            done.append(entry)
        ids = {d["id"] for d in done if "error" not in d}
        log(f"   ignore-stale-issues: ignored {len(ids)} of {len(issues)} open issue(s) until {until}")
        deadline = time.time() + IGNORE_PROPAGATE_TIMEOUT_S
        while ids and time.time() < deadline:
            time.sleep(15)
            listed = self.open_issues()
            if isinstance(listed, list) and not ids & {i["id"] for i in listed}:
                break
        else:
            if ids:
                log("   ignore-stale-issues: still listed after "
                    f"{IGNORE_PROPAGATE_TIMEOUT_S}s; continuing (they lapse at {until})")
        return done

    def unignore_issues(self, ignored: list) -> None:
        """WRITES: remove the ignores ignore_stale_issues() set. Observed: this
        clears the ignore, but the issue's severity can stay "Hidden" (and out of
        get_issues) until Causely recomputes it; the issues are stale anyway."""
        for d in ignored:
            if "error" in d:
                continue
            r = self._causely("unignore_issue", {"issue_id": d["id"]})
            if "error" in r:
                log(f"   unignore {d['id']} failed: {r['error']} (it lapses at {d['until']})")

    def causely_snapshot(self, detect_re: str) -> dict:
        """Read-only: active diagnoses in the namespace on this cluster, as Causely sees them now."""
        try:
            c = mcp_client.from_config(self.causely_server)
            try:
                raw = mcp_client.text_of(c.call("get_diagnoses", {"namespace_names": [NAMESPACE],
                                                                  "cluster_names": [self.args.cluster],
                                                                  "active_only": True, "limit": 200}))
            finally:
                c.close()
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)}
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return {"raw": raw[:4000]}
        diags = data.get("diagnoses", data if isinstance(data, list) else [])
        cutoff = now() - timedelta(minutes=CAUSELY_WINDOW_MIN)
        out = []
        for d in diags:
            ent = d.get("entity") or {}
            ent_name = ent.get("name") if isinstance(ent, dict) else str(ent)
            # HTTP-path / container entities name the path; their owner is a label.
            owner = ((ent.get("labels") or {}).get("causely.ai/service-name", "") if isinstance(ent, dict) else "")
            owner = owner.split("/")[-1]
            started = d.get("started_at") or d.get("startedAt") or ""
            try:
                recent = datetime.fromisoformat(started.replace("Z", "+00:00")) >= cutoff
            except ValueError:
                recent = None
            out.append({"id": d.get("id"), "name": d.get("name"), "entity": ent_name, "service": owner,
                        "severity": d.get("severity"), "started_at": started, "last_60m": recent,
                        "matches_ground_truth": any(x and re.search(detect_re, x, re.I)
                                                    for x in (ent_name, owner))})
        return {"count": len(out), "diagnoses": out,
                "any_match": any(x["matches_ground_truth"] for x in out)}


# ── agent session ────────────────────────────────────────────────────────────

def skill_text(path: str) -> str:
    """The SKILL.md body (front matter dropped) of a skill dir, or of each skill in a
    plugin or skills dir. Arm B runs with no built-in tools, so it cannot call the
    Skill tool to load a skill; the text goes into its system prompt instead, which
    is what loading a skill does."""
    p = Path(path).expanduser().resolve()
    files = sorted([p / "SKILL.md"] if (p / "SKILL.md").exists() else
                   list(p.glob("*/SKILL.md")) + list(p.glob("skills/*/SKILL.md")))
    if not files:
        raise SystemExit(f"--causely-skill {p}: no SKILL.md found")
    out = []
    for f in files:
        body = re.sub(r"\A---\n.*?\n---\n", "", f.read_text(), flags=re.S).strip()
        out.append(f"<skill name=\"{f.parent.name}\">\n{body}\n</skill>")
    return "\n\n".join(out)


def system_prompt(arm: str, args) -> str:
    """The system prompt an arm's session runs with (recorded in each ledger row)."""
    skill = bool(arm == "B" and args.causely_skill)
    return (platform(args.cluster, arm) + "\n" + first_step(arm, args.cluster, args.trigger, skill=skill)
            + ("\n\n" + skill_text(args.causely_skill) if skill else ""))


def build_cmd(arm: str, prompt: str, args, mcp: Mcp) -> list[str]:
    cmd = [
        "claude", "--print", "--output-format", "stream-json", "--verbose",
        "--model", args.model, "--max-turns", str(args.max_turns),
        "--no-session-persistence",
        "--strict-mcp-config", "--mcp-config", str(mcp.paths[arm]),
        "--setting-sources", "", "--settings", AGENT_SETTINGS,
        "--tools", "",
        "--disallowedTools", ",".join(DENY_TOOLS),
        "--permission-mode", "bypassPermissions",
        "--append-system-prompt", system_prompt(arm, args),
        "--disable-slash-commands",
    ]
    return cmd + ["--", prompt]


def server_of(tool: str) -> str:
    parts = tool.split("__")
    return parts[1] if tool.startswith("mcp__") and len(parts) > 2 else "builtin"


def tool_result_text(block: dict) -> str:
    c = block.get("content")
    if isinstance(c, str):
        return c
    if isinstance(c, list):
        return "\n".join(x.get("text", "") for x in c if isinstance(x, dict))
    return json.dumps(c)


ANSWER_RE = re.compile(r"root cause", re.I)


def full_report(final: str, texts: list[str]) -> str:
    """The agent's answer. Usually its final message; but if that message holds no
    answer (e.g. a closing note after a failed tool call), the answer is the last
    earlier text block that has one, followed by the final note."""
    if ANSWER_RE.search(final or "") or not texts:
        return final
    answer = next((t for t in reversed(texts) if ANSWER_RE.search(t)), None)
    if not answer or answer == final:
        return final
    return answer + ("\n\n" + final if final else "")


def parse_stream(path: Path, arm: str) -> dict:
    calls, leaks, init, result = [], {}, {}, {}
    texts: list[str] = []  # each assistant text block, in order
    for line in path.read_text().splitlines():
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        t = ev.get("type")
        if t == "system" and ev.get("subtype") == "init":
            init = {"tools": ev.get("tools", []), "mcp_servers": ev.get("mcp_servers", []),
                    "skills": ev.get("skills", []), "plugins": [p.get("name") for p in ev.get("plugins", [])],
                    "model": ev.get("model"), "cwd": ev.get("cwd")}
        elif t == "assistant":
            for b in ev.get("message", {}).get("content", []):
                if isinstance(b, dict) and b.get("type") == "text" and b.get("text", "").strip():
                    texts.append(b["text"].strip())
                if isinstance(b, dict) and b.get("type") == "tool_use":
                    calls.append({"name": b["name"], "server": server_of(b["name"]), "input": b.get("input", {})})
        elif t == "user":
            content = ev.get("message", {}).get("content", [])
            for b in content if isinstance(content, list) else []:
                if isinstance(b, dict) and b.get("type") == "tool_result":
                    txt = tool_result_text(b)
                    for key, pat in LEAK_PATTERNS.items():
                        for m in re.finditer(pat, txt, re.I):
                            leaks.setdefault(key, []).append(txt[max(0, m.start() - 60): m.end() + 60])
        elif t == "result":
            result = ev
    per_server: dict[str, int] = {}
    for c in calls:
        per_server[c["server"]] = per_server.get(c["server"], 0) + 1
    first_causely = next((i + 1 for i, c in enumerate(calls) if c["server"] == "causely"), None)
    # Lockdown check: only MCP tools from this arm's servers may be present.
    tools = init.get("tools", [])
    bad_tools = [x for x in tools if server_of(x) not in ARM_SERVERS[arm] or x in DENY_TOOLS]
    servers = {s.get("name"): s.get("status") for s in init.get("mcp_servers", [])}
    plugin_names = [p.get("name") if isinstance(p, dict) else str(p) for p in init.get("plugins") or []]
    bad_plugins = [n for n in plugin_names
                   if n not in ALLOWED_PLUGINS]
    final = result.get("result", "")
    return {
        "report": full_report(final, texts),
        "final_message": final,
        "result_subtype": result.get("subtype"),
        "is_error": result.get("is_error"),
        "turns": result.get("num_turns"),
        "duration_s": round((result.get("duration_ms") or 0) / 1000, 1),
        "cost_usd": result.get("total_cost_usd"),
        "usage": result.get("usage", {}),
        "tool_calls": len(calls),
        "tool_calls_by_server": per_server,
        "tool_sequence": [c["name"] for c in calls],
        "first_tool": calls[0]["name"] if calls else None,
        "first_causely_call_position": first_causely,
        "leak_hits": {k: len(v) for k, v in leaks.items()},
        "leak_samples": {k: v[:5] for k, v in leaks.items()},
        "lockdown": {"ok": not bad_tools and not bad_plugins and set(servers) == ARM_SERVERS[arm]
                     and all(v == "connected" for v in servers.values()),
                     "unexpected_tools": bad_tools, "unexpected_plugins": bad_plugins, "mcp_servers": servers,
                     "skills": init.get("skills"), "plugins": init.get("plugins"),
                     "builtin_tools": [x for x in tools if not x.startswith("mcp__")]},
    }


# ── grading ──────────────────────────────────────────────────────────────────

SECTION = re.compile(r"^\W*(root\s*cause|evidence|impact|fix)\b[^\n]*$", re.I | re.M)


def sections(report: str) -> dict:
    marks = [(m.group(1).lower().replace(" ", ""), m.start(), m.end()) for m in SECTION.finditer(report)]
    out = {}
    for i, (name, _s, e) in enumerate(marks):
        end = marks[i + 1][1] if i + 1 < len(marks) else len(report)
        body = report[e:end].strip()
        # "Root cause: <text>" on the heading line itself
        line = report[_s:e]
        inline = line.split(":", 1)[1].strip(" *") if ":" in line else ""
        out.setdefault(name, (inline + "\n" + body).strip())
    return out


GRADE_SCHEMA = {
    "type": "object",
    "properties": {"verdict": {"type": "string", "enum": ["Correct", "Partial", "Wrong"]},
                   "reason": {"type": "string"}},
    "required": ["verdict", "reason"], "additionalProperties": False,
}


def grade(fault: dict, report: str, model: str) -> dict:
    sec = sections(report)
    rc, fix = sec.get("rootcause", ""), sec.get("fix", "")
    if not rc and not fix:
        return {"verdict": "Wrong", "reason": "No Root cause or Fix section in the report.", "graded_on": {}}
    prompt = (
        "You grade an incident diagnosis against ground truth. You see only the ground truth and "
        "the diagnosis's Root cause and Fix.\n\n"
        f"GROUND TRUTH\nculprit: {fault['culprit']}\ncorrect: {fault['correct'].strip()}\n"
        f"wrong: {fault['wrong'].strip()}\n\n"
        f"DIAGNOSIS\nRoot cause: {rc}\nFix: {fix}\n\n"
        "Verdict: Correct = names the culprit as the origin and a fix that addresses it. "
        "Partial = right area but incomplete (e.g. culprit named but fix misses it, or only part of a "
        "multi-entity culprit). Wrong = blames a victim or anything listed under 'wrong', or no cause. "
        "Return the verdict and one sentence of reason."
    )
    with tempfile.TemporaryDirectory() as d:
        p = subprocess.run(
            ["claude", "--print", "--output-format", "json", "--model", model, "--tools", "",
             "--strict-mcp-config", "--mcp-config", '{"mcpServers":{}}', "--setting-sources", "",
             "--settings", AGENT_SETTINGS, "--disable-slash-commands", "--no-session-persistence", "--max-turns", "2",
             "--json-schema", json.dumps(GRADE_SCHEMA), "--", prompt],
            cwd=d, capture_output=True, text=True, timeout=300, env=agent_env(),
            stdin=subprocess.DEVNULL)
    try:
        res = json.loads(p.stdout)
        out = res.get("structured_output") or json.loads(res.get("result", "{}"))
        out["grader_cost_usd"] = res.get("total_cost_usd")
    except Exception as e:  # noqa: BLE001
        out = {"verdict": None, "reason": f"grader failed: {e}: {p.stderr[-300:]}"}
    out["graded_on"] = {"root_cause": rc, "fix": fix}
    return out


# ── main loop ────────────────────────────────────────────────────────────────

def causely_match(alert: dict, records: list) -> dict | None:
    """The newest Causely record of a Grafana alert: same alert name, and an entity
    named after its pod or service in the namespace."""
    lb = alert["labels"]
    names = {f"{lb.get('namespace')}/{lb[k]}" for k in ("pod", "service_name") if lb.get(k)}
    for r in records:
        if r.get("alert_name") == lb.get("alertname") and (r.get("entity") or {}).get("name") in names:
            return r
    return None


def linked_alerts(args, env: "Env", mcp: "Mcp", since: datetime) -> tuple[list, list, dict]:
    """Wait up to --link-wait-min for Causely to link firing alerts to issues.
    Returns (linked, unlinked, stats); each item is (grafana_alert, causely_record)."""
    deadline = time.time() + args.link_wait_min * 60
    first_link = None
    while True:
        try:
            firing = env.grafana_alerts()
        except Exception as e:  # noqa: BLE001
            firing = []
            log(f"   could not read Grafana alerts: {e}")
        records = mcp.causely_alerts(args.cluster, since)
        if isinstance(records, dict):
            log(f"   could not read Causely alerts: {records.get('error')}")
            records = []
        pairs = [(a, causely_match(a, records)) for a in firing]
        linked = [(a, r) for a, r in pairs if r and r.get("issues")]
        unlinked = [(a, r) for a, r in pairs if not (r and r.get("issues"))]
        if linked and first_link is None:
            first_link = time.time()
        # Go once every firing alert is linked, --link-settle-min after the first link
        # (victim alerts can link several minutes after the culprit's), or at the deadline.
        if firing and not unlinked or (first_link and time.time() - first_link >= args.link_settle_min * 60) \
                or time.time() >= deadline:
            waited = round(args.link_wait_min * 60 - (deadline - time.time()))
            return linked, unlinked, {"firing": len(firing), "linked": len(linked), "link_wait_s": waited}
        time.sleep(60)


def alert_prompt(alert: dict, closing: str) -> str:
    """An on-call page for one firing alert: what Alertmanager would show, nothing
    about the fault."""
    lb, ann = alert["labels"], alert.get("annotations") or {}
    keep = ("alertname", "severity", "cluster", "namespace", "service_name", "server_address", "pod", "datname")
    labels = ", ".join(f"{k}={lb[k]}" for k in keep if lb.get(k))
    return (f"You were paged by this alert, firing since {alert.get('startsAt', '?')}:\n"
            f"  {lb.get('alertname', '?')} [{lb.get('severity', '?')}]: {ann.get('summary', '').strip()}\n"
            f"  labels: {labels}\n"
            f"Investigate what is causing it. {closing}")


def run_one(fault: dict, rep: int, args, env: Env, mcp: Mcp, closing: str, ledger: Path, run_id: str) -> None:
    prompt = f"{fault['prompt'].strip()} {closing}"
    log(f"== {fault['id']} rep {rep}: reset + wait for clean baseline")
    env.reset()
    if args.warmup_min:
        env.wait_warmup(args.warmup_min)
    # Arm B is told to read diagnoses that started in the last CAUSELY_WINDOW_MIN
    # minutes, start_delay_min after injection. Anything still active that
    # started inside that window must not predate the injection.
    gate_min = CAUSELY_WINDOW_MIN - args.start_delay_min
    gate = ((lambda: mcp.causely_recent(gate_min, CAUSELY_GATE_MIN_AGE_MIN))
            if args.causely_gate and gate_min > 0 else None)
    checks = {"churn": lambda: env.churn(args.churn_window_min), "redis": env.redis_drift}
    if args.causely_gate:
        checks["version_changed"] = lambda: mcp.version_changes(args.cluster)
    baseline = env.wait_clean(args.baseline_timeout_min * 60, causely_recent=gate, checks=checks,
                              quiet_s=args.quiet_min * 60)
    log(f"   baseline: {baseline}")
    if not baseline["clean"] and not args.allow_dirty_baseline:
        row = {"run_id": run_id, "cluster": args.cluster, "fault": fault["id"], "tier": fault["tier"],
               "rep": rep, "error": "baseline not clean", "baseline": baseline}
        with open(ledger, "a") as f:
            f.write(json.dumps(row) + "\n")
        return

    ignored = []
    # Alert mode follows the alert -> issue link. Causely reopens the same issue when a
    # fault recurs, so ignoring "stale" issues would hide the very issue the alerts
    # link to; the baseline gate already keeps leftover diagnoses out.
    if args.ignore_stale_issues and args.trigger == "alerts":
        log("   ignore-stale-issues: skipped in alert mode (it would hide the issues alerts link to)")
    elif args.ignore_stale_issues:
        link_wait = args.link_wait_min if args.trigger == "alerts" else 0
        ignored = mcp.ignore_stale_issues(args.start_delay_min + link_wait + args.session_timeout_min
                                          + IGNORE_MARGIN_MIN)
    try:
        _inject_and_run(fault, rep, args, env, mcp, prompt, closing, ledger, run_id, baseline, ignored)
    finally:
        if ignored:
            mcp.unignore_issues(ignored)
            log(f"   unignored {len(ignored)} issue(s)")


def _inject_and_run(fault: dict, rep: int, args, env: Env, mcp: Mcp, prompt: str, closing: str,
                    ledger: Path, run_id: str, baseline: dict, ignored: list) -> None:
    log(f"   inject: {fault['inject'].strip()}")
    inj = sh(fault["inject"], env.env, timeout=900)
    injected_at = now()
    if inj.returncode != 0:
        log(f"   inject FAILED: {inj.stderr.strip()[-300:]}")
    log(f"   waiting {args.start_delay_min} min before starting both arms")
    time.sleep(args.start_delay_min * 60)

    snapshot = mcp.causely_snapshot(fault["detect_entities"])
    # One trigger = one prompt that both arms get. Prompt mode: the fault's prompt.
    # Alert mode: every firing ab_alert, each with its own A and B session.
    triggers = [{"tag": "", "prompt": prompt, "alert": None}]
    if args.trigger == "alerts":
        # Only alerts Causely has linked to an issue get sessions: the alert -> issue
        # link is the path arm B is meant to follow. The rest are recorded, unused.
        linked, unlinked, link_stats = linked_alerts(args, env, mcp, injected_at)
        def name(a):
            lb = a["labels"]
            return (f"{lb.get('alertname')} {lb.get('service_name', '')}"
                    f"{'->' + lb['server_address'] if lb.get('server_address') else ''}")
        def causely_view(r):
            if not r:
                return None
            v = {k: r.get(k) for k in ("alert_name", "entity", "symptom_name", "mapping_state",
                                       "created_at", "last_seen_at")}
            v["issues"] = [mcp.issue_summary(i["id"]) for i in r.get("issues") or []]
            return v
        log(f"   {link_stats['firing']} alert(s) firing, {link_stats['linked']} linked to a Causely issue "
            f"after {link_stats['link_wait_s']}s: "
            + "; ".join(f"{name(a)} -> {[(i.get('name'), mcp.issue_summary(i['id'])['entity']) for i in r['issues']]}"
                        for a, r in linked))
        if unlinked:
            log("   not linked (no session): " + "; ".join(name(a) for a, _ in unlinked))
        if len(linked) > args.max_alerts:
            log(f"   only the first {args.max_alerts} (oldest) get sessions")
        linked.sort(key=lambda p: p[0].get("startsAt") or "")
        unused = [{"labels": a["labels"], "causely": causely_view(r)} for a, r in unlinked]
        triggers = [{"tag": f"-a{i:02d}", "prompt": alert_prompt(a, closing),
                     "alert": {"labels": a["labels"], "annotations": a.get("annotations"),
                               "startsAt": a.get("startsAt"), "causely": causely_view(r),
                               **link_stats, "unlinked": unused}}
                    for i, (a, r) in enumerate(linked[:args.max_alerts], 1)]
    started_at = now()
    minutes = round((started_at - injected_at).total_seconds() / 60, 2)
    procs = {}
    for t in triggers:
        for arm in args.arms:
            work = Path(tempfile.mkdtemp(prefix="agent-"))  # empty cwd per session
            out = RUNTIME / "streams" / f"{run_id}-{fault['id']}-r{rep}{t['tag']}-{arm}.jsonl"
            out.parent.mkdir(parents=True, exist_ok=True)
            fh = open(out, "w")
            procs[(t["tag"], arm)] = (subprocess.Popen(build_cmd(arm, t["prompt"], args, mcp), cwd=work, stdout=fh,
                                                       stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                                       text=True, env=agent_env()), fh, out, work, t)
    log(f"   {len(procs)} session(s) started at +{minutes} min")
    deadline = time.time() + args.session_timeout_min * 60
    for p, fh, _out, _w, _t in procs.values():
        try:
            p.wait(timeout=max(1, deadline - time.time()))
        except subprocess.TimeoutExpired:
            p.kill()
        fh.close()

    log(f"   restore: {fault['restore'].strip()}")
    sh(fault["restore"], env.env, timeout=900)
    env.reset()   # the per-fault restore scripts reach one pod (deploy/<svc>); reset covers all
    restored = env.wait_clean(args.baseline_timeout_min * 60)
    log(f"   restore confirmed: {restored['clean']}")

    dead = []
    if args.trigger == "alerts" and not triggers:
        with open(ledger, "a") as f:
            f.write(json.dumps({"run_id": run_id, "cluster": args.cluster, "fault": fault["id"], "tier": fault["tier"],
                                "rep": rep, "trigger": "alerts", "error": "no alert linked to a Causely issue",
                                "link_stats": link_stats, "unlinked": unused,
                                "injected_at": injected_at.isoformat(), "baseline": baseline}) + "\n")
    for (tag, arm), (_p, _fh, out, work, t) in procs.items():
        r = parse_stream(out, arm)
        shutil.rmtree(work, ignore_errors=True)
        # A session that spent nothing and called no tool never ran (login,
        # quota, CLI failure): record it as an error, ungraded, and stop below.
        if not r.get("cost_usd") and not r.get("tool_calls_by_server"):
            r["error"] = f"session did not run: {str(r.get('report'))[:300]}"
            dead.append(f"{arm}{tag}")
        g = grade(fault, r["report"], args.grader_model) if not (args.no_grade or arm in dead) else {}
        row = {
            "run_id": run_id, "fault": fault["id"], "tier": fault["tier"], "arm": arm, "rep": rep,
            "cluster": args.cluster, "model": args.model, "max_turns": args.max_turns,
            "injected_at": injected_at.isoformat(), "started_at": started_at.isoformat(),
            "minutes_from_injection": minutes, "prompt": t["prompt"],
            "trigger": args.trigger, "alert": t["alert"], "system_prompt": system_prompt(arm, args),
            "causely_skill": (hashlib.sha256(skill_text(args.causely_skill).encode()).hexdigest()[:12]
                              if arm == "B" and args.causely_skill else None),
            "baseline": baseline, "restore_confirmed": restored,
            "causely_snapshot": snapshot, "ignored_issues": ignored,
            **r, "grade": g, "stream_file": str(out.relative_to(ROOT)),
        }
        with open(ledger, "a") as f:
            f.write(json.dumps(row) + "\n")
        log(f"   [{arm}{tag}] {r['result_subtype']} turns={r['turns']} calls={r['tool_calls_by_server']} "
            f"first_causely={r['first_causely_call_position']} cost=${r['cost_usd']} "
            f"leaks={r['leak_hits'] or 'none'} lockdown={r['lockdown']['ok']} grade={g.get('verdict')}")
    if dead:
        raise SystemExit(f"arm(s) {', '.join(dead)} did not run; stopping (see the ledger's error field)")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--model", default="claude-sonnet-5-5")
    ap.add_argument("--grader-model", default="claude-opus-5-5")
    ap.add_argument("--start-delay-min", type=float, default=15)
    ap.add_argument("--max-turns", type=int, default=40)
    ap.add_argument("--reps", type=int, default=1)
    ap.add_argument("--faults", default="all", help="comma-separated ids from prompts.yaml, or 'all'")
    ap.add_argument("--arms", default="A,B")
    ap.add_argument("--causely-skill", help="Causely skill dir (or a dir of skills); its SKILL.md text is "
                    "added to arm B's system prompt, since arm B has no Skill tool")
    ap.add_argument("--kube-context", default=None, help="admin context (default: current)")
    ap.add_argument("--kind-cluster", help="kind cluster name: regression images are kind-loaded, not pushed")
    ap.add_argument("--cluster", help="cluster name as Causely knows it; scopes arm B's prompt, the Causely "
                                      "snapshot and the baseline gate (default: --kind-cluster, else the "
                                      "kube context minus a 'kind-' prefix)")
    ap.add_argument("--grafana-url", default="http://localhost:3000")
    ap.add_argument("--prometheus-url", default="http://localhost:9090")
    ap.add_argument("--causely-url", default="https://api.causely.app/mcp")
    ap.add_argument("--grafana-mcp-bin")
    ap.add_argument("--k8s-mcp-bin")
    ap.add_argument("--npx-bin")
    ap.add_argument("--baseline-timeout-min", type=float, default=90,
                    help="max wait for a clean baseline; a fault whose baseline is still dirty is skipped "
                         "and logged (pods Ready, no alert, no recent Causely diagnosis, no pod churn, Redis "
                         "at its start-up limits, no active Causely VersionChanged)")
    ap.add_argument("--warmup-min", type=float, default=0,
                    help="before the baseline check, wait until the Causely agent has run this many minutes "
                         "on the cluster, so a fresh cluster has history (0 = no wait)")
    ap.add_argument("--quiet-min", type=float, default=10,
                    help="the baseline must stay clean this long in a row before injecting")
    ap.add_argument("--churn-window-min", type=float, default=CAUSELY_WINDOW_MIN,
                    help="no pod may have been created or restarted within this many minutes")
    ap.add_argument("--shuffle-seed", type=int,
                    help="shuffle the fault order in each rep (seeded by this value and the rep number)")
    ap.add_argument("--no-causely-gate", dest="causely_gate", action="store_false",
                    help="don't wait for recent Causely diagnoses to clear before injecting")
    ap.add_argument("--ignore-stale-issues", action="store_true",
                    help="WRITES to the Causely tenant: before each fault, ignore open issues in the namespace "
                         "on --cluster whose diagnoses have ended (left over from earlier faults), and unignore "
                         "them after the arms finish. Off by default.")
    ap.add_argument("--session-timeout-min", type=float, default=45)
    ap.add_argument("--trigger", choices=["prompt", "alerts"], default="prompt",
                    help="prompt: both arms get the fault's prompt. alerts: after the same wait, one arm A and "
                         "one arm B session per firing Grafana alert labelled ab_alert=\"true\" "
                         "(eval/alerts), each prompted with that alert")
    ap.add_argument("--link-wait-min", type=float, default=15,
                    help="with --trigger alerts, after --start-delay-min wait up to this long for Causely to "
                         "link firing alerts to issues; only linked alerts get sessions")
    ap.add_argument("--link-settle-min", type=float, default=15,
                    help="with --trigger alerts, after the first alert links, wait at most this long for the "
                         "rest (victim alerts link later than the culprit's); capped by --link-wait-min")
    ap.add_argument("--max-alerts", type=int, default=10,
                    help="with --trigger alerts, at most this many alerts (oldest first) get sessions")
    ap.add_argument("--allow-dirty-baseline", action="store_true")
    ap.add_argument("--no-grade", action="store_true")
    ap.add_argument("--ledger", help="JSONL ledger path (default eval/results/ledger_<run>.jsonl)")
    ap.add_argument("--dry-run", action="store_true", help="print prompts and commands, touch nothing")
    args = ap.parse_args()
    args.arms = [a.strip().upper() for a in args.arms.split(",")]

    spec = yaml.safe_load((EVAL / "prompts.yaml").read_text())
    closing = spec["closing"]
    faults = spec["faults"]
    if args.faults != "all":
        want = [f.strip() for f in args.faults.split(",")]
        unknown = set(want) - {f["id"] for f in faults}
        if unknown:
            raise SystemExit(f"unknown faults: {sorted(unknown)}")
        faults = [f for f in faults if f["id"] in want]

    if not args.kube_context and not args.dry_run:
        args.kube_context = subprocess.run(["kubectl", "config", "current-context"],
                                           capture_output=True, text=True, check=True).stdout.strip()
    if not args.cluster:
        ctx = args.kube_context or ""
        args.cluster = args.kind_cluster or (ctx[5:] if ctx.startswith("kind-") else ctx) or "<cluster>"

    if args.dry_run:
        for f in faults:
            print(f"[{f['tier']}] {f['id']}\n  prompt : {f['prompt'].strip()} {closing}\n"
                  f"  inject : {f['inject'].strip()}\n  restore: {f['restore'].strip()}\n"
                  f"  culprit: {f['culprit']}")
        for arm in args.arms:
            print(f"\nsystem prompt {arm}:\n{system_prompt(arm, args)}")
        return

    RESULTS.mkdir(exist_ok=True)
    run_id = now().strftime("%Y%m%dT%H%M%SZ")
    ledger = Path(args.ledger) if args.ledger else RESULTS / f"ledger_{run_id}.jsonl"
    log(f"run {run_id}  model={args.model}  context={args.kube_context}  cluster={args.cluster}  ledger={ledger}")
    preflight_login(args.model)
    env = Env(args)
    mcp = Mcp(args, env)
    try:
        for rep in range(1, args.reps + 1):
            order = list(faults)
            if args.shuffle_seed is not None:
                random.Random(f"{args.shuffle_seed}-{rep}").shuffle(order)
                log(f"rep {rep} order: {', '.join(f['id'] for f in order)}")
            for f in order:
                run_one(f, rep, args, env, mcp, closing, ledger, run_id)
    finally:
        log("final reset")
        env.reset()
    log(f"done: {ledger}")


if __name__ == "__main__":
    main()
