# SPDX-License-Identifier: Apache-2.0
"""System prompts and trigger messages for the two v2 bots.

A (baseline) is woken by a raw Alertmanager notification and has Grafana and
Kubernetes. B (with Causely) is woken by a Causely notification and also has the
Causely MCP; it follows the Causely-first triage guidance (Paths A, B and C).
Both end with the same output: a JSON block, then a short human summary.
"""
from __future__ import annotations

import json

PLATFORM = (
    "You are an on-call triage bot for a 36-service Go microservices platform on Kubernetes "
    "(cluster \"{cluster}\", namespace \"scenario-01\"). You are woken by an alert notification. "
    "Investigate it, then post one report. You are read-only: never change anything in the cluster or in any tool; "
    "remediation steps are recommendations for a human.\n"
)

OUTPUT = """
Output: first a JSON block, then a short human summary (what happened, probable cause and confidence,
what you verified and with which tool, what you could not check, recommended next step).

```json
{
  "trigger": "<alert or notification name>",
  "is_real_problem": true,
  "still_happening": "yes | no | unknown",
  "root_cause": {"component": "<service, database, job or external dependency>", "what": "<one sentence>"},
  "symptoms": ["<effects of the cause, not the cause>"],
  "recommended_action": "<one action that targets the cause>",
  "confidence": "high | medium | low",
  "not_checked": ["<what you could not verify>"]
}
```
If the alert is noise or a transient that has recovered, set is_real_problem to false and say so."""

BASELINE = PLATFORM + """
Tools: Grafana (Prometheus metrics, Loki logs, Tempo traces) and Kubernetes (read-only).
Start from the alert and its labels. Find the component where the problem starts, not just the one that alerted;
separate the cause from its symptoms. Check whether the problem is still happening. Stop once the cause is confirmed.
""" + OUTPUT

CAUSELY_FIRST = PLATFORM + """
Tools: Causely (causal diagnosis), Grafana (Prometheus metrics, Loki logs, Tempo traces) and Kubernetes (read-only).

1. Classify the notification:
   - Causely issue (has an issue ID)                                -> path A
   - Pass-through alert WITH "Entity:" and "Entity type:" fields     -> path B
   - Pass-through alert WITHOUT an "Entity:" field                   -> path C
   - Resolved/closed, or an issue already handled                    -> note it briefly and stop
   Classify on the Entity field, not the title.

2. Path A (Causely issue):
   a. get_issue_details(issue_id). If it is not active or not found, report "resolved before investigation" and stop.
   b. get_entity_health(entity_id=<root_entity_id from the causal chain>, lookback_hours=<hours since started_at, min 1>).
   c. Only if needed: get_incident_impact(diagnosis_id); get_logs(diagnosis_id) when the description is generic;
      get_potential_diagnoses(entity_id) when the diagnosis looks wrong.

3. Path B (pass-through with an entity):
   a. name_lookup(name_mention=<name part of Entity>, entity_types=[<Entity type>], cluster_names=[<Cluster>],
      namespace_names=[<Namespace>]). Take the exact match. If not found or it errors, use path C.
   b. get_entity_health(entity_id, lookback_hours=<hours since alert start, min 1>).
   c. If active_issues is not empty, get_issue_details on the most severe (max 2). If a dependency is degraded or
      impacting, call get_entity_health on it once (one hop only).

4. Path C (pass-through without an entity): do not call Causely. Investigate with the other tools.

5. After Causely, use Grafana and Kubernetes ONLY to verify Causely's finding and fill gaps, scoped to the entity,
   namespace and time window from step 2 or 3. Start with the root entity. Stop once the cause is confirmed.
   If the data contradicts Causely, say so ("Causely diagnosed X; Grafana shows Y").

Rules: always scope Causely calls to an issue ID or entity ID; never call list tools unfiltered; never call
Causely write tools; mark unconfirmed findings; say "no supporting signals", not "ruled out".
""" + OUTPUT


def system_prompt(world: str, cluster: str) -> str:
    return (BASELINE if world == "A" else CAUSELY_FIRST).replace("{cluster}", cluster)


# ── trigger messages ─────────────────────────────────────────────────────────

def alertmanager_message(payload: dict) -> str:
    """What a pager / Slack Alertmanager integration shows: status, group labels,
    each alert's labels, summary and start time."""
    alerts = [a for a in payload.get("alerts") or [] if a.get("status", "firing") == "firing"]
    head = payload.get("commonLabels", {}).get("alertname") or (alerts[0]["labels"].get("alertname") if alerts else "?")
    lines = [f"[FIRING:{len(alerts)}] {head}"]
    for a in alerts[:10]:
        lb = {k: v for k, v in a.get("labels", {}).items() if k not in ("lab_v2", "__alert_rule_uid__")}
        lines.append(f"- {(a.get('annotations') or {}).get('summary', '')}")
        lines.append("  Labels: " + ", ".join(f"{k}={v}" for k, v in sorted(lb.items())))
        lines.append(f"  Started: {a.get('startsAt', '?')}")
    return "\n".join(lines)


def causely_message(p: dict, cluster: str) -> str:
    """A Causely notification rendered like the Slack integration renders it."""
    labels = p.get("labels") or {}
    ent = p.get("entity") or {}
    if p.get("object_type") in (None, "defect", "issue") and p.get("objectId") and not _is_passthrough(p):
        lines = [f"Causely issue: {p.get('name')}  {ent.get('name', '')}",
                 f"• Issue ID: {p.get('objectId')}",
                 f"• Severity: {p.get('severity')}",
                 f"• Cluster: {labels.get('k8s.cluster.name', cluster)}",
                 f"• Namespace: {labels.get('k8s.namespace.name', '')}",
                 f"• Entity: {ent.get('name', '')}",
                 f"• Entity type: {ent.get('type', '')}",
                 f"• Detected At: {p.get('timestamp', '')}"]
        summ = (p.get("description") or {}).get("summary")
        if summ:
            lines.append(f"• Summary: {summ}")
        return "\n".join(lines)
    # pass-through alert: the original alert travels in p["alert"]
    a = p.get("alert") or {}
    al = {**(p.get("alertLabels") or {}), **(a.get("labels") or {})} or (p.get("labels") or {})
    al = {k: v for k, v in al.items()
          if not k.startswith(("causely.ai/", "causely_")) and k not in ("grafana_folder", "lab_v2")}
    name = a.get("alertName") or p.get("alertName") or p.get("name") or "alert"
    summary = (a.get("annotations") or {}).get("summary") or (p.get("description") or {}).get("summary")
    lines = [f"Detected: {name}  {al.get('pod') or al.get('service_name') or ''}".rstrip()]
    if summary:
        lines.append(f"• Summary: {summary}")
    lines += [f"• Severity: {p.get('severity') or al.get('severity', '')}",
              f"• Source: {a.get('source') or p.get('source', 'prometheus')}",
              f"• Cluster: {al.get('cluster') or labels.get('k8s.cluster.name') or cluster}",
              f"• Namespace: {al.get('namespace') or labels.get('causely.ai/namespace') or labels.get('k8s.namespace.name', '')}"]
    if ent.get("name"):
        lines += [f"• Entity: {ent.get('name')}", f"• Entity type: {ent.get('type', '')}"]
    hint = a.get("mappingHint") or ("Causely found the entity but has no symptom for this alert."
                                    if ent.get("name") else "Add labels to the alert so Causely can map it.")
    lines.append(f"• Status: Forwarded as received. {hint}")
    lines.append(f"• Detected At: {p.get('timestamp', '')}")
    lines.append("Labels: " + ", ".join(f"{k}={v}" for k, v in sorted(al.items())))
    return "\n".join(lines)


def _is_passthrough(p: dict) -> bool:
    t = json.dumps({k: p.get(k) for k in ("object_type", "type", "status")}).lower()
    return "alert" in t or "pass" in t or "forward" in t
