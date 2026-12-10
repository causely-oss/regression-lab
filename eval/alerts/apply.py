#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Load eval/alerts/rules.yaml into a lab's Grafana and route the alerts to Causely.

Creates (or updates, idempotently) one Grafana folder and rule group with the
generic rules, a webhook contact point that posts to the Causely mediator's
Alertmanager endpoint, and one notification-policy route that sends every alert
labelled ab_alert="true" there. Other rules, contact points and routes in the
Grafana instance are left alone. --remove takes all of it out again.

    python eval/alerts/apply.py --cluster <name>            # Grafana at localhost:3000
    python eval/alerts/apply.py --cluster <name> --remove

Grafana credentials: GRAFANA_SERVICE_ACCOUNT_TOKEN, or GRAFANA_USERNAME and
GRAFANA_PASSWORD (default admin/admin, the lab's Grafana).
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

import yaml

RULES = Path(__file__).with_name("rules.yaml")
CONTACT_UID = "ab-causely-mediator"
CONTACT_NAME = "ab-causely-mediator"


class Grafana:
    def __init__(self, url: str):
        self.url = url.rstrip("/")
        tok = os.environ.get("GRAFANA_SERVICE_ACCOUNT_TOKEN")
        if tok:
            self.auth = f"Bearer {tok}"
        else:
            user = os.environ.get("GRAFANA_USERNAME") or "admin"
            pw = os.environ.get("GRAFANA_PASSWORD") or "admin"
            self.auth = "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()

    def call(self, method: str, path: str, body=None, ok404: bool = False):
        req = urllib.request.Request(self.url + path, method=method,
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={"Authorization": self.auth, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                raw = r.read()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            if ok404 and e.code == 404:
                return None
            raise SystemExit(f"{method} {path}: HTTP {e.code}: {e.read().decode()[:500]}")


def slug(name: str) -> str:
    return "ab-" + re.sub(r"(?<!^)(?=[A-Z])", "-", name).lower()


def build_rules(spec: dict, cluster: str, datasource: str) -> list[dict]:
    frag = spec["fragments"]
    out = []
    for r in spec["rules"]:
        expr = r["expr"]
        for k, v in frag.items():
            expr = expr.replace("{" + k + "}", v)
        out.append({
            "uid": slug(r["name"]), "title": r["name"], "folderUID": spec["folder"]["uid"],
            "ruleGroup": spec["group"], "condition": "C", "for": spec["for"],
            "noDataState": "OK", "execErrState": "OK",
            "labels": {**spec["labels"], "severity": r["severity"], "cluster": cluster},
            "annotations": {"summary": r["summary"]},
            "data": [
                {"refId": "A", "datasourceUid": datasource, "relativeTimeRange": {"from": 600, "to": 0},
                 "model": {"refId": "A", "expr": expr, "instant": True, "range": False}},
                {"refId": "C", "datasourceUid": "__expr__", "relativeTimeRange": {"from": 0, "to": 0},
                 "model": {"refId": "C", "type": "threshold", "expression": "A",
                           "conditions": [{"evaluator": {"type": "gt", "params": [0]}}]}},
            ],
        })
    return out


def route_for(spec: dict) -> dict:
    (k, v), = spec["labels"].items()
    return {"receiver": CONTACT_NAME, "object_matchers": [[k, "=", v]],
            "group_by": ["alertname", "namespace", "pod", "server_address"],
            "group_wait": "10s", "group_interval": "1m", "repeat_interval": "1m", "continue": False}


def is_ours(route: dict) -> bool:
    return route.get("receiver") == CONTACT_NAME


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--grafana-url", default="http://localhost:3000")
    ap.add_argument("--cluster", required=True, help="cluster name as Causely knows it (added as a `cluster` label)")
    ap.add_argument("--mediator-url", default="http://mediator.causely:9093/api/v1/alerts",
                    help="Causely mediator Alertmanager webhook, as Grafana inside the cluster reaches it")
    ap.add_argument("--datasource-uid", default="prometheus")
    ap.add_argument("--remove", action="store_true", help="take the folder, contact point and route out")
    ap.add_argument("--dry-run", action="store_true", help="print what would be sent")
    args = ap.parse_args()

    spec = yaml.safe_load(RULES.read_text())
    g = Grafana(args.grafana_url)
    folder = spec["folder"]
    rules = build_rules(spec, args.cluster, args.datasource_uid)
    contact = {"uid": CONTACT_UID, "name": CONTACT_NAME, "type": "webhook", "disableResolveMessage": False,
               "settings": {"url": args.mediator_url, "httpMethod": "POST"}}

    if args.dry_run:
        print(json.dumps({"folder": folder, "rules": rules, "contact_point": contact, "route": route_for(spec)}, indent=2))
        return

    policy = g.call("GET", "/api/v1/provisioning/policies")
    routes = [r for r in policy.get("routes") or [] if not is_ours(r)]

    if args.remove:
        policy["routes"] = routes
        g.call("PUT", "/api/v1/provisioning/policies", policy)
        if g.call("GET", f"/api/folders/{folder['uid']}", ok404=True):
            g.call("DELETE", f"/api/folders/{folder['uid']}?forceDeleteRules=true")
        if any(c.get("uid") == CONTACT_UID for c in g.call("GET", "/api/v1/provisioning/contact-points")):
            g.call("DELETE", f"/api/v1/provisioning/contact-points/{CONTACT_UID}")
        print(f"removed folder {folder['uid']}, contact point {CONTACT_UID} and its route")
        return

    if not g.call("GET", f"/api/folders/{folder['uid']}", ok404=True):
        g.call("POST", "/api/folders", {"uid": folder["uid"], "title": folder["title"]})
    g.call("PUT", f"/api/v1/provisioning/folder/{folder['uid']}/rule-groups/{spec['group']}",
           {"title": spec["group"], "folderUid": folder["uid"], "interval": spec["interval_seconds"], "rules": rules})
    if any(c.get("uid") == CONTACT_UID for c in g.call("GET", "/api/v1/provisioning/contact-points")):
        g.call("PUT", f"/api/v1/provisioning/contact-points/{CONTACT_UID}", contact)
    else:
        g.call("POST", "/api/v1/provisioning/contact-points", contact)
    policy["routes"] = [route_for(spec)] + routes
    g.call("PUT", "/api/v1/provisioning/policies", policy)
    print(f"{len(rules)} rules in folder {folder['uid']}; alerts with "
          f"{json.dumps(spec['labels'])} go to {args.mediator_url}")


if __name__ == "__main__":
    sys.exit(main())
