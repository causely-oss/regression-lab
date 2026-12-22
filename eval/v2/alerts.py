#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Load eval/v2/rules.yaml into the lab's Grafana and route every alert two ways:

  1. to the Causely mediator's Alertmanager endpoint (Causely's alert intake), and
  2. to the v2 receiver (eval/v2/receiver.py), which turns each new alert group
     into one baseline-bot investigation.

Uses the same Grafana helpers as eval/alerts/apply.py; the v1 folder, contact
point and route are left alone (remove them with apply.py --remove).

    python eval/v2/alerts.py --cluster <name> --receiver-url http://host.docker.internal:8787/alertmanager
    python eval/v2/alerts.py --cluster <name> --remove
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "alerts"))
from apply import Grafana, build_rules  # noqa: E402

RULES = Path(__file__).with_name("rules.yaml")
CONTACTS = {"mediator": "lab-v2-causely-mediator", "receiver": "lab-v2-baseline-receiver"}


def routes_for(spec: dict) -> list[dict]:
    (k, v), = spec["labels"].items()
    match = [[k, "=", v]]
    return [
        # Causely sees every alert and its updates, as with any Alertmanager intake.
        {"receiver": CONTACTS["mediator"], "object_matchers": match,
         "group_by": ["alertname", "namespace", "pod", "server_address"],
         "group_wait": "10s", "group_interval": "1m", "repeat_interval": "1m", "continue": True},
        # The baseline bot: one notification per new alert group, like a pager.
        {"receiver": CONTACTS["receiver"], "object_matchers": match,
         "group_by": ["alertname", "service_name", "server_address", "consumergroup", "node", "daemonset",
                      "job_name", "namespace", "pod"],
         "group_wait": "30s", "group_interval": "5m", "repeat_interval": "12h", "continue": False},
    ]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--grafana-url", default="http://localhost:3000")
    ap.add_argument("--cluster", required=True)
    ap.add_argument("--mediator-url", default="http://mediator.causely:9093/api/v1/alerts")
    ap.add_argument("--receiver-url", default="http://host.docker.internal:8787/alertmanager")
    ap.add_argument("--receiver-token-file", help="bearer token the receiver checks (run_v2.py --receiver-token-file)")
    ap.add_argument("--datasource-uid", default="prometheus")
    ap.add_argument("--remove", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    spec = yaml.safe_load(RULES.read_text())
    g = Grafana(args.grafana_url)
    folder = spec["folder"]
    rules = build_rules(spec, args.cluster, args.datasource_uid)
    token = Path(args.receiver_token_file).read_text().strip() if args.receiver_token_file else ""
    contacts = [
        {"uid": CONTACTS["mediator"], "name": CONTACTS["mediator"], "type": "webhook", "disableResolveMessage": False,
         "settings": {"url": args.mediator_url, "httpMethod": "POST"}},
        {"uid": CONTACTS["receiver"], "name": CONTACTS["receiver"], "type": "webhook", "disableResolveMessage": False,
         "settings": {"url": args.receiver_url, "httpMethod": "POST",
                      "authorization_scheme": "Bearer", "authorization_credentials": token}},
    ]
    if args.dry_run:
        contacts[1]["settings"]["authorization_credentials"] = "<redacted>"
        print(json.dumps({"folder": folder, "rules": rules, "contact_points": contacts,
                          "routes": routes_for(spec)}, indent=2))
        return

    policy = g.call("GET", "/api/v1/provisioning/policies")
    others = [r for r in policy.get("routes") or [] if r.get("receiver") not in CONTACTS.values()]
    existing = {c.get("uid") for c in g.call("GET", "/api/v1/provisioning/contact-points")}

    if args.remove:
        policy["routes"] = others
        g.call("PUT", "/api/v1/provisioning/policies", policy)
        if g.call("GET", f"/api/folders/{folder['uid']}", ok404=True):
            g.call("DELETE", f"/api/folders/{folder['uid']}?forceDeleteRules=true")
        for c in contacts:
            if c["uid"] in existing:
                g.call("DELETE", f"/api/v1/provisioning/contact-points/{c['uid']}")
        print("removed the v2 folder, contact points and routes")
        return

    if not g.call("GET", f"/api/folders/{folder['uid']}", ok404=True):
        g.call("POST", "/api/folders", {"uid": folder["uid"], "title": folder["title"]})
    g.call("PUT", f"/api/v1/provisioning/folder/{folder['uid']}/rule-groups/{spec['group']}",
           {"title": spec["group"], "folderUid": folder["uid"], "interval": spec["interval_seconds"], "rules": rules})
    for c in contacts:
        if c["uid"] in existing:
            g.call("PUT", f"/api/v1/provisioning/contact-points/{c['uid']}", c)
        else:
            g.call("POST", "/api/v1/provisioning/contact-points", c)
    policy["routes"] = routes_for(spec) + others
    g.call("PUT", "/api/v1/provisioning/policies", policy)
    print(f"{len(rules)} rules in folder {folder['uid']}; routed to {args.mediator_url} and {args.receiver_url}")


if __name__ == "__main__":
    sys.exit(main())
