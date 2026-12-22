#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# causely-webhook.sh — point the Causely mediator's generic webhook at the v2
# receiver (world B's trigger), using a Mediator-based notification config: a
# labelled secret in the causely namespace of the LAB cluster. Nothing is set
# in the Causely UI. The mediator sends from inside the cluster, so the receiver
# on the operator machine is reached as host.docker.internal; nothing is
# exposed to the internet.
#
#   causely-webhook.sh apply  <kube-context> <cluster-name> <token-file>
#   causely-webhook.sh remove <kube-context>
#
# Object type "issue": objectId is the Issue ID that get_issue_details takes.
# Filtered to the lab namespace on this cluster. The mediator reads notification
# secrets at start, so it is restarted.
set -euo pipefail
cmd="${1:?usage}"; ctx="${2:?kube context}"
URL="${RECEIVER_URL:-http://host.docker.internal:8787/causely}"
k() { kubectl --context "$ctx" -n causely "$@"; }
restart() {
  local d; d=$(k get deploy -o name | grep -m1 mediator) || { echo "no mediator deployment"; exit 1; }
  k rollout restart "$d" && k rollout status "$d" --timeout=300s
}
case "$cmd" in
apply)
  cluster="${3:?cluster name}"; token_file="${4:?token file}"
  filters=$(printf '[{"field":"labels.k8s.cluster.name","operator":"equals","value":"%s"},{"field":"labels.k8s.namespace.name","operator":"equals","value":"scenario-01"}]' "$cluster")
  k create secret generic lab-v2-webhook --dry-run=client -o yaml \
    --from-literal=notif_config_name=lab-v2-webhook \
    --from-literal=notif_config_type=Generic \
    --from-literal=notif_config_url="$URL" \
    --from-literal=notif_config_token="Bearer $(cat "$token_file")" \
    --from-literal=notif_config_objecttype=issue \
    --from-literal=notif_config_filters="$filters" \
    --from-literal=notif_config_filters_enabled=true \
    --from-literal=notif_config_global=false \
    | kubectl label --local -f - causely.ai/notif-config=Generic -o yaml \
    | k apply -f -
  restart ;;
remove)
  k delete secret lab-v2-webhook --ignore-not-found
  restart ;;
*) echo "usage: $0 apply|remove ..."; exit 2 ;;
esac
