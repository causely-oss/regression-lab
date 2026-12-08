#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# make-kubeconfig.sh — write a kubeconfig for the read-only oncall-agent
# ServiceAccount (k8s/agent/rbac.yaml). Uses a short-lived TokenRequest token,
# so nothing long-lived is stored in the cluster.
#
# Usage: bash k8s/agent/make-kubeconfig.sh <out-path> [admin-context] [duration]
set -euo pipefail

OUT="${1:?usage: make-kubeconfig.sh <out-path> [admin-context] [duration]}"
CTX="${2:-$(kubectl config current-context)}"
DURATION="${3:-12h}"
NS="${NAMESPACE:-scenario-01}"
SA=oncall-agent

kubectl --context "$CTX" apply -f "$(dirname "$0")/rbac.yaml" >/dev/null
TOKEN=$(kubectl --context "$CTX" -n "$NS" create token "$SA" --duration "$DURATION")
CLUSTER=$(kubectl config view -o jsonpath="{.contexts[?(@.name=='$CTX')].context.cluster}")
SERVER=$(kubectl config view -o jsonpath="{.clusters[?(@.name=='$CLUSTER')].cluster.server}")
CA=$(kubectl config view --raw -o jsonpath="{.clusters[?(@.name=='$CLUSTER')].cluster.certificate-authority-data}")

umask 077
cat > "$OUT" <<KCFG
apiVersion: v1
kind: Config
clusters:
- name: platform
  cluster:
    server: ${SERVER}
    certificate-authority-data: ${CA}
users:
- name: ${SA}
  user:
    token: ${TOKEN}
contexts:
- name: platform
  context:
    cluster: platform
    user: ${SA}
    namespace: ${NS}
current-context: platform
KCFG
echo "wrote $OUT (context=platform, namespace=$NS, sa=$SA, ttl=$DURATION)"
