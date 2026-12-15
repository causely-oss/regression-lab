#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# deploy.sh — deploy the platform to a single-node kind cluster that already
# runs grafana/otel-lgtm (namespace lgtm) and, optionally, the Causely agent
# (namespace causely). Run k8s/kind/build-load.sh first.
#
# Differences from `kubectl apply -f k8s/`:
#   * images: regression-lab/<svc>:<TAG> built and kind-loaded locally
#   * no Prometheus-Operator CRs (PodMonitor/ScrapeConfig/PrometheusRule) and
#     no Grafana-sidecar dashboard ConfigMap (no monitoring namespace here)
#   * the collector is replaced by k8s/kind/otel-collector.yaml
#   * the read-only agent identity (k8s/agent/rbac.yaml) is applied
#
# Usage: KUBE_CONTEXT=kind-<name> KIND_CLUSTER=<name> TAG=build-<sha> bash k8s/kind/deploy.sh
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CTX="${KUBE_CONTEXT:?set KUBE_CONTEXT}"
TAG="${TAG:-build-$(git -C "$ROOT" rev-parse --short=12 HEAD)}"
REPO="${IMAGE_REPO:-regression-lab}"
KEXP_IMAGE="${KAFKA_EXPORTER_IMAGE:-kafka-exporter:kind}"
k() { kubectl --context "$CTX" "$@"; }

if [ -n "${KIND_CLUSTER:-}" ]; then
  # kind load cannot import multi-platform images; flatten to a single-arch one.
  if ! docker image inspect "$KEXP_IMAGE" >/dev/null 2>&1; then
    echo "FROM danielqsj/kafka-exporter:latest" | docker buildx build --provenance=false --load -t "$KEXP_IMAGE" - >/dev/null
  fi
  kind load docker-image "$KEXP_IMAGE" --name "$KIND_CLUSTER" >/dev/null
fi

render() {
  python3 - "$REPO" "$TAG" "$KEXP_IMAGE" "$@" <<'PY'
import re, sys, yaml
repo, tag, kexp, files = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4:]
out = []
for f in files:
    for d in yaml.safe_load_all(open(f)):
        if not d:
            continue
        if d.get("apiVersion", "").startswith("monitoring.coreos.com/"):
            continue
        if d.get("metadata", {}).get("namespace") == "monitoring":
            continue
        out.append(d)
s = yaml.safe_dump_all(out, sort_keys=False)
s = re.sub(r"docker\.io/causely-oss/kafka-exporter:\S+", kexp, s)
s = re.sub(r"docker\.io/causely-oss/([a-z0-9-]+):\S+", rf"{repo}/\1:{tag}", s)
print(s)
PY
}

cd "$ROOT/k8s"
render 00-namespace.yaml 01-configmaps.yaml 02-data-stores.yaml 03-app.yaml 04-observability.yaml \
       05-hpa.yaml 06-otel-collector.yaml | k apply -f - >/dev/null
k apply -f kind/otel-collector.yaml >/dev/null
k -n scenario-01 rollout restart deploy/otel-collector >/dev/null
k apply -f agent/rbac.yaml >/dev/null
echo "applied (images $REPO/*:$TAG); waiting for rollouts"
for d in $(k -n scenario-01 get deploy -o name); do
  k -n scenario-01 rollout status "$d" --timeout=300s >/dev/null || echo "  not ready: $d"
done
# Start the load only once every service is Ready. Load sent while pods are
# still starting gets 502/504s that Causely records as an incident; an agent
# that searches past diagnoses then reads that start-up burst as a cause.
render 04-loadgen.yaml | k apply -f - >/dev/null
for d in $(k -n scenario-01 get deploy -o name | grep load-gen); do
  k -n scenario-01 rollout status "$d" --timeout=300s >/dev/null || echo "  not ready: $d"
done
echo "load generator started"
k -n scenario-01 get pods --no-headers | awk '{print $3}' | sort | uniq -c
