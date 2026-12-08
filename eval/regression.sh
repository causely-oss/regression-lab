#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# regression.sh — deploy / restore a code or config regression from its
# NEUTRAL branch, for eval/run_eval.py. Operator-side only.
#
#   regression.sh deploy  <service> <branch> image      build <service> from <branch>, roll it out
#   regression.sh deploy  <service> <branch> resources  apply only <service>'s resources block from <branch>
#   regression.sh restore <service>                     put back the image/resources saved at deploy time
#   regression.sh trigger <service> <port> <query>      set a runtime toggle (loopback, via exec)
#
# Image tags are build-<sha> of the branch commit: nothing scenario-named
# reaches the cluster. The loopback patch (k8s/patch-admin-loopback.py) is
# applied to the exported source before building, so a regression image never
# reopens /admin/config to non-loopback callers.
#
# Env: KUBE_CONTEXT (default: current), NAMESPACE (default scenario-01),
#      KIND_CLUSTER (if set: `kind load` instead of `docker push`),
#      IMAGE_REPO (default ghcr.io/causely-oss/regression-lab; local name when KIND_CLUSTER is set)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NS="${NAMESPACE:-scenario-01}"
CTX="${KUBE_CONTEXT:-$(kubectl config current-context)}"
STATE="$ROOT/eval/.runtime/regression"
mkdir -p "$STATE"
k() { kubectl --context "$CTX" -n "$NS" "$@"; }

save_baseline() {
  local svc="$1"
  [ -f "$STATE/$svc.json" ] && return 0   # keep the first (true) baseline
  k get deploy "$svc" -o json | python3 -c '
import json,sys
d=json.load(sys.stdin); c=d["spec"]["template"]["spec"]["containers"][0]
json.dump({"name":c["name"],"image":c["image"],"imagePullPolicy":c.get("imagePullPolicy","IfNotPresent"),
           "resources":c.get("resources",{})},sys.stdout)' > "$STATE/$svc.json"
}

cmd="${1:?usage}"; shift
case "$cmd" in
deploy)
  svc="$1"; branch="$2"; mode="$3"
  git -C "$ROOT" fetch -q origin "$branch" 2>/dev/null || true
  ref="origin/$branch"; git -C "$ROOT" rev-parse -q --verify "$ref" >/dev/null || ref="$branch"
  sha="$(git -C "$ROOT" rev-parse --short=12 "$ref")"
  save_baseline "$svc"
  if [ "$mode" = image ]; then
    tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
    git -C "$ROOT" archive "$ref" "environment/services/$svc" | tar -x -C "$tmp"
    python3 "$ROOT/k8s/patch-admin-loopback.py" "$tmp/environment/services" >/dev/null
    # neutral branches predate the Go 1.26 builder bump (unpinned deps need it)
    sed -i.bak 's/golang:1\.25-alpine/golang:1.26-alpine/' "$tmp/environment/services/$svc/Dockerfile"
    if [ -n "${KIND_CLUSTER:-}" ]; then
      img="${IMAGE_REPO:-regression-lab}/$svc:build-$sha"
      docker build -q -t "$img" "$tmp/environment/services/$svc" >/dev/null
      kind load docker-image "$img" --name "$KIND_CLUSTER" >/dev/null
      pull=IfNotPresent
    else
      img="${IMAGE_REPO:-ghcr.io/causely-oss/regression-lab}/$svc:build-$sha"
      docker build -q -t "$img" "$tmp/environment/services/$svc" >/dev/null
      docker push -q "$img" >/dev/null
      pull=Always
    fi
    cname="$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["name"])' "$STATE/$svc.json")"
    k patch deploy "$svc" --type=strategic -p "{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":\"$cname\",\"image\":\"$img\",\"imagePullPolicy\":\"$pull\"}]}}}}" >/dev/null
    k rollout status deploy/"$svc" --timeout=180s >/dev/null
    echo "deployed $svc image build-$sha"
  elif [ "$mode" = resources ]; then
    res="$(git -C "$ROOT" show "$ref:k8s/03-app.yaml" | python3 -c '
import sys,yaml,json
svc=sys.argv[1]
for d in yaml.safe_load_all(sys.stdin):
    if d and d.get("kind")=="Deployment" and d["metadata"]["name"]==svc:
        c=d["spec"]["template"]["spec"]["containers"][0]
        print(json.dumps({"name":c["name"],"resources":c["resources"]})); break
' "$svc")"
    [ -n "$res" ] || { echo "no Deployment $svc on $ref" >&2; exit 1; }
    k patch deploy "$svc" --type=strategic -p "{\"spec\":{\"template\":{\"spec\":{\"containers\":[$res]}}}}" >/dev/null
    # The regressed pod may never become Ready (that is the fault); don't fail on it.
    k rollout status deploy/"$svc" --timeout=90s >/dev/null 2>&1 || true
    echo "deployed $svc resources from build-$sha"
  else
    echo "unknown mode $mode" >&2; exit 2
  fi
  ;;
restore)
  svc="$1"
  [ -f "$STATE/$svc.json" ] || { echo "no saved baseline for $svc (nothing to restore)"; exit 0; }
  patch="$(python3 -c '
import json,sys
b=json.load(open(sys.argv[1]))
c={"name":b["name"],"image":b["image"],"imagePullPolicy":b["imagePullPolicy"],"resources":b["resources"]}
print(json.dumps({"spec":{"template":{"spec":{"containers":[c]}}}}))' "$STATE/$svc.json")"
  k patch deploy "$svc" --type=strategic -p "$patch" >/dev/null
  # strategic merge keeps keys that the regression added; replace resources wholesale
  k patch deploy "$svc" --type=json -p "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/resources\",\"value\":$(python3 -c 'import json,sys;print(json.dumps(json.load(open(sys.argv[1]))["resources"]))' "$STATE/$svc.json")}]" >/dev/null
  k rollout status deploy/"$svc" --timeout=180s >/dev/null
  rm -f "$STATE/$svc.json"
  echo "restored $svc"
  ;;
trigger)
  svc="$1"; port="$2"; query="$3"
  for pod in $(k get pods -l app="$svc" -o name); do
    k exec "$pod" -- wget -q -O /dev/null --post-data '' "http://127.0.0.1:${port}/admin/config?${query}"
  done
  echo "set $svc $query"
  ;;
*)
  echo "usage: regression.sh deploy|restore|trigger ..." >&2; exit 2;;
esac
