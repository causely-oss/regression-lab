#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# build-load.sh — build every service image from this checkout and load it
# into a kind cluster. Tags are build-<short-sha> (no scenario-named strings).
#
# Usage: KIND_CLUSTER=<name> bash k8s/kind/build-load.sh
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLUSTER="${KIND_CLUSTER:?set KIND_CLUSTER}"
REPO="${IMAGE_REPO:-regression-lab}"
TAG="${TAG:-build-$(git -C "$ROOT" rev-parse --short=12 HEAD)}"
JOBS="${JOBS:-6}"

svcs=$(python3 - "$ROOT" <<'PY'
import sys, yaml, pathlib
root = pathlib.Path(sys.argv[1])
names = []
for d in yaml.safe_load_all(open(root / "k8s/03-app.yaml")):
    if d and d.get("kind") == "Deployment":
        img = d["spec"]["template"]["spec"]["containers"][0]["image"]
        if "causely-oss/" in img:
            names.append(d["metadata"]["name"])
print(" ".join(names))
PY
)
build() {
  local svc="$1" ctx="$ROOT/environment/services/$1"
  [ "$svc" = load-generator ] && ctx="$ROOT/load"
  docker build -q -t "$REPO/$svc:$TAG" "$ctx" >/dev/null && echo "built $svc"
}
export -f build; export ROOT REPO TAG
printf '%s\n' $svcs load-generator | xargs -P "$JOBS" -I{} bash -c 'build {}'
for svc in $svcs load-generator; do
  kind load docker-image "$REPO/$svc:$TAG" --name "$CLUSTER" >/dev/null && echo "loaded $svc"
done
echo "TAG=$TAG"
