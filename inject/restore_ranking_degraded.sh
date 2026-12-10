#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# restore_ranking_degraded.sh
#
# Restores ranking-service after inject_ranking_degraded.sh. Also clears search-service's
# fault switch, in case an older run of inject_cpu_throttle.sh left it set.

set -euo pipefail

NAMESPACE="${NAMESPACE:-scenario-01}"

for spec in "ranking-service 8089" "search-service 8088"; do
  set -- $spec
  echo "  -> $1: latency_ms=0&error_rate=0.0"
  kubectl exec -n "$NAMESPACE" deploy/"$1" -- \
    wget -q -O- --post-data '' "http://localhost:$2/admin/config?latency_ms=0&error_rate=0.0" 2>&1
done
echo ""
echo "=== Restore complete ==="
