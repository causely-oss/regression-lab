#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# inject_ranking_degraded.sh
#
# Scenario: ranking-service degrades on its own (application-level fault).
#
# What happens:
#   - ranking-service waits ~500ms at the start of every request, then fails ~5% of them (HTTP 500)
#   - search-service calls ranking-service on every /search, so it inherits the latency and
#     passes the 500s on to frontend
#   - ranking-service's own dependencies (profile, recommendation, analytics, Redis) stay healthy
#
# Root cause: ranking-service
# Victims: search-service, frontend
#
# Usage:
#   bash inject/inject_ranking_degraded.sh

set -euo pipefail

NAMESPACE="${NAMESPACE:-scenario-01}"

echo "=== Degrading ranking-service ==="
echo "  Namespace : $NAMESPACE"
kubectl exec -n "$NAMESPACE" deploy/ranking-service -- \
  wget -q -O- --post-data '' "http://localhost:8089/admin/config?latency_ms=500&error_rate=0.05" 2>&1
echo ""
echo "Expected effects (allow ~60s for metrics to propagate):"
echo "  ranking-service p95 latency : ~10ms -> ~500ms, ~5% errors"
echo "  search-service / frontend   : slower and erroring because they wait on ranking-service"
echo ""
echo "To restore: bash inject/restore_ranking_degraded.sh"
