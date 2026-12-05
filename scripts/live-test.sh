#!/usr/bin/env bash
# Start a Flink session cluster with a SQL Gateway in Docker, run the live
# tests against it, and tear it down again.
#
#   scripts/live-test.sh                 # Flink 1.20.5 and 2.3.0
#   scripts/live-test.sh 2.3.0           # one version
#   KEEP=1 scripts/live-test.sh 1.20.5   # leave the cluster running afterwards
#
# The cluster listens on 127.0.0.1:18081 (REST) and 127.0.0.1:18083 (gateway);
# set FLINK_REST_PORT and FLINK_GATEWAY_PORT to use other ports.
set -euo pipefail

cd "$(dirname "$0")/.."
versions=("$@")
if [ ${#versions[@]} -eq 0 ]; then
  versions=(1.20.5 2.3.0)
fi

rest_port=${FLINK_REST_PORT:-18081}
gateway_port=${FLINK_GATEWAY_PORT:-18083}
compose=(docker compose -p flinkmcp -f docker/compose.yaml)

down() {
  if [ -z "${KEEP:-}" ]; then
    "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap down EXIT

wait_for() {
  local url=$1
  for _ in $(seq 1 90); do
    if curl -sf "$url" >/dev/null; then
      return 0
    fi
    sleep 2
  done
  echo "timed out waiting for $url" >&2
  "${compose[@]}" logs --tail 50 >&2
  return 1
}

status=0
for version in "${versions[@]}"; do
  echo "==> Flink ${version}"
  "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  FLINK_VERSION=$version "${compose[@]}" up -d --quiet-pull
  wait_for "http://127.0.0.1:${rest_port}/taskmanagers"
  wait_for "http://127.0.0.1:${gateway_port}/v1/info"
  # The REST API answers before the task manager has registered.
  for _ in $(seq 1 60); do
    if curl -sf "http://127.0.0.1:${rest_port}/overview" | grep -q '"taskmanagers":[1-9]'; then
      break
    fi
    sleep 2
  done
  if ! FLINK_REST_URL="http://127.0.0.1:${rest_port}" \
    FLINK_SQL_GATEWAY_URL="http://127.0.0.1:${gateway_port}" \
    uv run pytest tests/test_live.py tests/test_stdio.py -v; then
    status=1
  fi
done
exit $status
