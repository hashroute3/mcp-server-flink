#!/usr/bin/env bash
# Runs the official MCP conformance suite against this server.
#
#   scripts/conformance.sh
#
# The server is started over streamable HTTP on a local port. Only the
# scenarios that apply to a real server are run: the others need the suite's
# fixture tools, prompts and resources (test_image, test_prompt_with_arguments
# and so on), which this server does not have. tools-call-simple-text and
# tools-call-error are left out because they pass on an "unknown tool" reply
# (modelcontextprotocol/conformance#515 and #604), so a pass there means
# nothing.
#
# No Flink cluster is needed: none of these scenarios calls a tool.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
port="${CONFORMANCE_PORT:-28002}"
version="${CONFORMANCE_VERSION:-0.2.0-alpha.12}"
spec="${CONFORMANCE_SPEC:-2025-11-25}"
url="http://127.0.0.1:${port}/mcp"
scenarios=(
  server-initialize
  server-session-lifecycle
  ping
  tools-list
  resources-list
  prompts-list
  server-sse-multiple-streams
  dns-rebinding-protection
)

cd "$root"
uv run mcp-server-flink --transport streamable-http --port "$port" \
  --rest-url http://127.0.0.1:1 >"${TMPDIR:-/tmp}/mcp-server-flink-conformance.log" 2>&1 &
server=$!
trap 'kill "$server" 2>/dev/null || true' EXIT

for _ in $(seq 1 60); do
  if curl -s -o /dev/null "$url"; then break; fi
  sleep 0.5
done

status=0
for scenario in "${scenarios[@]}"; do
  npx -y "@modelcontextprotocol/conformance@${version}" server \
    --url "$url" --spec-version "$spec" --scenario "$scenario" || status=1
done
exit $status
