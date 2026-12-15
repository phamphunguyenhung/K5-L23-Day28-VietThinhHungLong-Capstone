#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="day28-postgres-connector"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONNECTOR_FILE="${CONNECTOR_FILE:-${SCRIPT_DIR}/connector.json}"
MAX_WAIT_SECONDS="${MAX_WAIT_SECONDS:-120}"

if [[ -z "${CDC_PASSWORD:-}" ]]; then
  echo "ERROR: CDC_PASSWORD environment variable must be set." >&2
  exit 1
fi

if [[ ! -f "${CONNECTOR_FILE}" ]]; then
  echo "ERROR: Connector config file not found: ${CONNECTOR_FILE}" >&2
  exit 1
fi

echo "Waiting for Kafka Connect at ${CONNECT_URL}/connectors ..."
elapsed=0
until curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; do
  if (( elapsed >= MAX_WAIT_SECONDS )); then
    echo "ERROR: Timed out waiting for Kafka Connect at ${CONNECT_URL}." >&2
    exit 1
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done
echo "Kafka Connect is ready."

# Build config-only JSON payload in memory with CDC_PASSWORD injected safely
build_config_payload() {
  if command -v python3 >/dev/null 2>&1; then
    python3 - "${CONNECTOR_FILE}" <<'PYEOF'
import json
import os
import sys

with open(sys.argv[1], "r", encoding="utf-8") as f:
    data = json.load(f)

config = data["config"]
config["database.password"] = os.environ["CDC_PASSWORD"]
if os.environ.get("PG_HOST"):
    config["database.hostname"] = os.environ["PG_HOST"]
if os.environ.get("PG_PORT"):
    config["database.port"] = os.environ["PG_PORT"]
if os.environ.get("PG_DB"):
    config["database.dbname"] = os.environ["PG_DB"]

print(json.dumps(config))
PYEOF
  else
    # Fallback using awk/sed if python3 is unavailable in the container
    local raw
    raw="$(cat "${CONNECTOR_FILE}")"
    raw="${raw//\$\{CDC_PASSWORD\}/${CDC_PASSWORD}}"
    # Extract the inner config object between "config": { and the matching }
    printf '%s\n' "${raw}" | awk '
      /"config"[[:space:]]*:/ { in_cfg=1; sub(/.*"config"[[:space:]]*:[[:space:]]*/, ""); }
      in_cfg { print }
    ' | sed '$ s/}[[:space:]]*$//'
  fi
}

CONFIG_PAYLOAD="$(build_config_payload)"

echo "Registering/updating connector '${CONNECTOR_NAME}' idempotently..."
http_code="$(curl -s -o /tmp/register_resp.json -w '%{http_code}' \
  -X PUT \
  -H 'Content-Type: application/json' \
  -d "${CONFIG_PAYLOAD}" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config")"

if [[ "${http_code}" != "200" && "${http_code}" != "201" ]]; then
  echo "ERROR: Failed to register connector (HTTP ${http_code}):" >&2
  cat /tmp/register_resp.json >&2
  rm -f /tmp/register_resp.json
  exit 1
fi
rm -f /tmp/register_resp.json

echo "Waiting for connector '${CONNECTOR_NAME}' and its tasks to reach RUNNING..."
elapsed=0
while true; do
  status_json="$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true)"
  if [[ -n "${status_json}" ]]; then
    if echo "${status_json}" | grep -q '"state":"FAILED"'; then
      echo "ERROR: Connector or task entered FAILED state:" >&2
      echo "${status_json}" >&2
      exit 1
    fi
    # Check both connector.state == RUNNING and tasks[0].state == RUNNING
    connector_running=false
    task_running=false
    if echo "${status_json}" | grep -q '"connector":{"state":"RUNNING"'; then
      connector_running=true
    fi
    if echo "${status_json}" | grep -q '"tasks":\[{"id":0,"state":"RUNNING"'; then
      task_running=true
    fi
    if [[ "${connector_running}" == "true" && "${task_running}" == "true" ]]; then
      echo "Connector '${CONNECTOR_NAME}' and task 0 are RUNNING."
      exit 0
    fi
  fi

  if (( elapsed >= MAX_WAIT_SECONDS )); then
    echo "ERROR: Timed out waiting for connector '${CONNECTOR_NAME}' to become RUNNING. Last status:" >&2
    echo "${status_json}" >&2
    exit 1
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done
