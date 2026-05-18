#!/usr/bin/env bash
set -euo pipefail

APP_URL="${APP_URL:-http://app:8080}"
ENDPOINT="${ENDPOINT:-/jobs/import-products}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-120}"
SLEEP_BETWEEN_CALLS="${SLEEP_BETWEEN_CALLS:-3}"
CALLS="${CALLS:-2}"

echo "[client] waiting for app at ${APP_URL}/actuator/health (timeout=${WAIT_TIMEOUT}s)"
DEADLINE=$(( $(date +%s) + WAIT_TIMEOUT ))
until curl -fsS "${APP_URL}/actuator/health" > /dev/null 2>&1; do
  if [ "$(date +%s)" -gt "$DEADLINE" ]; then
    echo "[client] app did not become ready within ${WAIT_TIMEOUT}s, aborting"
    exit 1
  fi
  echo "[client] app not ready yet, retrying in 3s..."
  sleep 3
done

echo "[client] app is up. Will trigger POST ${APP_URL}${ENDPOINT} (${CALLS} times)"

for i in $(seq 1 "${CALLS}"); do
  echo "[client] === call #${i} ==="
  HTTP_CODE=$(curl -sS -o /tmp/resp.json -w '%{http_code}' \
    -X POST -H 'Content-Type: application/json' \
    "${APP_URL}${ENDPOINT}")
  echo "[client] http_code=${HTTP_CODE}"
  echo "[client] response: $(cat /tmp/resp.json)"
  if [ "${i}" -lt "${CALLS}" ]; then
    sleep "${SLEEP_BETWEEN_CALLS}"
  fi
done

echo "[client] done"
