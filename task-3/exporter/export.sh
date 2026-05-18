#!/usr/bin/env bash
set -euo pipefail

: "${POSTGRES_HOST:?env POSTGRES_HOST is required}"
: "${POSTGRES_DB:?env POSTGRES_DB is required}"
: "${POSTGRES_USER:?env POSTGRES_USER is required}"
: "${POSTGRES_PASSWORD:?env POSTGRES_PASSWORD is required}"

POSTGRES_PORT="${POSTGRES_PORT:-5432}"
OUTPUT_DIR="${OUTPUT_DIR:-/data}"
EXPORT_TS="$(date -u +%Y-%m-%d_%H-%M-%S)"
OUTPUT_FILE="${OUTPUT_DIR}/shipments_${EXPORT_TS}.csv"

mkdir -p "${OUTPUT_DIR}"

echo "[$(date -Iseconds)] Starting shipments export"
echo "[$(date -Iseconds)] Source: postgres://${POSTGRES_USER}@${POSTGRES_HOST}:${POSTGRES_PORT}/${POSTGRES_DB}"
echo "[$(date -Iseconds)] Target: ${OUTPUT_FILE}"

export PGPASSWORD="${POSTGRES_PASSWORD}"

psql \
    -h "${POSTGRES_HOST}" \
    -p "${POSTGRES_PORT}" \
    -U "${POSTGRES_USER}" \
    -d "${POSTGRES_DB}" \
    -v ON_ERROR_STOP=1 \
    -c "\\COPY (SELECT id, shipment_code, origin_city, destination_city, status, weight_kg, created_at FROM shipments ORDER BY id) TO '${OUTPUT_FILE}' WITH CSV HEADER"

DATA_LINES=$(( $(wc -l < "${OUTPUT_FILE}") - 1 ))
FILE_SIZE=$(wc -c < "${OUTPUT_FILE}")

echo "[$(date -Iseconds)] Export finished, rows: ${DATA_LINES}, size: ${FILE_SIZE} bytes, file: ${OUTPUT_FILE}"
