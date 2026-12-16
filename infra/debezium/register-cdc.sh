#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="vin-pg-cdc"

echo "[register-cdc] Waiting for Debezium Connect at ${CONNECT_URL}..."
for i in $(seq 1 30); do
  if curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

PAYLOAD=$(cat <<EOF
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "tasks.max": "1",
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "cdc",
  "database.password": "${CDC_PASSWORD}",
  "database.dbname": "capstone",
  "topic.prefix": "vin",
  "plugin.name": "pgoutput",
  "slot.name": "day28_slot",
  "publication.name": "day28_publication",
  "publication.autocreate.mode": "disabled",
  "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
  "tombstones.on.delete": "true",
  "snapshot.mode": "initial",
  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false"
}
EOF
)

echo "[register-cdc] Registering connector ${CONNECTOR_NAME} (idempotent PUT)..."
HTTP_CODE=$(curl -sS -o /tmp/cdc-resp.json -w "%{http_code}" \
  -X PUT \
  -H "Content-Type: application/json" \
  --data "${PAYLOAD}" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config")

if [[ "${HTTP_CODE}" != "200" && "${HTTP_CODE}" != "201" ]]; then
  echo "[register-cdc] ERROR registering connector: HTTP ${HTTP_CODE}" >&2
  cat /tmp/cdc-resp.json >&2
  exit 1
fi

echo "[register-cdc] Waiting for connector and task 0 to enter RUNNING state..."
for i in $(seq 1 30); do
  STATUS=$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true)
  if echo "${STATUS}" | grep -q '"connector":{"state":"RUNNING"' && \
     echo "${STATUS}" | grep -q '"tasks":\[{"id":0,"state":"RUNNING"'; then
    echo "[register-cdc] Connector ${CONNECTOR_NAME} is RUNNING."
    exit 0
  fi
  sleep 2
done

echo "[register-cdc] ERROR: Connector did not reach RUNNING state in time:" >&2
curl -sS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" >&2 || true
exit 1
