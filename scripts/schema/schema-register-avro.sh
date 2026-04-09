#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
SCHEMA_DIR="${ROOT_DIR}/schemas/canonical/avro"

SR_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
COMPATIBILITY="${SCHEMA_COMPATIBILITY:-BACKWARD}"

command -v curl >/dev/null 2>&1 || { echo "curl is required"; exit 1; }
command -v jq >/dev/null 2>&1 || { echo "jq is required"; exit 1; }

if [[ "${KSQL_OWNS_CANONICAL_SCHEMA:-true}" == "true" ]]; then
  echo "KSQL_OWNS_CANONICAL_SCHEMA=true: skip manual canonical schema registration."
  echo "Use scripts/ksql/ksql-apply.sh to let ksqlDB register canonical schemas."
  exit 0
fi

echo "[wait] schema registry: ${SR_URL}"
for i in {1..60}; do
  if curl -fsS "${SR_URL}/subjects" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
curl -fsS "${SR_URL}/subjects" >/dev/null

register_avro_schema() {
  local subject="$1"
  local file_path="$2"

  if [[ ! -f "$file_path" ]]; then
    echo "schema file not found: $file_path"
    exit 1
  fi

  echo "[register] ${subject} <- ${file_path}"
  local payload
  payload="$(jq -n --arg schema "$(cat "$file_path")" '{schemaType:"AVRO",schema:$schema}')"

  curl -fsS -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data "$payload" \
    "${SR_URL}/subjects/${subject}/versions" >/dev/null

  echo "[compat] ${subject} = ${COMPATIBILITY}"
  curl -fsS -X PUT \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data "{\"compatibility\":\"${COMPATIBILITY}\"}" \
    "${SR_URL}/config/${subject}" >/dev/null
}

register_avro_schema "security_proc-value" "${SCHEMA_DIR}/security_proc.avsc"
register_avro_schema "security_net-value" "${SCHEMA_DIR}/security_net.avsc"
register_avro_schema "security_file-value" "${SCHEMA_DIR}/security_file.avsc"

echo
echo "[subjects]"
curl -fsS "${SR_URL}/subjects" | jq .
echo
echo "avro schema registration completed"
