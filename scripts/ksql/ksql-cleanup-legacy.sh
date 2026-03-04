#!/usr/bin/env bash
set -euo pipefail

KSQL_URL="${KSQL_URL:-http://localhost:8088}"

command -v curl >/dev/null 2>&1 || { echo "curl is required"; exit 1; }
command -v jq >/dev/null 2>&1 || { echo "jq is required"; exit 1; }

for i in {1..60}; do
  if curl -fsS "${KSQL_URL}/info" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

RESP="$(curl -fsS -X POST \
  -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
  --data '{"ksql":"SHOW QUERIES;","streamsProperties":{}}' \
  "${KSQL_URL}/ksql")"

echo "[cleanup] terminate legacy validation_failures queries"
echo "${RESP}" | jq -r '
  .[]?.queries[]?
  | select((.sinkKafkaTopics // []) | index("_connect-dlq"))
  | select((.queryString // "") | test("INSERT INTO validation_failures"; "i"))
  | .id
' | while read -r qid; do
  if [[ -n "${qid}" ]]; then
    echo " - terminate ${qid}"
    curl -fsS -X POST \
      -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
      --data "{\"ksql\":\"TERMINATE ${qid};\",\"streamsProperties\":{}}" \
      "${KSQL_URL}/ksql" >/dev/null
  fi
done

echo "[cleanup] drop legacy stream VALIDATION_FAILURES (if exists)"
curl -fsS -X POST \
  -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
  --data '{"ksql":"DROP STREAM IF EXISTS VALIDATION_FAILURES;","streamsProperties":{}}' \
  "${KSQL_URL}/ksql" >/dev/null

echo "[done] legacy ksql cleanup completed"
