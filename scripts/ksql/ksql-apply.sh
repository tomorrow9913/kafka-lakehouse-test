#!/usr/bin/env bash
set -euo pipefail

KSQL_URL="${KSQL_URL:-http://localhost:8088}"
SQL_FILE="${1:-/Users/mqueue/Desktop/project/sentinel-lake/ksql/raw-to-canonical.sql}"

command -v curl >/dev/null 2>&1 || { echo "curl is required"; exit 1; }
command -v jq >/dev/null 2>&1 || { echo "jq is required"; exit 1; }

if [[ ! -f "${SQL_FILE}" ]]; then
  echo "sql file not found: ${SQL_FILE}"
  exit 1
fi

echo "[wait] ksqlDB: ${KSQL_URL}"
for i in {1..60}; do
  if curl -fsS "${KSQL_URL}/info" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
curl -fsS "${KSQL_URL}/info" >/dev/null

SQL_TEXT="$(cat "${SQL_FILE}")"
PAYLOAD="$(jq -n --arg ksql "${SQL_TEXT}" '{ksql:$ksql, streamsProperties:{}}')"

echo "[apply] ${SQL_FILE}"
TMP_RESP="$(mktemp)"
HTTP_CODE="$(
  curl -sS -o "${TMP_RESP}" -w "%{http_code}" -X POST \
    -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
    --data "${PAYLOAD}" \
    "${KSQL_URL}/ksql"
)"

if [[ "${HTTP_CODE}" -lt 200 || "${HTTP_CODE}" -ge 300 ]]; then
  echo "[error] ksql apply failed (http=${HTTP_CODE})"
  cat "${TMP_RESP}" | jq . || cat "${TMP_RESP}"
  rm -f "${TMP_RESP}"
  exit 1
fi

cat "${TMP_RESP}" | jq .
rm -f "${TMP_RESP}"

echo "[done] ksql applied"
