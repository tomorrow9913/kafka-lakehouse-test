#!/usr/bin/env bash
set -euo pipefail

SQL_FILE="${1:-/Users/mqueue/Desktop/project/sentinel-lake/clickhouse/sql/security_kafka_serving.sql}"

command -v docker >/dev/null 2>&1 || { echo "docker is required"; exit 1; }

if [[ ! -f "${SQL_FILE}" ]]; then
  echo "sql file not found: ${SQL_FILE}"
  exit 1
fi

echo "[wait] ClickHouse container"
for _ in {1..60}; do
  if docker exec clickhouse clickhouse-client --query "SELECT 1" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
docker exec clickhouse clickhouse-client --query "SELECT 1" >/dev/null

echo "[apply] ${SQL_FILE}"
docker exec -i clickhouse clickhouse-client --multiquery < "${SQL_FILE}"
echo "[done] ClickHouse schema applied"
