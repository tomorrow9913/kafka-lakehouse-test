#!/usr/bin/env bash
set -euo pipefail

q() {
  local sql="$1"
  docker exec clickhouse clickhouse-client --query "${sql}"
}

echo "[wait] ClickHouse container"
for _ in {1..60}; do
  if docker exec clickhouse clickhouse-client --query "SELECT 1" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
docker exec clickhouse clickhouse-client --query "SELECT 1" >/dev/null

echo "[check] security DB/tables"
q "SHOW DATABASES LIKE 'security';"
q "SHOW TABLES FROM security;"

echo "[check] watermark views"
q "SELECT * FROM security.net_watermark FORMAT Vertical;"
q "SELECT * FROM security.proc_watermark FORMAT Vertical;"
q "SELECT * FROM security.file_watermark FORMAT Vertical;"

echo "[check] recent counts"
q "SELECT count() AS net_count FROM security.security_net_events WHERE event_time > now() - INTERVAL 10 MINUTE;"
q "SELECT count() AS proc_count FROM security.security_proc_events WHERE event_time > now() - INTERVAL 10 MINUTE;"
q "SELECT count() AS file_count FROM security.security_file_events WHERE event_time > now() - INTERVAL 10 MINUTE;"

echo "[done] ClickHouse verify completed"
