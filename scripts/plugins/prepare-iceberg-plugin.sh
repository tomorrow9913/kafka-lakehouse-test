#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PLUGIN_DIR="${ROOT_DIR}/plugins"

mkdir -p "${PLUGIN_DIR}"

cat <<'EOF'
Place the Apache Iceberg Kafka Connect runtime zip into:
  ./plugins/

Expected filename pattern:
  *iceberg*kafka*connect*runtime*.zip

Example:
  cp /path/to/iceberg-kafka-connect-runtime-<version>.zip ./plugins/

Then restart connect:
  docker compose up -d --force-recreate kafka-connect

Verify plugin is loaded:
  curl -s http://localhost:8083/connector-plugins | jq .
EOF
