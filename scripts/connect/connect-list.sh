#!/usr/bin/env bash
set -euo pipefail
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
curl -sS "$CONNECT_URL/connectors" | jq .
