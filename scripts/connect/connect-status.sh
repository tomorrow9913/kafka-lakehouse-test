#!/usr/bin/env bash
set -euo pipefail
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
NAME="${1:?connector name required}"
curl -sS "$CONNECT_URL/connectors/$NAME/status" | jq .
