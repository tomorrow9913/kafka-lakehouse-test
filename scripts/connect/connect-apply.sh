#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
NAME="${1:?connector name required}"
FILE="${2:?json file required}"

curl -sS -X PUT \
  -H "Content-Type: application/json" \
    --data @"$FILE" \
      "$CONNECT_URL/connectors/$NAME/config" | jq .
