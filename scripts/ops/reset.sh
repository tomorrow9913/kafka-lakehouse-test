#!/usr/bin/env bash
set -euo pipefail

YES="false"
NO_START="false"

usage() {
  cat <<'EOF'
Usage: bash scripts/ops/reset.sh [--yes] [--no-start]

Options:
  --yes       Skip confirmation prompt
  --no-start  Reset volumes and regenerate cluster id, but do not start services

Notes:
  - This script only resets infra state.
  - It does not publish any test/sample events.
EOF
}

for arg in "$@"; do
  case "$arg" in
    --yes) YES="true" ;;
    --no-start) NO_START="true" ;;
    -h|--help) usage; exit 0 ;;
    *)
      echo "unknown option: $arg"
      usage
      exit 1
      ;;
  esac
done

echo "⚠ This will DELETE all Kafka & MinIO data volumes."
if [[ "$YES" != "true" ]]; then
  read -r -p "Continue? (y/n): " confirm
  [[ "$confirm" == "y" ]] || exit 1
fi

docker compose down -v

NEW_CLUSTER_ID=$(docker run --rm confluentinc/cp-kafka:7.7.1 kafka-storage random-uuid)
echo "CLUSTER_ID=$NEW_CLUSTER_ID" > .env
echo "Generated CLUSTER_ID=$NEW_CLUSTER_ID"

if [[ "$NO_START" == "true" ]]; then
  echo "✅ reset complete (services not started)"
  exit 0
fi

docker compose up -d
echo "✅ reset complete (no test events published)"
