#!/usr/bin/env bash
set -euo pipefail

echo "⚠ This will DELETE all Kafka & MinIO data volumes."
read -p "Continue? (y/n): " confirm
[ "$confirm" != "y" ] && exit 1

docker compose down -v

NEW_CLUSTER_ID=$(docker run --rm confluentinc/cp-kafka:7.7.1 kafka-storage random-uuid)
echo "CLUSTER_ID=$NEW_CLUSTER_ID" > .env
echo "Generated CLUSTER_ID=$NEW_CLUSTER_ID"

docker compose up -d
echo "✅ reset complete"
