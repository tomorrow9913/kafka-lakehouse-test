#!/usr/bin/env bash
set -euo pipefail
BOOTSTRAP="kafka-1:9092"

echo "waiting for KRaft quorum..."
for i in {1..90}; do
  if kafka-metadata-quorum --bootstrap-server="$BOOTSTRAP" describe --status >/dev/null 2>&1; then
    echo "quorum is ready."
    break
  fi
  sleep 2
done

kafka-metadata-quorum --bootstrap-server="$BOOTSTRAP" describe --status >/dev/null 2>&1

create_topic () {
  local topic="$1" rf="$2" parts="$3"; shift 3
  for i in {1..10}; do
    kafka-topics --bootstrap-server="$BOOTSTRAP" --create --if-not-exists \
      --topic "$topic" --replication-factor "$rf" --partitions "$parts" "$@" && return 0
    echo "retry creating topic $topic ($i/10)..."
    sleep 2
  done
  return 1
}

create_topic _connect-configs 3 1 --config cleanup.policy=compact
create_topic _connect-offsets 3 25 --config cleanup.policy=compact
create_topic _connect-status  3 5 --config cleanup.policy=compact
create_topic _connect-dlq 3 6 --config min.insync.replicas=2
create_topic security_validation_dlq 3 6 --config min.insync.replicas=2
create_topic _iceberg-control 3 6 --config min.insync.replicas=2 --config cleanup.policy=compact

# Raw source topics (existing producers)
create_topic test-process-events 3 24 --config min.insync.replicas=2
create_topic test-network-events 3 24 --config min.insync.replicas=2
create_topic test-file-events 3 24 --config min.insync.replicas=2

# Canonical topics (validated + Avro + Schema Registry contract)
create_topic security_proc 3 24 --config min.insync.replicas=2
create_topic security_net 3 24 --config min.insync.replicas=2
create_topic security_file 3 24 --config min.insync.replicas=2

kafka-topics --bootstrap-server="$BOOTSTRAP" --list
