#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WITH_RESET="false"
SKIP_ICEBERG="false"
SIMULATE_EXTERNAL="false"
CUSTOMER_ID="${CUSTOMER_ID:-CUST01}"
SOURCE_BOOTSTRAP="${SOURCE_BOOTSTRAP:-localhost:19092 localhost:29092 localhost:39092}"
TARGET_BOOTSTRAP="${TARGET_BOOTSTRAP:-localhost:19092 localhost:29092 localhost:39092}"
TOPIC_MAP_ARGS=(test-process-events=process test-network-events=network test-file-events=file)

usage() {
  cat <<'EOF'
Usage: bash scripts/verify/canonical-direct-verify.sh [--with-reset] [--skip-iceberg] [--simulate-external]

Options:
  --with-reset           Run full reset.sh first (destructive: removes volumes)
  --skip-iceberg         Skip Iceberg connector + MinIO path checks
  --simulate-external    Create local sample source topics and publish built-in sample events

Environment:
  SOURCE_BOOTSTRAP       Source bootstrap servers for external raw JSON bridge
  TARGET_BOOTSTRAP       Target bootstrap servers for local canonical publish
  CUSTOMER_ID            Customer prefix for Iceberg verification
EOF
}

for arg in "$@"; do
  case "$arg" in
    --with-reset) WITH_RESET="true" ;;
    --skip-iceberg) SKIP_ICEBERG="true" ;;
    --simulate-external) SIMULATE_EXTERNAL="true" ;;
    -h|--help) usage; exit 0 ;;
    *)
      echo "unknown option: $arg"
      usage
      exit 1
      ;;
  esac
done

log() {
  echo
  echo "== $1 =="
}

wait_http() {
  local url="$1" name="$2"
  for _ in {1..90}; do
    if curl -fsS "$url" >/dev/null 2>&1; then
      echo "[ok] $name is reachable: $url"
      return 0
    fi
    sleep 2
  done
  echo "[fail] timeout waiting for $name: $url"
  exit 1
}

wait_connector_running() {
  local name="$1"
  for _ in {1..45}; do
    local state
    state="$(curl -fsS "http://localhost:8083/connectors/${name}/status" | jq -r '.connector.state // "UNKNOWN"')" || true
    if [[ "$state" == "RUNNING" ]]; then
      echo "[ok] connector ${name} is RUNNING"
      return 0
    fi
    sleep 2
  done
  echo "[fail] connector ${name} is not RUNNING"
  curl -sS "http://localhost:8083/connectors/${name}/status" | jq .
  exit 1
}

assert_topic_has_message() {
  local topic="$1"
  docker compose exec -T kafka-1 bash -lc \
    "timeout 20 kafka-console-consumer --bootstrap-server kafka-1:9092 --topic ${topic} --from-beginning --max-messages 1 >/tmp/${topic}.out"
  echo "[ok] topic has at least 1 message: ${topic}"
}

check_iceberg_path() {
  local table="$1"
  docker compose exec -T minio sh -lc \
    "ls -R /data/security-lake/customer_id=${CUSTOMER_ID}/bronze/${table}" >/tmp/"${table}".path
  if ! grep -Eq '\.parquet|\.orc|\.avro|metadata\.json|snap-[0-9]+-[0-9a-f-]+\.avro' /tmp/"${table}".path; then
    echo "[fail] no iceberg files found for ${table}"
    exit 1
  fi
  echo "[ok] iceberg files found for ${table}"
}

create_simulated_external_topics() {
  docker compose exec -T kafka-1 bash -lc "
    kafka-topics --bootstrap-server kafka-1:9092 --create --if-not-exists --topic ext-test-process-events --replication-factor 3 --partitions 3 --config min.insync.replicas=2 &&
    kafka-topics --bootstrap-server kafka-1:9092 --create --if-not-exists --topic ext-test-network-events --replication-factor 3 --partitions 3 --config min.insync.replicas=2 &&
    kafka-topics --bootstrap-server kafka-1:9092 --create --if-not-exists --topic ext-test-file-events --replication-factor 3 --partitions 3 --config min.insync.replicas=2
  "
}

emit_external_raw_samples() {
  docker compose exec -T kafka-1 bash -lc "cat <<'EOF' | kafka-console-producer --bootstrap-server kafka-1:9092 --topic ext-test-process-events
{\"ts\":1772431990178184131,\"time\":\"2026-03-02 06:13:10.178184131\",\"metadata\":{\"node\":\"k8s-worker1\",\"namespace\":\"default\",\"owner_kind\":\"Pod\",\"owner_name\":\"test-pod\",\"pod\":\"test-pod\",\"pod_uid\":\"ac798073-0258-4200-8711-bd2cbe576ca8\",\"container\":\"test-pod\",\"container_id\":\"containerd://083ddd09947b884538788cf94da222fa3f6f0fb67ff7a2675e8d0b5063f5dfd4\"},\"payload\":{\"event\":{\"event_name\":\"sched_process_fork\",\"login_uid\":-1,\"ppid\":2965,\"pid\":28439,\"tid\":28439,\"uid\":0,\"gid\":0,\"start_time\":57320594818541,\"parent_start_time\":609120780221,\"comm\":\"bash\",\"ret\":0},\"proc\":{\"child_pid\":28978,\"child_start_time\":58210937991932}}}
EOF"

  docker compose exec -T kafka-1 bash -lc "cat <<'EOF' | kafka-console-producer --bootstrap-server kafka-1:9092 --topic ext-test-network-events
{\"ts\":1772374059485669094,\"time\":\"2026-03-01 14:07:39.485669094\",\"metadata\":{\"node\":\"k8s-master\",\"namespace\":\"kube-system\",\"owner_kind\":\"Node\",\"owner_name\":\"k8s-master\",\"pod\":\"kube-apiserver-k8s-master\",\"pod_uid\":\"d8b8b244-3f2d-4ccc-82f2-57b6106f4d63\",\"container\":\"kube-apiserver\",\"container_id\":\"containerd://b4b35c74d5ad0771d5e033ccb77463eefad7a85392fe81d522c13684fdc8d964\"},\"payload\":{\"event\":{\"event_name\":\"tcp_recvmsg\",\"login_uid\":-1,\"ppid\":1606,\"pid\":1799,\"tid\":1849,\"uid\":0,\"gid\":0,\"start_time\":7807750144,\"parent_start_time\":7429534465,\"comm\":\"kube-apiserver\",\"ret\":81},\"net\":{\"sock_id\":1844661387699081216,\"sock_start_time\":1,\"address_family\":2,\"proto\":\"TCP\",\"source\":{\"ip\":\"10.0.0.72\",\"port\":46392,\"endpoint\":\"10.0.0.72:46392\"},\"destination\":{\"ip\":\"192.168.74.129\",\"port\":6443,\"endpoint\":\"192.168.74.129:6443\"},\"bytes\":81}}}
EOF"

  docker compose exec -T kafka-1 bash -lc "cat <<'EOF' | kafka-console-producer --bootstrap-server kafka-1:9092 --topic ext-test-file-events
{\"ts\":1772500000000000000,\"time\":\"2026-03-03 10:00:00.000000000\",\"metadata\":{\"node\":\"k8s-worker2\",\"namespace\":\"default\",\"owner_kind\":\"Pod\",\"owner_name\":\"file-pod\",\"pod\":\"file-pod\",\"pod_uid\":\"a1b2c3d4-0258-4200-8711-bd2cbe576ca8\",\"container\":\"file-pod\",\"container_id\":\"containerd://083ddd09947b884538788cf94da222fa3f6f0fb67ff7a2675e8d0b5063f5dfaa\"},\"payload\":{\"event\":{\"event_name\":\"file_open\",\"login_uid\":-1,\"ppid\":2000,\"pid\":2001,\"tid\":2001,\"uid\":0,\"gid\":0,\"start_time\":11111,\"parent_start_time\":22222,\"comm\":\"cat\",\"ret\":0},\"file\":{\"path\":\"/tmp/a.log\",\"name\":\"a.log\",\"extension\":\"log\",\"size\":12,\"inode\":1234,\"mode\":420}}}
EOF"
}

cd "$ROOT_DIR"

log "Step 1: Stack Bring-up"
if [[ "$WITH_RESET" == "true" ]]; then
  bash ./scripts/ops/reset.sh --yes
else
  docker compose up -d
fi

wait_http "http://localhost:8081/subjects" "Schema Registry"
wait_http "http://localhost:8083/connectors" "Kafka Connect"
wait_http "http://localhost:9001" "MinIO Console"

if [[ "$SKIP_ICEBERG" != "true" ]]; then
  log "Step 2: Apply Iceberg connectors"
  bash ./scripts/connect/connect-apply-iceberg.sh
  wait_connector_running "iceberg-security-proc"
  wait_connector_running "iceberg-security-net"
  wait_connector_running "iceberg-security-file"
fi

if [[ "$SIMULATE_EXTERNAL" == "true" ]]; then
  log "Step 3: Create simulated external raw topics"
  create_simulated_external_topics

  log "Step 4: Emit external raw JSON samples"
  emit_external_raw_samples
  TOPIC_MAP_ARGS=(ext-test-process-events=process ext-test-network-events=network ext-test-file-events=file)
else
  log "Step 3: Use external raw JSON source topics as-is"
  echo "[info] no built-in sample publish; bridge expects real external raw JSON on SOURCE_BOOTSTRAP"
fi

log "Step 5: Validate raw JSON and publish local canonical topics"
UV_CACHE_DIR="${ROOT_DIR}/.uv-cache" uv run python ./scripts/python/security_direct_bridge.py \
  --source-bootstrap ${SOURCE_BOOTSTRAP} \
  --target-bootstrap ${TARGET_BOOTSTRAP} \
  --topic-map "${TOPIC_MAP_ARGS[@]}" \
  --group-id external-json-canonical-bridge \
  --reset-offsets \
  --idle-exit-seconds 3 \
  --max-records 3

log "Step 6: Verify canonical topics"
assert_topic_has_message "security_proc"
assert_topic_has_message "security_net"
assert_topic_has_message "security_file"

if [[ "$SKIP_ICEBERG" == "true" ]]; then
  log "Skip Iceberg checks"
  echo "Completed external-json-to-canonical verification with --skip-iceberg"
  exit 0
fi

log "Step 7: Wait for sink + verify MinIO iceberg paths"
sleep 20
check_iceberg_path "security_proc"
check_iceberg_path "security_net"
check_iceberg_path "security_file"

log "External JSON -> canonical verification completed"
echo "MinIO login: http://localhost:9001 (admin / password123)"
