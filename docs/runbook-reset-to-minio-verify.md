# Runbook: Reset -> Full Bring-up -> MinIO Verification

이 문서는 로컬 Sentinel Lake 인프라를 `reset`부터 재구축하고, 최종적으로 MinIO에서 결과 생성 여부를 확인하는 절차를 정의한다.

## 빠른 실행 (자동 검증 스크립트)

```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
bash ./scripts/verify/e2e-verify.sh --with-reset
```

옵션:
- `--with-reset`: volume 삭제 포함 완전 초기화
- `--skip-iceberg`: ksql/canonical까지만 확인 (Iceberg 커넥터 체크 생략)

## 0. 전제

- 작업 경로: `/Users/mqueue/Desktop/project/sentinel-lake`
- Docker Desktop 실행 중
- 포트 사용 가능:
  - `8080` Kafka UI
  - `8081` Schema Registry
  - `8083` Kafka Connect
  - `8088` ksqlDB
  - `9000/9001` MinIO

## 1. 완전 초기화 + 기본 스택 기동

```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
printf 'y\n' | bash ./scripts/ops/reset.sh
```

확인:
```bash
docker compose ps
```

모든 핵심 서비스(`kafka-*`, `schema-registry`, `kafka-connect`, `ksqldb-server`, `minio`, `kafka-ui`)가 `Up`이어야 한다.

## 2. ksql 파이프라인 적용 (Raw JSON -> Canonical Avro + DLQ)

```bash
bash ./scripts/ksql/ksql-cleanup-legacy.sh   # 1회 정리용 (이미 운영 중이던 구형 쿼리 제거)
bash ./scripts/ksql/ksql-apply.sh
```

정상 기준:
- HTTP 400 없이 `SUCCESS`
- persistent query 생성:
  - `CSAS_SECURITY_PROC_*`
  - `CSAS_SECURITY_NET_*`
  - `CSAS_SECURITY_FILE_*`
  - `INSERTQUERY_*` 3개(`security_validation_dlq`용)

확인:
```bash
curl -sS -X POST \
  -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
  --data '{"ksql":"SHOW QUERIES;","streamsProperties":{}}' \
  http://localhost:8088/ksql | jq .
```

## 3. (선택) Iceberg 커넥터 플러그인 준비

Iceberg Sink를 실제 사용하려면 plugin zip이 Connect에 로드되어야 한다.

### 3-1. 플러그인 zip 준비

아래 둘 중 하나:

1. 직접 zip 복사:
```bash
bash ./scripts/plugins/prepare-iceberg-plugin.sh
# 이후 iceberg-kafka-connect-runtime-*.zip 을 ./plugins 에 배치
```

2. 로컬 빌드:
```bash
bash ./scripts/plugins/build-iceberg-connect-plugin.sh
```

### 3-2. Connect 재기동 + 플러그인 확인

```bash
docker compose up -d --force-recreate kafka-connect
curl -sS http://localhost:8083/connector-plugins | jq .
```

`org.apache.iceberg.connect.IcebergSinkConnector`가 보여야 다음 단계 가능.

## 4. Iceberg Sink 커넥터 적용

```bash
bash ./scripts/connect/connect-apply-iceberg.sh
```

필수 전제(이미 저장소 기본값으로 반영됨):
- Connect 컨테이너에 `/opt/iceberg-conf/core-site.xml` 마운트
- `HADOOP_CONF_DIR=/opt/iceberg-conf`
- 커넥터에 `iceberg.hadoop-conf-dir=/opt/iceberg-conf`
- 커넥터에 `iceberg.tables.auto-create-enabled=true`

확인:
```bash
curl -sS http://localhost:8083/connectors | jq .
```

아래 3개 커넥터가 보여야 한다.
- `iceberg-security-proc`
- `iceberg-security-net`
- `iceberg-security-file`

상태 확인:
```bash
bash ./scripts/connect/connect-status.sh iceberg-security-proc
bash ./scripts/connect/connect-status.sh iceberg-security-net
bash ./scripts/connect/connect-status.sh iceberg-security-file
```

## 5. 테스트 데이터 투입 (Raw JSON)

간단 검증을 위해 raw topic에 JSON 1건씩 넣는다.

예: `test-process-events`
```bash
docker compose exec -T kafka-1 bash -lc "cat <<'EOF' | kafka-console-producer --bootstrap-server kafka-1:9092 --topic test-process-events
{\"ts\":1772431990178184131,\"time\":\"2026-03-02 06:13:10.178184131\",\"metadata\":{\"node\":\"k8s-worker1\",\"namespace\":\"default\",\"owner_kind\":\"Pod\",\"owner_name\":\"test-pod\",\"pod\":\"test-pod\",\"pod_uid\":\"ac798073-0258-4200-8711-bd2cbe576ca8\",\"container\":\"test-pod\",\"container_id\":\"containerd://083ddd09947b884538788cf94da222fa3f6f0fb67ff7a2675e8d0b5063f5dfd4\"},\"payload\":{\"event\":{\"event_name\":\"sched_process_fork\",\"login_uid\":-1,\"ppid\":2965,\"pid\":28439,\"tid\":28439,\"uid\":0,\"gid\":0,\"start_time\":57320594818541,\"parent_start_time\":609120780221,\"comm\":\"bash\",\"ret\":0},\"proc\":{\"child_pid\":28978,\"child_start_time\":58210937991932}}}
EOF"
```

필요 시 `test-network-events`, `test-file-events`도 동일 방식으로 투입.

## 6. MinIO 로그인 및 생성 확인

### 6-1. MinIO 로그인

- URL: `http://localhost:9001`
- ID: `admin`
- PW: `password123`

### 6-2. 버킷 확인

- 버킷: `security-lake`

### 6-3. 생성 확인 포인트

Iceberg Sink가 정상 동작하면 대체로 아래 경로 계열이 생성된다.

- `iceberg/warehouse/customer_id=<CID>/bronze/security_proc/`
- `iceberg/warehouse/customer_id=<CID>/bronze/security_net/`
- `iceberg/warehouse/customer_id=<CID>/bronze/security_file/`

각 테이블 폴더 아래에서 다음을 확인:
- `metadata/` (Iceberg metadata json, manifest)
- `data/` (Parquet data files)

참고:
- 초기에는 `metadata/`만 먼저 보일 수 있다(커밋 주기/데이터량 영향).
- 수십 초 후 `data/*.parquet` 생성 여부를 다시 확인한다.

## 7. 실패 시 빠른 체크

1. ksql 400 에러:
- `bash ./scripts/ksql/ksql-apply.sh` 출력 본문 확인
- `security_*-value` subject 충돌 시 기존 subject 정리 후 재적용

2. Iceberg 커넥터 클래스 미발견:
- `connector-plugins`에 `org.apache.iceberg.connect.IcebergSinkConnector` 존재 여부 확인
- 없으면 plugin zip 미로드 상태

3. MinIO에 파일 미생성:
- ksql query RUNNING 여부 확인
- 커넥터 task 상태 확인
- `security_validation_dlq`(변환 실패) / `_connect-dlq`(저장 실패) 토픽 확인
- Connect 로그에 `security-lake.s3.amazonaws.com`가 보이면 endpoint 주입 실패 상태일 수 있음
  - 정상 경로는 MinIO endpoint(`http://minio:9000`) 기반이어야 함

4. Kafka UI에서 `fallback serde was used` 경고:
- Raw 토픽(`test-*`)에서는 허용 가능(스키마 계약 wire format이 아님)
- Canonical 토픽(`security_*`)에서 반복되면 SR/Serde 설정 점검

## 8. 운영 메모

- 현재 설계는 DLQ 분리 사용:
  - `security_validation_dlq` (ksql validation/canonicalization 실패)
  - `_connect-dlq` (Kafka Connect 저장 실패)
- Canonical 스키마는 ksql이 등록/관리
- manual schema register script는 기본적으로 canonical 등록을 skip하도록 설정됨
