# Sentinel Lake

Kafka + ksqlDB + Schema Registry + Kafka Connect(Iceberg Sink) + MinIO 기반의 보안 이벤트 Lakehouse 실험/운영 베이스라인 프로젝트.

## 1. 프로젝트 목적

- 기존 배포된 Producer가 보내는 Raw JSON 이벤트(`test-*-events`)를 유지
- ksqlDB에서 검증/형식 변환 후 Canonical Avro 토픽(`security_*`) 생성
- Iceberg Sink Connector가 Canonical 토픽을 MinIO(S3 호환)에 Iceberg 테이블로 저장
- DLQ를 Validation/Storage 용도로 분리 운영

## 2. 아키텍처 요약

1. Raw ingest topics
   - `test-process-events`
   - `test-network-events`
   - `test-file-events`
2. ksqlDB 변환/검증
   - `ksql/raw-to-canonical.sql`
3. Canonical topics (Avro)
   - `security_proc`
   - `security_net`
   - `security_file`
4. Iceberg Sink -> MinIO
   - `security-lake/iceberg/warehouse/customer_id=<CID>/bronze/...`
5. DLQ
   - `security_validation_dlq` (변환/검증 실패)
   - `_connect-dlq` (Connect 저장 실패)

```mermaid
flowchart LR
  A["Producers (legacy)"] --> B["Raw JSON Topics<br/>test-process-events<br/>test-network-events<br/>test-file-events"]
  B --> C["ksqlDB Validation + Transform<br/>raw-to-canonical.sql"]
  C -->|"valid"| D["Canonical Avro Topics<br/>security_proc<br/>security_net<br/>security_file"]
  C -->|"invalid"| E["security_validation_dlq"]
  D --> F["Kafka Connect Iceberg Sink<br/>storage-only"]
  F -->|"storage failures"| G["_connect-dlq"]
  F --> H["MinIO + Iceberg Bronze Tables<br/>security-lake/iceberg/warehouse/customer_id=<CID>/bronze/*"]
  H --> I["Silver/Gold (downstream analytics)"]
```

## 3. 사전 요구사항

- Docker Desktop
- `docker compose`
- `curl`, `jq`, `bash`

기본 포트:

- Kafka UI: `8080`
- Schema Registry: `8081`
- Kafka Connect: `8083`
- ksqlDB: `8088`
- MinIO API/Console: `9000` / `9001`

## 4. 빠른 시작

프로젝트 루트에서 실행:

```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
bash ./scripts/ops/reset.sh
bash ./scripts/ksql/ksql-apply.sh
bash ./scripts/connect/connect-apply-iceberg.sh
```

## 5. 엔드투엔드 검증

가장 빠른 검증:

```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
bash ./scripts/verify/e2e-verify.sh --with-reset
```

검증 기준:

1. 서비스가 모두 `Up`
2. ksql persistent query 생성
3. Iceberg connector(`iceberg-security-*`) 상태 `RUNNING`
4. MinIO에 Iceberg 메타/데이터 파일 생성
   - 예: `security-lake/iceberg/warehouse/customer_id=CUST01/bronze/security_file/metadata/v2.metadata.json`
   - 예: `security-lake/iceberg/warehouse/customer_id=CUST01/bronze/security_file/data/*.parquet`

```mermaid
flowchart TD
  A["reset.sh 실행"] --> B["Docker 서비스 기동 확인"]
  B --> C["ksql-apply.sh 적용"]
  C --> D["connect-apply-iceberg.sh 적용"]
  D --> E["Raw JSON 이벤트 발행"]
  E --> F["ksql -> Canonical Avro 변환 확인"]
  F --> G["Iceberg Sink RUNNING 확인"]
  G --> H["MinIO metadata/data 파일 확인"]
  H --> I["e2e-verify.sh 통과"]
```

## 6. 운영/자주 쓰는 스크립트

### 6-1. 인프라/운영 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/ops/reset.sh` | 스택 종료 + (선택) 볼륨 삭제 + 재기동까지 수행하는 초기화 스크립트 | `bash ./scripts/ops/reset.sh` |
| `scripts/ops/up.sh` | compose 기반 기본 서비스 기동 스크립트 | `bash ./scripts/ops/up.sh` |
| `scripts/ops/kafka-init.sh` | 필수 Kafka 토픽을 생성/보정하는 초기화 스크립트 | `bash ./scripts/ops/kafka-init.sh` |

### 6-2. ksql 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/ksql/ksql-apply.sh` | `ksql/raw-to-canonical.sql` 적용( Raw -> Canonical + validation DLQ ) | `bash ./scripts/ksql/ksql-apply.sh` |
| `scripts/ksql/ksql-cleanup-legacy.sh` | 구형/중복 ksql query 정리용 스크립트 | `bash ./scripts/ksql/ksql-cleanup-legacy.sh` |

### 6-3. Connect 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/connect/connect-apply-iceberg.sh` | Iceberg Sink 커넥터 3개(`proc/net/file`) 일괄 적용 | `bash ./scripts/connect/connect-apply-iceberg.sh` |
| `scripts/connect/connect-apply.sh` | 단일 커넥터 config 파일을 Connect REST로 적용 | `bash ./scripts/connect/connect-apply.sh <name> <json-file>` |
| `scripts/connect/connect-status.sh` | 특정 커넥터 상태/태스크 상태 조회 | `bash ./scripts/connect/connect-status.sh iceberg-security-file` |
| `scripts/connect/connect-list.sh` | 등록된 커넥터 목록 조회 | `bash ./scripts/connect/connect-list.sh` |

### 6-4. Schema 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/schema/schema-register-avro.sh` | Avro 스키마를 Schema Registry에 등록 | `bash ./scripts/schema/schema-register-avro.sh` |
| `scripts/schema/schema-register.sh` | JSON Schema 등록/테스트용 레거시 스크립트 | `bash ./scripts/schema/schema-register.sh` |

### 6-5. Plugin/검증 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/plugins/prepare-iceberg-plugin.sh` | Iceberg Connect plugin zip 배치용 디렉토리 준비 | `bash ./scripts/plugins/prepare-iceberg-plugin.sh` |
| `scripts/plugins/build-iceberg-connect-plugin.sh` | Iceberg Kafka Connect runtime zip 로컬 빌드 | `bash ./scripts/plugins/build-iceberg-connect-plugin.sh` |
| `scripts/verify/e2e-verify.sh` | reset~적용~저장까지 E2E 검증 자동화 | `bash ./scripts/verify/e2e-verify.sh --with-reset` |

## 7. UI 접속

- Kafka UI: `http://localhost:8080`
- MinIO Console: `http://localhost:9001` (`admin` / `password123`)
- ClickHouse HTTP: `http://localhost:8123`

참고:

- Kafka UI에서 `fallback serde was used` 경고는 Raw 토픽에서는 발생 가능
- `Preview unavailable`은 파일 타입 미리보기 제한일 수 있으며, 저장 실패와 동일 의미가 아님

## 8. MinIO 디렉토리 구성

현재 저장 기준 버킷/경로:

- 버킷: `security-lake`
- Iceberg warehouse root: `iceberg/warehouse/`
- 고객 분리 prefix: `customer_id=<CID>`
- 계층 경로: `customer_id=<CID>/bronze/<table>/`
- 기본 초기 고객 목록: `MINIO_CUSTOMERS=CUST01` (docker-compose `minio-init` 환경변수)

예시 레이아웃:

```text
security-lake/
└── iceberg/
    └── warehouse/
        ├── customer_id=CUST01/
        │   └── bronze/
        │       ├── security_file/
        │       │   ├── data/
        │       │   │   └── *.parquet
        │       │   └── metadata/
        │       │       ├── v1.metadata.json
        │       │       ├── v2.metadata.json
        │       │       ├── snap-*.avro
        │       │       ├── *-m0.avro
        │       │       └── version-hint.text
        │       ├── security_net/
        │       │   ├── data/
        │       │   │   └── *.parquet
        │       │   └── metadata/
        │       └── security_proc/
        │           ├── data/
        │           │   └── *.parquet
        │           └── metadata/
        └── customer_id=CUST02/
            └── bronze/
                └── security_net/
                    ├── data/
                    └── metadata/
```

파티션 원칙:

- 디렉토리로 파티션(`h=...`, `node=...`)을 강제하지 않음
- Iceberg partition spec 기반으로만 관리
- Bronze 기본: `days(event_time)`

```mermaid
flowchart LR
  A["Canonical Topics<br/>security_net/security_proc/security_file"] --> B["Iceberg Sink"]
  B --> C["security-lake/iceberg/warehouse"]
  C --> D["customer_id=CUST01/bronze/security_net"]
  C --> E["customer_id=CUST01/bronze/security_proc"]
  C --> F["customer_id=CUST01/bronze/security_file"]
  C --> G["customer_id=CUST02/bronze/security_net"]
```

확인 명령:

```bash
docker run --rm --entrypoint /bin/sh --network sentinel-lake_lake_net minio/mc -lc \
'mc alias set local http://minio:9000 admin password123 >/dev/null && \
 mc find local/security-lake/iceberg/warehouse --maxdepth 10'
```

## 9. 주요 문서

- 아키텍처 최종: `docs/architecture-final.md`
- 현재 결정사항: `docs/decisions-current.md`
- ADR 인덱스: `docs/ADR/README.md`
- 리셋~검증 런북: `docs/runbook-reset-to-minio-verify.md`
- Iceberg 플러그인 설치: `docs/iceberg-connect-install.md`

## 10. ClickHouse (Avro direct)

ClickHouse는 Canonical Avro 토픽(`security_net/security_proc/security_file`)을 Kafka Engine(`AvroConfluent`)으로 직접 소비합니다.

실행 순서:

```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
docker compose up -d clickhouse
bash ./scripts/clickhouse/clickhouse-apply.sh
bash ./scripts/verify/clickhouse-verify.sh
```

외부 접속 계정(로컬 개발용):

- user: `sentinel`
- password: `password123`
- native: `localhost:9009`
- http: `localhost:8123`

예시:

```bash
clickhouse-client --host localhost --port 9009 --user sentinel --password password123 --query "SELECT 1"
curl -s "http://localhost:8123/?user=sentinel&password=password123&query=SELECT%201"
```

DDL 위치:

- `clickhouse/sql/security_kafka_serving.sql`

운영 원칙:

- ClickHouse는 서빙/통계 용도(짧은 TTL)
- 정본/감사/재처리는 Iceberg 경로 유지
