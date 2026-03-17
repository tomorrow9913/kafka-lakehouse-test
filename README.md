# Sentinel Lake

Kafka + ksqlDB + Schema Registry + Kafka Connect(Iceberg Sink) + MinIO 기반의 보안 이벤트 Lakehouse 실험/운영 베이스라인 프로젝트.

## 1. 프로젝트 목적

- Canonical 토픽(`security_*`)을 내부 표준 이벤트 계약으로 유지
- 현재는 Raw JSON 입력을 받아 검증/변환 후 Canonical로 적재
- 이후 producer가 Canonical을 직접 발행해도 downstream 구조를 바꾸지 않음
- Iceberg Sink Connector가 Canonical 토픽만 읽어 MinIO(S3 호환)에 Iceberg 테이블로 저장

## 2. 아키텍처 요약

Sentinel Lake는 `canonical` 중심 아키텍처를 유지한다. 변할 수 있는 것은 입력 경로뿐이며, Canonical 뒤쪽의 저장/분석 구조는 동일하다.

1. Canonical topics
   - `security_proc`
   - `security_net`
   - `security_file`
2. Current ingress
   - plain JSON raw topics -> validation/transform -> canonical
3. Future ingress
   - producer -> canonical direct publish
4. Downstream
   - Iceberg Sink -> MinIO
   - Python consumers
   - future detection / analytics
5. DLQ
   - `security_validation_dlq` (raw 검증/변환 실패)
   - `_connect-dlq` (Connect 저장 실패)

```mermaid
flowchart LR
  A["Current producers / external source"] --> B["Raw JSON Topics<br/>test-process-events<br/>test-network-events<br/>test-file-events"]
  B --> C["Validation + Transform<br/>ksqlDB or Python bridge"]
  J["Future producers"] --> D["Canonical Topics<br/>security_proc<br/>security_net<br/>security_file"]
  C -->|"valid"| D
  C -->|"invalid"| E["security_validation_dlq"]
  D --> F["Kafka Connect Iceberg Sink<br/>storage-only"]
  D --> K["Python consumers / detection / analytics"]
  F -->|"storage failures"| G["_connect-dlq"]
  F --> H["MinIO + Iceberg Bronze Tables<br/>security-lake/iceberg/warehouse/customer_id=<CID>/bronze/*"]
  H --> I["Silver/Gold / downstream analytics"]
```

## 3. 입력 경로

### 3-1. 현재 경로: Raw -> Canonical

- producer 또는 외부 소스는 현재 plain JSON을 raw topic에 발행한다.
- raw payload는 아직 고정 wire contract로 보지 않는다.
- 변환 계층이 raw payload를 검증/정규화하고 canonical 이벤트로 재발행한다.
- 현재 구현 경로는 두 가지를 둘 수 있다.
  - ksqlDB 기반 변환: `ksql/raw-to-canonical.sql`
  - Python 기반 변환: `scripts/python/security_direct_bridge.py`

### 3-2. 목표 경로: Producer -> Canonical

- 장기적으로는 producer가 schemaful canonical 이벤트를 직접 발행한다.
- 이 경우 raw 변환 계층은 제거하거나 예외적 호환 경로로만 유지한다.
- 핵심은 producer가 direct publish로 바뀌어도 downstream은 그대로라는 점이다.

## 4. 스키마/계약 원칙

### 4-1. Canonical은 내부 표준 계약

- Canonical 토픽은 저장/분석/소비의 기준 데이터다.
- Canonical 뒤의 컴포넌트는 raw를 직접 보지 않는다.
- 운영 환경에서는 canonical wire format을 한 번에 하나만 사용한다.

### 4-2. Raw schema는 입력 검증 기준

- raw producer는 현재 schema registry 계약 없이 plain JSON을 발행할 수 있다.
- 저장소의 raw JSON schema 파일은 producer wire contract가 아니라 transformer 입력 검증 기준이다.
- 즉 raw schema는 문서, fixture, validation rule 역할을 한다.

### 4-3. Canonical wire format

- 운영에서는 canonical wire format을 하나만 선택한다.
- 현재 1순위 권장안은 Iceberg/Connect 호환성을 고려한 `Avro + Schema Registry`다.
- 다만 테스트와 평가 목적에서는 canonical JSON Schema serializer도 검증할 수 있게 열어둘 수 있다.
- 중요한 점은 canonical 의미 모델은 하나이고, serializer만 선택 가능해야 한다는 것이다.

## 5. 사전 요구사항

- Docker Desktop
- `docker compose`
- `curl`, `jq`, `bash`

기본 포트:

- Kafka UI: `8080`
- Schema Registry: `8081`
- Kafka Connect: `8083`
- ksqlDB: `8088`
- MinIO API/Console: `9000` / `9001`

## 6. 빠른 시작

프로젝트 루트에서 실행:

```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
bash ./scripts/ops/reset.sh
bash ./scripts/connect/connect-apply-iceberg.sh
```

추가 선택:

- ksql 기반 raw 변환 사용: `bash ./scripts/ksql/ksql-apply.sh`
- Python direct bridge 기반 검증 사용: `bash ./scripts/verify/canonical-direct-verify.sh --with-reset`

## 7. 엔드투엔드 검증

현재 저장소에는 두 가지 주요 검증 흐름이 있다.

1. Raw 기반 과도기 검증

```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
bash ./scripts/verify/e2e-verify.sh --with-reset --emit-samples
```

2. External/raw -> canonical direct bridge 검증

```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
bash ./scripts/verify/canonical-direct-verify.sh --with-reset --simulate-external
```

검증 기준:

1. 서비스가 모두 `Up`
2. 선택한 변환 경로가 canonical 토픽을 생성
3. Iceberg connector(`iceberg-security-*`) 상태 `RUNNING`
4. MinIO에 Iceberg 메타/데이터 파일 생성
   - 예: `security-lake/iceberg/warehouse/customer_id=CUST01/bronze/security_file/metadata/v2.metadata.json`
   - 예: `security-lake/iceberg/warehouse/customer_id=CUST01/bronze/security_file/data/*.parquet`

```mermaid
flowchart TD
  A["reset.sh 실행"] --> B["Docker 서비스 기동 확인"]
  B --> C["변환 경로 선택<br/>ksql 또는 Python bridge"]
  C --> D["connect-apply-iceberg.sh 적용"]
  D --> E["Raw JSON 이벤트 발행 또는 external source 연결"]
  E --> F["Canonical topic publish 확인"]
  F --> G["Iceberg Sink RUNNING 확인"]
  G --> H["MinIO metadata/data 파일 확인"]
  H --> I["verify script 통과"]
```

## 8. 운영/자주 쓰는 스크립트

### 8-1. 인프라/운영 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/ops/reset.sh` | 스택 종료 + (선택) 볼륨 삭제 + 재기동까지 수행하는 초기화 스크립트 | `bash ./scripts/ops/reset.sh` |
| `scripts/ops/up.sh` | compose 기반 기본 서비스 기동 스크립트 | `bash ./scripts/ops/up.sh` |
| `scripts/ops/kafka-init.sh` | 필수 Kafka 토픽을 생성/보정하는 초기화 스크립트 | `bash ./scripts/ops/kafka-init.sh` |

### 8-2. ksql 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/ksql/ksql-apply.sh` | `ksql/raw-to-canonical.sql` 적용( Raw -> Canonical + validation DLQ ) | `bash ./scripts/ksql/ksql-apply.sh` |
| `scripts/ksql/ksql-cleanup-legacy.sh` | 구형/중복 ksql query 정리용 스크립트 | `bash ./scripts/ksql/ksql-cleanup-legacy.sh` |

### 8-3. Connect 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/connect/connect-apply-iceberg.sh` | Iceberg Sink 커넥터 3개(`proc/net/file`) 일괄 적용 | `bash ./scripts/connect/connect-apply-iceberg.sh` |
| `scripts/connect/connect-apply.sh` | 단일 커넥터 config 파일을 Connect REST로 적용 | `bash ./scripts/connect/connect-apply.sh <name> <json-file>` |
| `scripts/connect/connect-status.sh` | 특정 커넥터 상태/태스크 상태 조회 | `bash ./scripts/connect/connect-status.sh iceberg-security-file` |
| `scripts/connect/connect-list.sh` | 등록된 커넥터 목록 조회 | `bash ./scripts/connect/connect-list.sh` |

### 8-4. Schema 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/schema/schema-register-avro.sh` | Avro 스키마를 Schema Registry에 등록 | `bash ./scripts/schema/schema-register-avro.sh` |
| `scripts/schema/schema-register.sh` | JSON Schema 등록/테스트용 레거시 스크립트 | `bash ./scripts/schema/schema-register.sh` |

### 8-5. Python 브리지/검증 스크립트

| 파일 | 설명 | 사용 방법 |
|---|---|---|
| `scripts/python/kafka_bridge.py` | 외부 raw Kafka 토픽을 로컬 raw 토픽으로 복사하는 보조 브리지 | `uv run python ./scripts/python/kafka_bridge.py ...` |
| `scripts/python/security_direct_bridge.py` | raw JSON 검증/정규화 후 canonical 토픽으로 재발행 | `uv run python ./scripts/python/security_direct_bridge.py ...` |
| `scripts/query/duckdb_iceberg.py` | MinIO Iceberg 테이블을 DuckDB로 직접 조회 | `uv run python ./scripts/query/duckdb_iceberg.py --table security_net` |
| `scripts/verify/canonical-direct-verify.sh` | external/raw -> canonical direct bridge 검증 자동화 | `bash ./scripts/verify/canonical-direct-verify.sh --with-reset --simulate-external` |
| `scripts/plugins/prepare-iceberg-plugin.sh` | Iceberg Connect plugin zip 배치용 디렉토리 준비 | `bash ./scripts/plugins/prepare-iceberg-plugin.sh` |
| `scripts/plugins/build-iceberg-connect-plugin.sh` | Iceberg Kafka Connect runtime zip 로컬 빌드 | `bash ./scripts/plugins/build-iceberg-connect-plugin.sh` |
| `scripts/verify/e2e-verify.sh` | raw 기반 변환/저장 E2E 검증 자동화 | `bash ./scripts/verify/e2e-verify.sh --with-reset --emit-samples` |

## 9. UI 접속

- Kafka UI: `http://localhost:8080`
- MinIO Console: `http://localhost:9001` (`admin` / `password123`)
- ClickHouse HTTP: `http://localhost:8123`

참고:

- Kafka UI에서 `fallback serde was used` 경고는 Raw 토픽에서는 발생 가능
- `Preview unavailable`은 파일 타입 미리보기 제한일 수 있으며, 저장 실패와 동일 의미가 아님

## 10. MinIO 디렉토리 구성

현재 저장 기준 버킷/경로:

- 버킷: `security-lake`
- Iceberg warehouse root: `customer_id=<CID>/`
- 고객 분리 prefix: `customer_id=<CID>`
- 계층 경로: `customer_id=<CID>/bronze/<table>/`
- 기본 초기 고객 목록: `MINIO_CUSTOMERS=CUST01` (docker-compose `minio-init` 환경변수)

예시 레이아웃:

```text
security-lake/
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
  B --> C["security-lake"]
  C --> D["customer_id=CUST01/bronze/security_net"]
  C --> E["customer_id=CUST01/bronze/security_proc"]
  C --> F["customer_id=CUST01/bronze/security_file"]
  C --> G["customer_id=CUST02/bronze/security_net"]
```

확인 명령:

```bash
docker run --rm --entrypoint /bin/sh --network sentinel-lake_lake_net minio/mc -lc \
'mc alias set local http://minio:9000 admin password123 >/dev/null && \
 mc find local/security-lake --maxdepth 10'
```

## 11. DuckDB 조회

현재 저장된 Iceberg 테이블은 DuckDB로 바로 조회할 수 있다.

기본 조회:

```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
uv run python ./scripts/query/duckdb_iceberg.py --table security_net --limit 5
```

특정 고객 조회:

```bash
uv run python ./scripts/query/duckdb_iceberg.py \
  --table security_proc \
  --customer-id CUST01 \
  --limit 20
```

커스텀 SQL:

```bash
uv run python ./scripts/query/duckdb_iceberg.py \
  --table security_net \
  --sql "SELECT metadata.node, count(*) AS cnt FROM sentinel_table GROUP BY 1 ORDER BY cnt DESC LIMIT 10"
```

스키마 확인:

```bash
uv run python ./scripts/query/duckdb_iceberg.py --table security_file --describe
```

동작 방식:

- 실행 중인 `minio` 컨테이너에서 최신 `v*.metadata.json` 파일을 자동 탐색
- 그 파일을 `s3://security-lake/customer_id=<CID>/bronze/<table>/metadata/vN.metadata.json` 경로로 변환
- DuckDB `httpfs` + `iceberg` 확장을 로드해 직접 조회

지원 테이블:

- `security_proc`
- `security_net`
- `security_file`

## 12. 주요 문서

- 아키텍처 최종: `docs/architecture-final.md`
- 운영 원칙: `docs/architecture-operating-principles.md`
- 현재 결정사항: `docs/decisions-current.md`
- ADR 인덱스: `docs/ADR/README.md`
- 리셋~검증 런북: `docs/runbook-reset-to-minio-verify.md`
- Iceberg 플러그인 설치: `docs/iceberg-connect-install.md`
- 이번 설계 정리: `docs/plans/2026-03-09-raw-to-canonical-and-direct-canonical-design.md`

## 12. ClickHouse (Avro direct)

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
