# Yamong Sentinel Lake Data Architecture (Final Migration Baseline)

## 1) Background and Direction Shift
- Existing producers already publish JSON to `test-*` topics and cannot switch to schema-contract messages in one release.
- Existing consumers are real-time and must be migrated without downtime.
- Long-term stable lake ingestion requires schema-contract events.
- Final direction: keep current raw stream, add ksqlDB validation/shape-conversion, then move to canonical Avro stream.

## 2) Final Target
- Canonical system of record: `security_proc`, `security_net`, `security_file`
- Contract: Avro + Schema Registry (TopicNameStrategy)
- Connect responsibility: storage-only (Iceberg Sink direct commit)
- DLQ split:
  - Validation DLQ: `security_validation_dlq` (raw -> canonical conversion/contract failures)
  - Connect DLQ: `_connect-dlq` (storage/serialization/commit failures only)

## 3) Transition Architecture
```mermaid
flowchart LR
  A["Existing Producers<br/>JSON raw publish"] --> R["Raw Topics<br/>test-process-events / test-network-events / test-file-events"]
  R --> V["ksqlDB Validation + Transform Layer<br/>shape checks + event_key/ids + Avro serialization"]
  V -->|contract pass| C["Canonical Topics<br/>security_proc / security_net / security_file"]
  V -->|contract/validation fail| VDLQ["security_validation_dlq"]
  C --> K["Kafka Connect Iceberg Sink (storage-only)<br/>AvroConverter + SR"]
  K -->|storage failures only| CDLQ["_connect-dlq"]
  K --> B["Bronze Parquet/Iceberg"]
  B --> S["Silver (semantic refine)"]
```

## 4) Phase Plan

### Phase 1: Canonical Contract
1. Define Avro schema per canonical topic.
2. Register schemas in Schema Registry.
3. Set compatibility to `BACKWARD`.
4. Deploy validation-transform component that reads raw JSON and writes canonical Avro.

### Phase 2: Connect Storage Path
1. Configure Connect to consume canonical topics only.
2. Use `AvroConverter` + Schema Registry.
3. Keep Connect DLQ strictly for storage failures.

### Phase 3: Lakehouse Hardening
1. Bronze Iceberg table management and compaction operations.
2. Silver quality/business rule layer.
3. Consumer cutover from raw to canonical path (shadow -> parallel -> cutover).

## 5) Fixed Canonical Fields
Canonical payload must include:
- `event_key` (idempotency key)
- `ingest_id` (deterministic: `raw_topic:partition:offset`)
- `ingest_run_id`
- `event_time` (long)
- `schema_version` (int)
- domain `payload` (record)

## 6) Operational Notes
- Raw topics remain temporary source-of-ingest during migration.
- Canonical topics are source-of-truth for storage and downstream analytical contracts.
- `sock_id` in net canonical schema is stored as `string` to avoid unsigned 64-bit overflow issues in Avro `long`.
- `event_key` uses `ts,node,pod_uid,container_id,event_name,pid,tid,start_time` to reduce collisions.

## 7) Repository Status
- Added canonical Avro schemas:
  - `schemas/avro/security_proc.avsc`
  - `schemas/avro/security_net.avsc`
  - `schemas/avro/security_file.avsc`
- Added schema registration script:
  - `scripts/schema/schema-register-avro.sh`
- Added Iceberg Sink connector configs for canonical topics.
- Added ksqlDB transformation SQL and apply script:
  - `ksql/raw-to-canonical.sql`
  - `scripts/ksql/ksql-apply.sh`
- Updated topic bootstrap to include raw, canonical, and single DLQ topic.

## 8) Customer-aware Bronze Physical Layout (Final)

### 8.1 Storage Standard
- bucket: `security-lake`
- warehouse root: `iceberg/warehouse/`
- tenant prefix: `customer_id=<CID>`

Final location root:
- `security-lake/iceberg/warehouse/customer_id=<CID>/`

### 8.2 Topic-to-Table Mapping
- `security_net` -> `bronze.security_net` -> `.../customer_id=<CID>/bronze/security_net/`
- `security_proc` -> `bronze.security_proc` -> `.../customer_id=<CID>/bronze/security_proc/`
- `security_file` -> `bronze.security_file` -> `.../customer_id=<CID>/bronze/security_file/`

### 8.3 Partition Policy
- Do not use directory partition conventions such as `h=...` or `node=...`.
- Partitioning is managed only by Iceberg partition spec.
- Bronze default: `days(event_time)`.

### 8.4 Governance
- Access control boundary is tenant prefix (`customer_id=<CID>`).
- Keep single-writer policy in early operation.
- Evaluate per-customer bucket split only when strict audit/compliance requires it.

### 8.5 Customer-aware Lakehouse Diagram
```mermaid
flowchart LR
  A["Canonical Topics<br/>security_net/security_proc/security_file"] --> B["Iceberg Sink Writer"]
  B --> C["Bucket: security-lake<br/>Root: iceberg/warehouse"]
  C --> D["customer_id=CUST01/bronze/security_net"]
  C --> E["customer_id=CUST01/bronze/security_proc"]
  C --> F["customer_id=CUST01/bronze/security_file"]
  C --> G["customer_id=CUST02/bronze/security_net"]
  D --> H["Iceberg metadata + data"]
  E --> H
  F --> H
  G --> H
```
