# Sentinel Lake Architecture Baseline

## 1) Direction

Sentinel Lake keeps one canonical-centered downstream architecture and allows two ingress modes.

- Current/transitional ingress:
  - `raw -> validate/transform -> canonical`
- Target ingress:
  - `producer -> canonical`

The downstream contract does not change across these modes.

## 2) Stable Internal Boundary

Canonical topics are the internal system of record:

- `security_proc`
- `security_net`
- `security_file`

Iceberg sink, Python consumers, and future detection/analytics services should consume canonical topics rather than raw topics.

## 3) Current Transitional Shape

Current producers may still publish plain JSON to raw topics such as:

- `test-process-events`
- `test-network-events`
- `test-file-events`

These raw topics are not the long-term platform contract. They are compatibility ingress used during development, migration, replay, and verification.

Repository-supported transform paths include:

- ksqlDB raw-to-canonical path
- Python raw validation and canonical republish path

## 4) Target Shape

The preferred steady-state production shape is:

- producer applies the canonical Kafka schema before publish
- producer publishes directly to canonical topics
- downstream systems read those same canonical topics

This removes unnecessary lag points and keeps storage and realtime consumers on the same event contract.

## 5) Architecture Diagram

```mermaid
flowchart LR
  A["Current producers / external source"] --> R["Raw Topics<br/>test-process-events / test-network-events / test-file-events"]
  R --> T["Validation + Transform<br/>ksqlDB or Python bridge"]
  P["Future producers"] --> C["Canonical Topics<br/>security_proc / security_net / security_file"]
  T -->|valid| C
  T -->|invalid| VDLQ["security_validation_dlq"]
  C --> K["Kafka Connect Iceberg Sink<br/>storage-only"]
  C --> X["Python consumers / detection / analytics"]
  K -->|storage failures only| CDLQ["_connect-dlq"]
  K --> B["Bronze Iceberg Tables"]
  B --> S["Silver / downstream analytics"]
```

## 6) Wire Contract Policy

- Canonical meaning model is single-source.
- Operationally, use one canonical wire format per environment at a time.
- Current default recommendation is `Avro + Schema Registry`.
- JSON Schema serialization may still be tested or evaluated as an alternate serializer for the same canonical meaning model.

This means:

- there should not be two competing canonical definitions
- there may be more than one serializer implementation for testing or future choice

## 7) Raw Schema Policy

Raw producers may still emit plain JSON without registry enforcement.

Repository raw JSON schema files should be treated as:

- transformer input validation references
- fixture/documentation assets
- regression-test assets

They should not be described as the producer wire contract.

## 8) Canonical Field Policy

Canonical payload must preserve the stable fields needed by downstream systems, including:

- `event_key`
- `ingest_id`
- `ingest_run_id`
- `event_time`
- `schema_version`
- domain `payload`

Operational notes:

- `ingest_id` remains deterministic source metadata
- `event_key` remains deterministic
- large values such as `sock_id` may use `string` representation when needed for serializer compatibility

## 9) Storage Policy

- Kafka Connect remains storage-only.
- Iceberg sink consumes canonical topics only.
- Customer-aware layout uses prefix separation under:
  - `security-lake/iceberg/warehouse/customer_id=<CID>/`
- Bronze tables remain topic-aligned:
  - `security_proc`
  - `security_net`
  - `security_file`

## 10) Repository Status

Current repository assets cover both current and target paths:

- canonical schemas and registry scripts
- Iceberg sink connector configs
- ksqlDB raw-to-canonical artifacts
- Python bridge and validation scripts
- direct-canonical verification flow

The preferred direction is still to reduce reliance on the raw transformation path over time without changing downstream consumers.
