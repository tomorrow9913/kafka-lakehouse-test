# ADR-0002: Raw JSON Ingest Kept, Canonical Avro Introduced via Validation Layer

- Date: 2026-03-04
- Status: Superseded
- Deciders: Sentinel Lake team
- Supersedes:
  - [/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0001-canonical-schema-registry-lakehouse-baseline.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0001-canonical-schema-registry-lakehouse-baseline.md)
- Related:
  - [/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-final.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-final.md)

## Context

Current producers are already deployed and publish JSON to existing `test-*` topics.  
Immediate migration to registry-wire-format producer publishing is not feasible across all environments.  
Consumers are real-time and require zero-downtime migration.

This ADR captured the initial migration baseline before producer-direct canonical became the preferred steady-state architecture.

## Decision

1. Keep existing topics as Raw ingest streams during migration.
2. Add a validation/transform layer that:
   - Reads raw JSON events
   - Validates shape and required semantics
   - Converts to canonical Avro records
   - Publishes to canonical topics with Schema Registry contract
   - Implemented with ksqlDB persistent queries in current phase
3. Canonical topics for current scope:
   - `security_proc`
   - `security_net`
   - `security_file`
4. Schema contract format is Avro (TopicNameStrategy + BACKWARD compatibility).
5. Kafka Connect Iceberg Sink consumes canonical topics only and remains storage-only.
6. DLQ policy:
   - `security_validation_dlq`: validation/contract conversion failures
   - `_connect-dlq`: storage/commit/parquet failures

## Consequences

1. Raw and canonical topics will temporarily coexist during migration.
2. Cutover strategy is mandatory for downstream consumers:
   - Shadow mode -> parallel run -> cutover
3. Schema evolution is governed in Schema Registry, not ad-hoc payload changes.
4. Legacy producer rollout pressure is reduced because migration is decoupled from producer release timing.
5. Canonical net schema stores large `sock_id` as `string` to avoid Avro long overflow.

## Implementation Notes

Repository-level changes:
1. Connect worker value converter changed to `io.confluent.connect.avro.AvroConverter`.
2. S3 sink connector topics changed to canonical topics and Avro converter.
3. Kafka bootstrap topics now include raw/canonical and single DLQ topic.
4. Avro schemas added:
   - `schemas/canonical/avro/security_proc.avsc`
   - `schemas/canonical/avro/security_net.avsc`
   - `schemas/canonical/avro/security_file.avsc`
5. Registry registration script added:
   - `scripts/schema/schema-register-avro.sh`
6. Iceberg Sink connector configs added (topic-wise split):
   - `connectors/iceberg-sink-security-proc.json`
   - `connectors/iceberg-sink-security-net.json`
   - `connectors/iceberg-sink-security-file.json`
7. ksqlDB transformation artifacts added:
   - `ksql/raw-to-canonical.sql`
   - `scripts/ksql/ksql-apply.sh`
8. `ingest_id` policy changed from random UUID to deterministic source metadata:
   - `raw_topic:partition:offset`

## Superseded By

- [/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0004-producer-direct-canonical-and-external-bridge.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0004-producer-direct-canonical-and-external-bridge.md)
