# Repository Notes

## Current Architecture Direction

- Prefer producer-direct canonical publishing for production:
  - Producer validates and publishes schemaful `security_*` events directly.
  - Realtime detection, Iceberg sink, and other consumers read the same canonical topics.
- Treat raw ingestion as optional archive/debug flow, not the primary realtime path.
- Keep `scripts/python/kafka_bridge.py` only for external-to-local raw replay/testing.
- Keep `scripts/python/security_direct_bridge.py` as a transitional/local validation bridge, not the long-term preferred production architecture.

## Schema Guidance

- Unified schemas for Kubernetes and on-prem are preferred.
- Do not split schemas unless the event shapes are fundamentally incompatible.
- Use:
  - required common/core fields
  - optional environment-specific fields
  - a required discriminator such as `source_type`
- Avoid making every field nullable; that weakens the contract too much.
- `pydantic` models are acceptable as internal Python domain models, but Kafka wire contracts should still use registry-managed schemas.

## Validation Guidance

- Producer-side schema validation is preferred for format/type correctness.
- Downstream consumers may handle business validation.
- If business validation is downstream, accept that schema-valid but business-invalid events may still land in canonical topics and Iceberg.

## Iceberg Notes

- Customer physical separation uses:
  - `security-lake/bronze/customer_id=<CID>/bronze/<table>/...`
- Small test volumes may create Iceberg metadata first and parquet files later.
- Larger batches were verified to produce parquet data files successfully.

