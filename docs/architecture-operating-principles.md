# Operating Principles

## Recommended Production Shape

The preferred production architecture is:

1. Producer applies the Kafka schema before publishing.
2. Producer publishes directly to canonical topics such as `security_proc`, `security_net`, and `security_file`.
3. Realtime detection, Iceberg sink, and other internal consumers read those same canonical topics with separate consumer groups.
4. Raw storage is optional and should be treated as archive/debug/replay support, not the primary realtime pipeline.

This avoids the lag accumulation that comes from:

- `raw -> validator/re-publish -> canonical -> sink -> analysis`

and instead favors:

- `producer -> canonical -> sink/detection/analytics`

The repository still needs to support the current transitional shape:

- `raw -> validate/transform -> canonical -> sink/detection/analytics`

The important rule is that canonical remains the stable internal boundary in both cases.

## Why Producer-Direct Canonical Is Preferred

- Lower end-to-end latency
- Fewer moving parts
- Fewer lag points
- Detection and storage use the same canonical event contract
- Easier operational ownership

## Transitional Bridge-Based Shape

The current repository still contains a bridge-based path:

- `scripts/python/kafka_bridge.py`
  - external Kafka to local raw `test-*` replay
- `scripts/python/security_direct_bridge.py`
  - raw validation and canonical re-publish

This is still useful for local verification and migration, but it should not be treated as the ideal long-term production path if low-latency detection is important.

Current guidance:

- raw topics are an input compatibility layer
- canonical topics are the internal contract
- downstream systems should consume canonical topics regardless of ingress path

## Schema Strategy

Use one unified schema across Kubernetes and on-prem when possible.

Do not make every field nullable. Instead:

- keep a required common/core contract
- make environment-specific fields optional
- include a required discriminator such as `source_type`

Recommended required/core concepts:

- `schema_version`
- `customer_id`
- `source_type`
- `event_time`
- `event_name`
- `host_id` or another stable asset identity

Recommended optional/environment-specific areas:

- Kubernetes-specific fields such as namespace, pod, container information
- On-prem-specific fields such as hostname, user, process path

## Nullable Guidance

Nullable fields are supported by registry-backed schemas, but overusing nullable fields makes downstream consumers defensive and weakens the usefulness of the canonical contract.

The problem is not a unified schema itself. The problem is a unified schema whose important core fields are all nullable.

## Pydantic Guidance

`pydantic` models are useful as internal Python domain models, but they are not sufficient as the Kafka wire contract by themselves.

Use:

- `pydantic` for internal model definition and application-level validation
- registry-managed schemas for Kafka-facing serialization contracts

This keeps Python developer ergonomics while preserving compatibility with Kafka Connect, Iceberg, and non-Python consumers.

## Wire Format Guidance

Operational rule:

- use one canonical wire format per environment at a time

Current default recommendation:

- `Avro + Schema Registry`

Reasoning:

- Iceberg sink is the primary downstream consumer
- Connect/Iceberg interoperability is more established with Avro
- raw JSON and canonical records remain operationally distinct

Testing/evaluation rule:

- canonical JSON Schema serialization may be tested as an alternative serializer
- this does not create a second canonical meaning model

Raw input rule:

- raw producers may still emit plain JSON without registry enforcement
- repository raw JSON schema files are validation references for transformers, not the producer wire contract

## Validation Responsibility

Recommended split:

- Producer:
  - schema/type/serialization correctness
- Downstream consumers:
  - business-rule validation

This is acceptable, but it has one consequence:

- schema-valid but business-invalid events can still be written to canonical topics and may be stored in Iceberg before downstream logic rejects them

If this model is used, standardize downstream handling for business-invalid events, for example with a common rejected-events topic.

## Iceberg Behavior Observed Here

In this repository, customer-specific Iceberg layout is written under:

- `security-lake/customer_id=<CID>/bronze/security_proc/...`
- `security-lake/customer_id=<CID>/bronze/security_net/...`
- `security-lake/customer_id=<CID>/bronze/security_file/...`

Observed behavior:

- Very small message volumes may only make metadata visible at first.
- After larger batches were produced, actual parquet data files and snapshot metadata were observed.

This means Iceberg sink behavior should be evaluated using a realistic batch size and commit window, not only single-record tests.
