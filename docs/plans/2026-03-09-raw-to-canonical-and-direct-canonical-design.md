# Raw-To-Canonical And Direct Canonical Design

## Goal

Keep one canonical-centered downstream architecture while supporting two ingress modes:

1. current development/transitional flow: `raw -> transform/validate -> canonical`
2. future target flow: `producer -> canonical`

## Problem Statement

The repository needs to support current producers that still publish plain JSON without a stable schema contract, while also preserving a clear path to producer-direct canonical publishing later.

The key constraint is that downstream systems should not care how data entered the platform. Iceberg, Python consumers, and other internal readers should observe the same canonical topics and same canonical meaning regardless of ingress path.

## Architectural Decision

### 1. One downstream architecture, two ingress modes

Canonical topics remain the single internal contract boundary:

- `security_proc`
- `security_net`
- `security_file`

Current ingress:

- producer or external source publishes plain JSON to raw topics
- transformer validates and maps raw events into canonical records
- canonical records are published to `security_*`

Future ingress:

- producer publishes canonical records directly to `security_*`

Downstream remains unchanged in both cases:

- Iceberg sink reads canonical topics
- Python consumers read canonical topics
- future detection/analytics services read canonical topics

### 2. Raw is an input layer, not an internal standard

Raw topics are allowed to change faster than canonical topics. Their purpose is to absorb unstable producer payloads during development and migration.

Recommended topic names:

- `raw.security_proc`
- `raw.security_net`
- `raw.security_file`

Existing `test-*` topics can remain temporarily for compatibility, but they should be treated as legacy development names rather than the long-term naming model.

### 3. Canonical meaning model is single-source

There must be one canonical meaning model for each event family. This model defines field names, required fields, nullable rules, identifiers, and event semantics.

Wire format is an implementation choice layered on top of the same meaning model.

This avoids maintaining separate, drifting definitions of “canonical” for Avro and JSON.

### 4. Raw input schema is validation guidance, not producer contract

Raw producers currently publish plain JSON without schema enforcement.

Repository-side raw JSON schema files are still useful, but only as:

- transformer input validation rules
- fixture/documentation for expected raw shapes
- regression-test assets

They are not the official producer wire contract.

To avoid confusion, raw schemas should be documented as input validation references rather than platform-standard contracts.

### 5. Canonical wire format is selected once per environment

Operations will run one canonical wire format at a time.

There is no need to run parallel canonical topic sets for Avro and JSON Schema in production. The canonical topic names remain stable; only the serializer/converter choice behind them changes.

This keeps:

- connector topology simple
- downstream consumer configuration simple
- cutover cost contained

## Wire Format Strategy

### Default recommendation

Preferred canonical wire format:

- Avro + Schema Registry

Reasoning:

- Iceberg sink is the primary downstream consumer
- Kafka Connect and Schema Registry patterns are more established with Avro
- raw JSON and canonical Avro are clearly separated operationally

### Secondary support for testing

JSON Schema canonical support may still exist for:

- evaluation
- contract tests
- serializer comparison
- future operational decision changes

But that support should be implemented as an alternate serializer for the same canonical meaning model, not as a second canonical definition.

## Component Responsibilities

### Raw replay bridge

`scripts/python/kafka_bridge.py`

Responsibility:

- copy external raw events into local raw topics

Non-responsibilities:

- canonical validation
- schemaful canonical publish
- downstream contract ownership

### Raw-to-canonical transformer

`scripts/python/security_direct_bridge.py` or a follow-on replacement

Responsibility:

- consume raw topics
- validate raw payload shape
- normalize problematic fields
- map to canonical meaning model
- publish canonical records using selected serializer
- publish failures to `security_validation_dlq`

### Downstream consumers

Responsibility:

- consume canonical topics only

They should not depend on raw topics for standard operation.

## Recommended Repository Structure

```text
schemas/
  raw/
    json/
  canonical/
    avro/
    json/
scripts/python/
  canonical_model.py
  kafka_bridge.py
  security_direct_bridge.py
  transformers/
    raw_to_canonical.py
  serializers/
    avro.py
    jsonschema.py
```

Interpretation:

- `schemas/raw/json/`: transformer input validation assets
- `schemas/canonical/avro/`: canonical Avro wire contract
- `schemas/canonical/json/`: alternate canonical serializer contract for tests/evaluation

## Testing Strategy

### Tests that should always exist

1. Raw validation tests
   - valid raw sample passes
   - malformed raw sample fails into DLQ path
2. Canonical mapping tests
   - raw event maps to expected canonical meaning model
3. Serializer tests
   - canonical meaning model serializes as Avro
   - canonical meaning model serializes as JSON Schema
4. End-to-end tests
   - `CANONICAL_FORMAT=avro`
   - optionally `CANONICAL_FORMAT=json`

### Production behavior

Production and normal local runtime activate only one canonical serializer at a time.

## Cutover Strategy

### Current phase

- accept plain JSON raw input
- transform into canonical topics
- keep downstream pinned to canonical topics

### Future phase

- producers adopt canonical serializer directly
- same canonical topics remain
- raw-to-canonical transformer is disabled or retained only for exceptional compatibility paths

No downstream topology change should be required during this cutover.

## README Guidance

README should explain the architecture in this order:

1. canonical topics are the stable internal contract
2. downstream always reads canonical
3. current ingress may use raw + transformer
4. future ingress may publish canonical directly
5. raw schema files are transformer validation references, not producer wire contracts
6. canonical wire format is one runtime choice, while tests may cover both Avro and JSON Schema
