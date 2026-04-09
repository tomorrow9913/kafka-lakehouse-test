# ADR-0004: Producer-Direct Canonical Preferred, External JSON Validation Bridge Allowed

- Date: 2026-03-09
- Status: Accepted
- Deciders: Sentinel Lake team
- Supersedes:
  - [/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0002-raw-to-canonical-avro-migration.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0002-raw-to-canonical-avro-migration.md)
- Related:
  - [/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-operating-principles.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-operating-principles.md)

## Context

Repository implementation and operating guidance have diverged.

- The preferred production shape is now direct canonical publishing.
- Existing raw-topic and ksqlDB transform assets still exist for migration and local replay.
- Before all producers are upgraded, we still need a low-latency path to consume raw JSON from another cluster, validate it, and publish schemaful canonical events into the local cluster.

## Decision

1. Preferred production ingestion is:
   - producer or upstream bridge applies the Kafka schema before publish
   - publish directly to canonical topics
   - downstream storage, detection, and analytics consume those same canonical topics
2. Canonical topics for the current scope remain:
   - `security_proc`
   - `security_net`
   - `security_file`
3. An external JSON validation bridge is an approved transitional path when producers cannot yet publish directly to the local cluster.
4. The external JSON validation bridge must:
   - consume raw JSON from the external cluster
   - validate against the expected event schema per event family
   - normalize where needed for canonical compatibility
   - publish schemaful canonical events to the local cluster
5. Raw-topic ingestion and raw->canonical transform paths remain allowed only for migration, replay, and local verification.
6. Reset/bring-up automation must not inject built-in sample events by default.

## Consequences

1. Operational ownership becomes clearer because storage and realtime consumers observe the same contract.
2. End-to-end latency and lag surfaces are reduced versus raw->validator->canonical chains.
3. Raw-topic validation assets remain in the repository but are treated as legacy/transitional, not the target production path.
4. External-JSON-to-canonical verification must be supported as a first-class workflow even when the external source cluster is simulated locally.

## Implementation Notes

Repository changes aligned to this ADR:

1. `scripts/python/security_direct_bridge.py` supports explicit `source_topic=process|network|file` mappings for external raw topics.
2. `scripts/verify/canonical-direct-verify.sh` provides external-JSON-to-canonical verification from an external or simulated-external source.
3. `scripts/ops/reset.sh` remains infra-only and does not publish test/sample data.
4. `scripts/verify/e2e-verify.sh` no longer publishes built-in raw samples unless explicitly requested.
