# Kafka test-*-events Python bridge — Design (2026-03-04)

## Goal
- Consume raw JSON events from external Kafka broker `168.107.49.180:9092-9094` (PLAINTEXT) for topics `test-process-events`, `test-network-events`, `test-file-events`.
- Republish each event to local Docker Kafka cluster (`localhost:19092,29092,39092`) on the same topic names for downstream stack testing.

## Scope
- Single Python process (CLI script) using `confluent-kafka`.
- Read→publish pipeline only; no schema registry, no Avro, no DLQ.
- Minimal buffering; prioritize correctness over throughput.

## Assumptions
- Both clusters are PLAINTEXT; no SASL/SSL.
- Events are raw JSON but treated as opaque bytes; no validation/transform.
- Topics already exist on both clusters.
- Running from host that can reach both external broker IP and local Docker ports.

## Data Flow
1) Source consumer: group `bridge-test-events`, `auto.offset.reset=earliest`, manual commits.
2) Poll in short batches (e.g., `poll(timeout=1.0)`), iterate records.
3) Produce to target producer with same topic; flush bounded by `linger.ms` default.
4) After all records in batch are `produce`-acknowledged, commit source offsets.
5) On shutdown (SIGINT/SIGTERM): flush producer, commit last offsets, close cleanly.

## Error Handling & Reliability
- Produce failures: log error, retry once per record; if still failing, skip commit for that partition to allow reprocessing on restart.
- Consumer errors (poll-level): log and continue; fatal errors bubble up to exit non-zero.
- No DLQ; operational logs serve as trace for failures.
- Backoff: small sleep on repeated produce failures to avoid tight loop.

## Configuration
- Source bootstrap: `["168.107.49.180:9092", "168.107.49.180:9093", "168.107.49.180:9094"]`.
- Target bootstrap: `["localhost:19092", "localhost:29092", "localhost:39092"]`.
- Topics: `test-process-events`, `test-network-events`, `test-file-events`.
- Commit mode: manual sync commit after successful produce batch.

## Observability
- Structured INFO logs: startup config, connected clusters, per-commit offsets, error counts.
- Optional `--dry-run` flag to consume without producing (future; not in initial scope).

## Testing Plan
- Local Docker: produce sample messages to external-mimic topic? (N/A) → Instead, point source to an accessible test broker or temporarily loop source=target for dry validation.
- Integration smoke: run script, then `kafka-console-consumer` on local broker to confirm messages arrived.
- Failure path: induce target outage (stop local broker) and ensure offsets are not committed (messages reprocessed when target returns).

## Deliverables
- Python script under `scripts/python/` (new) with CLI args for bootstrap servers, topics list, group id.
- README note in script header describing usage.

### Usage (bridge)

```bash
python scripts/python/kafka_bridge.py \
  --source-bootstrap 168.107.49.180:9092 168.107.49.180:9093 168.107.49.180:9094 \
  --target-bootstrap localhost:19092 localhost:29092 localhost:39092 \
  --topics test-process-events test-network-events test-file-events
```

### Environment setup with uv

```bash
uv venv
source .venv/bin/activate
uv sync
```

### Usage (bridge)

```bash
python scripts/python/kafka_bridge.py \
  --source-bootstrap 168.107.49.180:9092 168.107.49.180:9093 168.107.49.180:9094 \
  --target-bootstrap localhost:19092 localhost:29092 localhost:39092 \
  --topics test-process-events test-network-events test-file-events
```
