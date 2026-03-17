# Go Direct Canonical Producer Example

This example is a scaffold for the target ingestion mode:

- producer applies the canonical schema
- producer publishes directly to canonical topics

It is intentionally separate from the Python raw-to-canonical bridge.

## Scope

This example currently provides:

- environment-driven configuration
- topic/sample selection for `security_proc`, `security_net`, and `security_file`
- sample canonical payload loading from `schemas/examples/canonical-*.sample.json`
- a producer interface boundary where Kafka + Schema Registry publishing should be implemented

## Expected Environment

Copy `.env.example` and provide values through your shell or preferred loader.

Required variables:

- `KAFKA_BOOTSTRAP_SERVERS`
- `SCHEMA_REGISTRY_URL`
- `CANONICAL_TOPIC`
- `CANONICAL_SAMPLE`

Recommended default samples:

- `proc`
- `net`
- `file`

## Layout

```text
examples/go/producer-direct-canonical/
├── README.md
├── .env.example
├── go.mod
└── cmd/producer/main.go
```

## Next Implementation Steps

1. Add Kafka and Schema Registry client dependencies.
2. Load the selected canonical schema from `schemas/canonical/avro/`.
3. Serialize the selected sample with the chosen canonical wire format.
4. Publish to the configured canonical topic.
5. Add `go test` coverage once the Go toolchain is available in the environment.
