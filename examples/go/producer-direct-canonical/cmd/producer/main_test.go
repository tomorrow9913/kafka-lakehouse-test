package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"testing"
)

func TestLoadSampleLoadsCanonicalProcSample(t *testing.T) {
	payload, err := loadSample("proc")
	if err != nil {
		t.Fatalf("loadSample returned error: %v", err)
	}

	if payload["ts"] == nil {
		t.Fatalf("expected ts field in sample payload")
	}
}

func TestLoadSamplePreservesLargeIntegerValues(t *testing.T) {
	payload, err := loadSample("proc")
	if err != nil {
		t.Fatalf("loadSample returned error: %v", err)
	}

	ts, ok := payload["ts"].(json.Number)
	if !ok {
		t.Fatalf("expected ts to be json.Number, got %T", payload["ts"])
	}

	if ts.String() != "1772431990178184131" {
		t.Fatalf("unexpected ts value: %s", ts.String())
	}
}

func TestSubjectForTopic(t *testing.T) {
	subject, err := subjectForTopic("security_proc")
	if err != nil {
		t.Fatalf("subjectForTopic returned error: %v", err)
	}

	if subject != "security_proc-value" {
		t.Fatalf("unexpected subject: %s", subject)
	}
}

func TestSchemaPathForTopic(t *testing.T) {
	path, err := schemaPathForTopic("security_net")
	if err != nil {
		t.Fatalf("schemaPathForTopic returned error: %v", err)
	}

	if path != "schemas/canonical/avro/security_net.avsc" {
		t.Fatalf("unexpected schema path: %s", path)
	}
}

func TestEncodeConfluentWireMessage(t *testing.T) {
	wire := encodeConfluentWireMessage(42, []byte{0xaa, 0xbb, 0xcc})
	if len(wire) != 8 {
		t.Fatalf("unexpected wire length: %d", len(wire))
	}

	if wire[0] != 0 {
		t.Fatalf("unexpected magic byte: %d", wire[0])
	}

	schemaID := binary.BigEndian.Uint32(wire[1:5])
	if schemaID != 42 {
		t.Fatalf("unexpected schema id: %d", schemaID)
	}

	if !bytes.Equal(wire[5:], []byte{0xaa, 0xbb, 0xcc}) {
		t.Fatalf("unexpected payload bytes: %v", wire[5:])
	}
}

func TestBuildCanonicalRecordAddsRequiredEnvelopeFields(t *testing.T) {
	payload, err := loadSample("proc")
	if err != nil {
		t.Fatalf("loadSample returned error: %v", err)
	}

	record, err := buildCanonicalRecord("security_proc", "proc", payload)
	if err != nil {
		t.Fatalf("buildCanonicalRecord returned error: %v", err)
	}

	requiredFields := []string{
		"event_key",
		"ingest_id",
		"ingest_run_id",
		"event_time",
		"schema_version",
		"raw_time",
		"metadata",
		"payload",
	}

	for _, field := range requiredFields {
		if record[field] == nil {
			t.Fatalf("missing required field: %s", field)
		}
	}

	envelopePayload, ok := record["payload"].(map[string]any)
	if !ok {
		t.Fatalf("expected payload object, got %T", record["payload"])
	}

	eventPayload, ok := envelopePayload["event"].(map[string]any)
	if !ok {
		t.Fatalf("expected event object, got %T", envelopePayload["event"])
	}

	if _, ok := eventPayload["login_uid"].(int64); !ok {
		t.Fatalf("expected login_uid to be int64, got %T", eventPayload["login_uid"])
	}
}

func TestBuildCanonicalRecordNormalizesNetworkTypes(t *testing.T) {
	payload, err := loadSample("net")
	if err != nil {
		t.Fatalf("loadSample returned error: %v", err)
	}

	record, err := buildCanonicalRecord("security_net", "net", payload)
	if err != nil {
		t.Fatalf("buildCanonicalRecord returned error: %v", err)
	}

	envelopePayload := record["payload"].(map[string]any)
	netPayload := envelopePayload["net"].(map[string]any)
	sourcePayload := netPayload["source"].(map[string]any)

	if _, ok := netPayload["sock_start_time"].(int64); !ok {
		t.Fatalf("expected sock_start_time to be int64, got %T", netPayload["sock_start_time"])
	}
	if _, ok := netPayload["address_family"].(int32); !ok {
		t.Fatalf("expected address_family to be int32, got %T", netPayload["address_family"])
	}
	if _, ok := sourcePayload["port"].(int32); !ok {
		t.Fatalf("expected source port to be int32, got %T", sourcePayload["port"])
	}
	if _, ok := netPayload["sock_id"].(string); !ok {
		t.Fatalf("expected sock_id to remain string, got %T", netPayload["sock_id"])
	}
}

func TestBuildCanonicalRecordNormalizesFileTypes(t *testing.T) {
	payload, err := loadSample("file")
	if err != nil {
		t.Fatalf("loadSample returned error: %v", err)
	}

	record, err := buildCanonicalRecord("security_file", "file", payload)
	if err != nil {
		t.Fatalf("buildCanonicalRecord returned error: %v", err)
	}

	envelopePayload := record["payload"].(map[string]any)
	filePayload := envelopePayload["file"].(map[string]any)

	if _, ok := filePayload["size"].(int64); !ok {
		unionValue, ok := filePayload["size"].(map[string]any)
		if !ok {
			t.Fatalf("expected size union map, got %T", filePayload["size"])
		}
		if _, ok := unionValue["long"].(int64); !ok {
			t.Fatalf("expected size long union payload, got %#v", unionValue)
		}
	}
	if _, ok := filePayload["inode"].(map[string]any); !ok {
		t.Fatalf("expected inode union map, got %T", filePayload["inode"])
	}
	if _, ok := filePayload["mode"].(map[string]any); !ok {
		t.Fatalf("expected mode union map, got %T", filePayload["mode"])
	}
	if _, ok := filePayload["path"].(map[string]any); !ok {
		t.Fatalf("expected path union map, got %T", filePayload["path"])
	}
}
