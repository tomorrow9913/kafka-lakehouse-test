package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/linkedin/goavro/v2"
	"github.com/segmentio/kafka-go"
)

type config struct {
	BootstrapServers string
	SchemaRegistryURL string
	CanonicalTopic string
	CanonicalSample string
}

type schemaRegistryVersionResponse struct {
	ID int `json:"id"`
}

func mustEnv(key string) string {
	value := os.Getenv(key)
	if value == "" {
		panic(fmt.Sprintf("missing required environment variable: %s", key))
	}
	return value
}

func loadConfig() config {
	return config{
		BootstrapServers: mustEnv("KAFKA_BOOTSTRAP_SERVERS"),
		SchemaRegistryURL: mustEnv("SCHEMA_REGISTRY_URL"),
		CanonicalTopic: mustEnv("CANONICAL_TOPIC"),
		CanonicalSample: mustEnv("CANONICAL_SAMPLE"),
	}
}

func repoRoot() (string, error) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("failed to resolve source path")
	}

	return filepath.Join(filepath.Dir(thisFile), "..", "..", "..", "..", ".."), nil
}

func samplePath(sample string) (string, error) {
	switch sample {
	case "proc":
		return filepath.Join("schemas", "examples", "canonical-proc.sample.json"), nil
	case "net":
		return filepath.Join("schemas", "examples", "canonical-net.sample.json"), nil
	case "file":
		return filepath.Join("schemas", "examples", "canonical-file.sample.json"), nil
	default:
		return "", fmt.Errorf("unsupported sample: %s", sample)
	}
}

func subjectForTopic(topic string) (string, error) {
	switch topic {
	case "security_proc", "security_net", "security_file":
		return topic + "-value", nil
	default:
		return "", fmt.Errorf("unsupported canonical topic: %s", topic)
	}
}

func schemaPathForTopic(topic string) (string, error) {
	switch topic {
	case "security_proc":
		return filepath.Join("schemas", "canonical", "avro", "security_proc.avsc"), nil
	case "security_net":
		return filepath.Join("schemas", "canonical", "avro", "security_net.avsc"), nil
	case "security_file":
		return filepath.Join("schemas", "canonical", "avro", "security_file.avsc"), nil
	default:
		return "", fmt.Errorf("unsupported canonical topic: %s", topic)
	}
}

func loadSample(sample string) (map[string]any, error) {
	path, err := samplePath(sample)
	if err != nil {
		return nil, err
	}

	root, err := repoRoot()
	if err != nil {
		return nil, err
	}

	data, err := os.ReadFile(filepath.Join(root, path))
	if err != nil {
		return nil, err
	}

	var payload map[string]any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&payload); err != nil {
		return nil, err
	}

	return payload, nil
}

func loadSchema(topic string) (string, error) {
	path, err := schemaPathForTopic(topic)
	if err != nil {
		return "", err
	}

	root, err := repoRoot()
	if err != nil {
		return "", err
	}

	data, err := os.ReadFile(filepath.Join(root, path))
	if err != nil {
		return "", err
	}

	return string(data), nil
}

func numberToInt64(value any, field string) (int64, error) {
	switch v := value.(type) {
	case json.Number:
		return v.Int64()
	case float64:
		return int64(v), nil
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case string:
		return strconv.ParseInt(v, 10, 64)
	default:
		return 0, fmt.Errorf("unsupported numeric type for %s: %T", field, value)
	}
}

func nestedMap(parent map[string]any, key string) (map[string]any, error) {
	value, ok := parent[key]
	if !ok {
		return nil, fmt.Errorf("missing field: %s", key)
	}

	nested, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected object for %s, got %T", key, value)
	}

	return nested, nil
}

func buildCanonicalRecord(topic string, sample string, payload map[string]any) (map[string]any, error) {
	metadata, err := nestedMap(payload, "metadata")
	if err != nil {
		return nil, err
	}

	envelopePayload, err := nestedMap(payload, "payload")
	if err != nil {
		return nil, err
	}

	eventPayload, err := nestedMap(envelopePayload, "event")
	if err != nil {
		return nil, err
	}

	ts, err := numberToInt64(payload["ts"], "ts")
	if err != nil {
		return nil, err
	}

	startTime, err := numberToInt64(eventPayload["start_time"], "payload.event.start_time")
	if err != nil {
		return nil, err
	}

	pid, err := numberToInt64(eventPayload["pid"], "payload.event.pid")
	if err != nil {
		return nil, err
	}

	tid, err := numberToInt64(eventPayload["tid"], "payload.event.tid")
	if err != nil {
		return nil, err
	}

	eventName, _ := eventPayload["event_name"].(string)
	node, _ := metadata["node"].(string)
	podUID, _ := metadata["pod_uid"].(string)
	containerID, _ := metadata["container_id"].(string)
	rawTime, _ := payload["time"].(string)
	normalizedPayload, err := normalizePayloadForTopic(topic, envelopePayload)
	if err != nil {
		return nil, err
	}

	return map[string]any{
		"event_key":      fmt.Sprintf("%d,%s,%s,%s,%s,%d,%d,%d", ts, node, podUID, containerID, eventName, pid, tid, startTime),
		"ingest_id":      fmt.Sprintf("go-direct-sample:%s:%d", sample, ts),
		"ingest_run_id":  "go-direct-canonical",
		"event_time":     ts,
		"schema_version": int32(1),
		"raw_time":       map[string]any{"string": rawTime},
		"metadata":       metadata,
		"payload":        normalizedPayload,
	}, nil
}

func mustNumberToInt64(record map[string]any, field string) error {
	value, err := numberToInt64(record[field], field)
	if err != nil {
		return err
	}
	record[field] = value
	return nil
}

func mustNumberToInt32(record map[string]any, field string) error {
	value, err := numberToInt64(record[field], field)
	if err != nil {
		return err
	}
	record[field] = int32(value)
	return nil
}

func normalizeEventNumbers(eventPayload map[string]any) error {
	longFields := []string{
		"login_uid",
		"ppid",
		"pid",
		"tid",
		"uid",
		"gid",
		"start_time",
		"parent_start_time",
		"ret",
	}

	for _, field := range longFields {
		if err := mustNumberToInt64(eventPayload, field); err != nil {
			return err
		}
	}

	return nil
}

func normalizePayloadForTopic(topic string, envelopePayload map[string]any) (map[string]any, error) {
	eventPayload, err := nestedMap(envelopePayload, "event")
	if err != nil {
		return nil, err
	}
	if err := normalizeEventNumbers(eventPayload); err != nil {
		return nil, err
	}

	switch topic {
	case "security_proc":
		procPayload, err := nestedMap(envelopePayload, "proc")
		if err != nil {
			return nil, err
		}
		if err := mustNumberToInt64(procPayload, "child_pid"); err != nil {
			return nil, err
		}
		if err := mustNumberToInt64(procPayload, "child_start_time"); err != nil {
			return nil, err
		}
	case "security_net":
		netPayload, err := nestedMap(envelopePayload, "net")
		if err != nil {
			return nil, err
		}
		if err := mustNumberToInt64(netPayload, "sock_start_time"); err != nil {
			return nil, err
		}
		if err := mustNumberToInt32(netPayload, "address_family"); err != nil {
			return nil, err
		}
		if err := mustNumberToInt64(netPayload, "bytes"); err != nil {
			return nil, err
		}
		sourcePayload, err := nestedMap(netPayload, "source")
		if err != nil {
			return nil, err
		}
		if err := mustNumberToInt32(sourcePayload, "port"); err != nil {
			return nil, err
		}
		destinationPayload, err := nestedMap(netPayload, "destination")
		if err != nil {
			return nil, err
		}
		if err := mustNumberToInt32(destinationPayload, "port"); err != nil {
			return nil, err
		}
	case "security_file":
		filePayload, err := nestedMap(envelopePayload, "file")
		if err != nil {
			return nil, err
		}
		nullableStringFields := []string{"path", "name", "extension"}
		for _, field := range nullableStringFields {
			if value, ok := filePayload[field]; ok && value != nil {
				filePayload[field] = map[string]any{"string": value}
			} else {
				filePayload[field] = nil
			}
		}
		if value, ok := filePayload["size"]; ok && value != nil {
			if err := mustNumberToInt64(filePayload, "size"); err != nil {
				return nil, err
			}
			filePayload["size"] = map[string]any{"long": filePayload["size"]}
		} else {
			filePayload["size"] = nil
		}
		if value, ok := filePayload["inode"]; ok && value != nil {
			if err := mustNumberToInt64(filePayload, "inode"); err != nil {
				return nil, err
			}
			filePayload["inode"] = map[string]any{"long": filePayload["inode"]}
		} else {
			filePayload["inode"] = nil
		}
		if value, ok := filePayload["mode"]; ok && value != nil {
			if err := mustNumberToInt32(filePayload, "mode"); err != nil {
				return nil, err
			}
			filePayload["mode"] = map[string]any{"int": filePayload["mode"]}
		} else {
			filePayload["mode"] = nil
		}
	default:
		return nil, fmt.Errorf("unsupported canonical topic: %s", topic)
	}

	return envelopePayload, nil
}

func encodeConfluentWireMessage(schemaID int, avroPayload []byte) []byte {
	wire := make([]byte, 5+len(avroPayload))
	wire[0] = 0
	binary.BigEndian.PutUint32(wire[1:5], uint32(schemaID))
	copy(wire[5:], avroPayload)
	return wire
}

func encodeAvro(schema string, payload map[string]any) ([]byte, error) {
	codec, err := goavro.NewCodec(schema)
	if err != nil {
		return nil, err
	}

	return codec.BinaryFromNative(nil, payload)
}

func registerSchema(ctx context.Context, client *http.Client, registryURL string, subject string, schema string) (int, error) {
	requestBody, err := json.Marshal(map[string]string{
		"schemaType": "AVRO",
		"schema":     schema,
	})
	if err != nil {
		return 0, err
	}

	request, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		strings.TrimRight(registryURL, "/")+"/subjects/"+subject+"/versions",
		bytes.NewReader(requestBody),
	)
	if err != nil {
		return 0, err
	}
	request.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")

	response, err := client.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()

	if response.StatusCode < 200 || response.StatusCode >= 300 {
		body, _ := io.ReadAll(response.Body)
		return 0, fmt.Errorf("schema registry returned %s: %s", response.Status, string(body))
	}

	var versionResponse schemaRegistryVersionResponse
	if err := json.NewDecoder(response.Body).Decode(&versionResponse); err != nil {
		return 0, err
	}

	if versionResponse.ID == 0 {
		return 0, fmt.Errorf("schema registry returned empty schema id")
	}

	return versionResponse.ID, nil
}

func publishKafka(ctx context.Context, bootstrapServers string, topic string, value []byte) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(strings.Split(bootstrapServers, ",")...),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}
	defer writer.Close()

	return writer.WriteMessages(ctx, kafka.Message{Value: value})
}

func main() {
	cfg := loadConfig()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	payload, err := loadSample(cfg.CanonicalSample)
	if err != nil {
		panic(err)
	}

	record, err := buildCanonicalRecord(cfg.CanonicalTopic, cfg.CanonicalSample, payload)
	if err != nil {
		panic(err)
	}

	subject, err := subjectForTopic(cfg.CanonicalTopic)
	if err != nil {
		panic(err)
	}

	schema, err := loadSchema(cfg.CanonicalTopic)
	if err != nil {
		panic(err)
	}

	schemaID, err := registerSchema(ctx, http.DefaultClient, cfg.SchemaRegistryURL, subject, schema)
	if err != nil {
		panic(err)
	}

	avroPayload, err := encodeAvro(schema, record)
	if err != nil {
		panic(err)
	}

	wirePayload := encodeConfluentWireMessage(schemaID, avroPayload)
	if err := publishKafka(ctx, cfg.BootstrapServers, cfg.CanonicalTopic, wirePayload); err != nil {
		panic(err)
	}

	fmt.Printf("direct canonical producer published\n")
	fmt.Printf("bootstrap_servers=%s\n", cfg.BootstrapServers)
	fmt.Printf("schema_registry=%s\n", cfg.SchemaRegistryURL)
	fmt.Printf("topic=%s\n", cfg.CanonicalTopic)
	fmt.Printf("sample=%s\n", cfg.CanonicalSample)
	fmt.Printf("subject=%s\n", subject)
	fmt.Printf("schema_id=%d\n", schemaID)
}
