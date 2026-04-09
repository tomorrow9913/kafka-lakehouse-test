import argparse
import json
import signal
import sys
import time
from copy import deepcopy
from pathlib import Path
from typing import Any, Optional

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from jsonschema import Draft202012Validator

ROOT_DIR = Path(__file__).resolve().parents[2]
SCHEMA_DIR = ROOT_DIR / "schemas"
RAW_SCHEMA_DIR = SCHEMA_DIR / "raw" / "json"
CANONICAL_AVRO_SCHEMA_DIR = SCHEMA_DIR / "canonical" / "avro"
should_run = True


def identity(payload: dict[str, Any]) -> dict[str, Any]:
    return payload


def number_to_int(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise RuntimeError(f"unsupported boolean for numeric field {field}")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str):
        return int(value)
    raise RuntimeError(f"unsupported numeric type for {field}: {type(value).__name__}")


def nested_map(parent: dict[str, Any], key: str) -> dict[str, Any]:
    value = parent.get(key)
    if not isinstance(value, dict):
        raise RuntimeError(f"expected object for {key}, got {type(value).__name__}")
    return value


def normalize_metadata(metadata: dict[str, Any]) -> dict[str, str]:
    return {
        "node": str(metadata.get("node", "")),
        "namespace": str(metadata.get("namespace", "")),
        "owner_kind": str(metadata.get("owner_kind", "")),
        "owner_name": str(metadata.get("owner_name", "")),
        "pod": str(metadata.get("pod", "")),
        "pod_uid": str(metadata.get("pod_uid", "")),
        "container": str(metadata.get("container", "")),
        "container_id": str(metadata.get("container_id", "")),
    }


def normalize_event_payload(event_payload: dict[str, Any]) -> dict[str, Any]:
    normalized = deepcopy(event_payload)
    for field in (
        "login_uid",
        "ppid",
        "pid",
        "tid",
        "uid",
        "gid",
        "start_time",
        "parent_start_time",
        "ret",
    ):
        normalized[field] = number_to_int(normalized[field], f"payload.event.{field}")
    normalized["comm"] = str(normalized.get("comm", ""))
    return normalized


def normalize_process_payload(payload: dict[str, Any]) -> dict[str, Any]:
    normalized = deepcopy(payload)
    normalized["event"] = normalize_event_payload(nested_map(normalized, "event"))
    proc_payload = normalized.get("proc")
    if not isinstance(proc_payload, dict):
        proc_payload = {}
        normalized["proc"] = proc_payload
    proc_payload["child_pid"] = number_to_int(proc_payload.get("child_pid", 0), "payload.proc.child_pid")
    proc_payload["child_start_time"] = number_to_int(
        proc_payload.get("child_start_time", 0), "payload.proc.child_start_time"
    )
    return normalized


def normalize_network_payload(payload: dict[str, Any]) -> dict[str, Any]:
    normalized = deepcopy(payload)
    normalized["event"] = normalize_event_payload(nested_map(normalized, "event"))
    net_payload = normalized.get("net")
    if not isinstance(net_payload, dict):
        raise RuntimeError("expected object for net, got missing")
    net_payload["sock_id"] = str(net_payload.get("sock_id", ""))
    net_payload["sock_start_time"] = number_to_int(
        net_payload.get("sock_start_time", 0), "payload.net.sock_start_time"
    )
    net_payload["address_family"] = number_to_int(
        net_payload.get("address_family", 0), "payload.net.address_family"
    )
    net_payload["proto"] = str(net_payload.get("proto", ""))
    net_payload["bytes"] = number_to_int(net_payload.get("bytes", 0), "payload.net.bytes")
    source = net_payload.get("source")
    if not isinstance(source, dict):
        source = {}
        net_payload["source"] = source
    destination = net_payload.get("destination")
    if not isinstance(destination, dict):
        destination = {}
        net_payload["destination"] = destination
    source["ip"] = str(source.get("ip", ""))
    source["port"] = number_to_int(source.get("port", 0), "payload.net.source.port")
    source["endpoint"] = str(source.get("endpoint", ""))
    destination["ip"] = str(destination.get("ip", ""))
    destination["port"] = number_to_int(destination.get("port", 0), "payload.net.destination.port")
    destination["endpoint"] = str(destination.get("endpoint", ""))
    return normalized


def normalize_file_payload(payload: dict[str, Any]) -> dict[str, Any]:
    normalized = deepcopy(payload)
    normalized["event"] = normalize_event_payload(nested_map(normalized, "event"))
    file_payload = normalized.get("file")
    if not isinstance(file_payload, dict):
        file_payload = {}
        normalized["file"] = file_payload
    for field in ("path", "name", "extension"):
        file_payload[field] = file_payload.get(field)
    for field in ("size", "inode", "mode"):
        if file_payload.get(field) is not None:
            file_payload[field] = number_to_int(file_payload[field], f"payload.file.{field}")
    return normalized


def build_canonical_record(
    *,
    target_topic: str,
    profile: str,
    payload: dict[str, Any],
    source_topic: str,
    partition: int,
    offset: int,
    ingest_run_id: str,
) -> dict[str, Any]:
    metadata = normalize_metadata(nested_map(payload, "metadata"))
    envelope_payload = nested_map(payload, "payload")
    event_payload = nested_map(envelope_payload, "event")

    ts = number_to_int(payload["ts"], "ts")
    pid = number_to_int(event_payload["pid"], "payload.event.pid")
    tid = number_to_int(event_payload["tid"], "payload.event.tid")
    start_time = number_to_int(event_payload["start_time"], "payload.event.start_time")

    event_name = str(event_payload.get("event_name", ""))
    node = str(metadata.get("node", ""))
    pod_uid = str(metadata.get("pod_uid", ""))
    container_id = str(metadata.get("container_id", ""))
    raw_time = payload.get("time")

    if profile == "process":
        normalized_payload = normalize_process_payload(envelope_payload)
    elif profile == "network":
        normalized_payload = normalize_network_payload(envelope_payload)
    elif profile == "file":
        normalized_payload = normalize_file_payload(envelope_payload)
    else:
        raise RuntimeError(f"unsupported profile: {profile}")

    return {
        "event_key": f"{ts},{node},{pod_uid},{container_id},{event_name},{pid},{tid},{start_time}",
        "ingest_id": f"{source_topic}:{partition}:{offset}",
        "ingest_run_id": ingest_run_id,
        "event_time": ts,
        "schema_version": 1,
        "raw_time": raw_time,
        "metadata": metadata,
        "payload": normalized_payload,
    }


EVENT_PROFILE_CONFIG: dict[str, dict[str, Any]] = {
    "process": {
        "target_topic": "security_proc",
        "validation_schema": RAW_SCHEMA_DIR / "process.schema.json",
        "serializer_schema": CANONICAL_AVRO_SCHEMA_DIR / "security_proc.avsc",
        "transform": identity,
    },
    "network": {
        "target_topic": "security_net",
        "validation_schema": RAW_SCHEMA_DIR / "network.schema.json",
        "serializer_schema": CANONICAL_AVRO_SCHEMA_DIR / "security_net.avsc",
        "transform": identity,
    },
    "file": {
        "target_topic": "security_file",
        "validation_schema": RAW_SCHEMA_DIR / "file.schema.json",
        "serializer_schema": CANONICAL_AVRO_SCHEMA_DIR / "security_file.avsc",
        "transform": identity,
    },
}

LEGACY_TOPIC_PROFILE_MAP: dict[str, str] = {
    "test-process-events": "process",
    "test-network-events": "network",
    "test-file-events": "file",
}


def parse_topic_mappings(entries: list[str]) -> dict[str, str]:
    topic_profiles: dict[str, str] = {}
    for entry in entries:
        if "=" not in entry:
            raise RuntimeError(
                f"invalid topic mapping: {entry!r} (expected source_topic=process|network|file)"
            )
        source_topic, profile = entry.split("=", 1)
        source_topic = source_topic.strip()
        profile = profile.strip()
        if not source_topic or not profile:
            raise RuntimeError(
                f"invalid topic mapping: {entry!r} (expected source_topic=process|network|file)"
            )
        if profile not in EVENT_PROFILE_CONFIG:
            raise RuntimeError(
                f"unsupported profile={profile!r}; expected one of {sorted(EVENT_PROFILE_CONFIG)}"
            )
        topic_profiles[source_topic] = profile
    return topic_profiles


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate raw JSON and publish schemaful security_* topics"
    )
    parser.add_argument(
        "--source-bootstrap",
        nargs="+",
        default=["localhost:19092", "localhost:29092", "localhost:39092"],
        help="Source Kafka bootstrap servers",
    )
    parser.add_argument(
        "--target-bootstrap",
        nargs="+",
        default=["localhost:19092", "localhost:29092", "localhost:39092"],
        help="Target Kafka bootstrap servers",
    )
    parser.add_argument(
        "--topics",
        nargs="+",
        default=list(LEGACY_TOPIC_PROFILE_MAP.keys()),
        help="Raw topics to validate using legacy built-in topic names",
    )
    parser.add_argument(
        "--topic-map",
        nargs="+",
        default=[],
        help="Explicit source_topic=process|network|file mappings for external raw topics",
    )
    parser.add_argument(
        "--group-id",
        default="security-direct-bridge",
        help="Consumer group id",
    )
    parser.add_argument(
        "--schema-registry-url",
        default="http://localhost:8081",
        help="Schema Registry URL",
    )
    parser.add_argument(
        "--dlq-topic",
        default="security_validation_dlq",
        help="Validation DLQ topic",
    )
    parser.add_argument(
        "--poll-timeout",
        type=float,
        default=1.0,
        help="Consumer poll timeout in seconds",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=1,
        help="Per-record produce retry count",
    )
    parser.add_argument(
        "--reset-offsets",
        action="store_true",
        help="Reset the current consumer group offsets to the earliest available offset for the selected topics before consuming",
    )
    parser.add_argument(
        "--idle-exit-seconds",
        type=float,
        default=0.0,
        help="Exit after this many idle seconds; 0 disables idle exit",
    )
    parser.add_argument(
        "--max-records",
        type=int,
        default=0,
        help="Stop after processing this many records; 0 disables the limit",
    )
    return parser.parse_args()


def handle_signal(sig: int, frame) -> None:  # type: ignore[override]
    del sig, frame
    global should_run
    should_run = False


def build_consumer(args: argparse.Namespace) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": ",".join(args.source_bootstrap),
            "group.id": args.group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )


def build_producer(args: argparse.Namespace) -> Producer:
    return Producer({"bootstrap.servers": ",".join(args.target_bootstrap)})


def reset_group_offsets(args: argparse.Namespace) -> None:
    consumer = build_consumer(args)
    try:
        offsets = []
        for topic in args.topics:
            metadata = consumer.list_topics(topic=topic, timeout=10)
            topic_metadata = metadata.topics.get(topic)
            if topic_metadata is None:
                raise RuntimeError(f"topic metadata not found: {topic}")
            if topic_metadata.error is not None:
                raise RuntimeError(
                    f"topic metadata error for {topic}: {topic_metadata.error}"
                )
            for partition in sorted(topic_metadata.partitions):
                low_offset, _ = consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=10, cached=False
                )
                offsets.append(TopicPartition(topic, partition, low_offset))

        if not offsets:
            raise RuntimeError("no topic partitions found to reset")

        consumer.assign(offsets)
        consumer.commit(offsets=offsets, asynchronous=False)
    finally:
        consumer.close()


def load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fp:
        return json.load(fp)


def maybe_exit_on_idle(
    idle_started_at: Optional[float], idle_exit_seconds: float
) -> Optional[float]:
    if idle_exit_seconds <= 0:
        return None
    if idle_started_at is None:
        return time.time()
    if time.time() - idle_started_at >= idle_exit_seconds:
        raise StopIteration
    return idle_started_at


def produce_with_retry(
    producer: Producer,
    topic: str,
    value: bytes,
    max_retries: int,
    key: Optional[bytes] = None,
    headers: Optional[list[tuple[str, str]]] = None,
) -> None:
    attempt = 0
    while True:
        try:
            producer.produce(topic=topic, key=key, value=value, headers=headers)
            producer.poll(0)
            return
        except BufferError:
            attempt += 1
            if attempt > max_retries:
                raise
            producer.poll(0.1)
            time.sleep(0.1)


def validation_error_message(topic: str, payload: str, exc: Exception) -> bytes:
    raw_ts = None
    raw_time = None
    try:
        parsed = json.loads(payload)
        raw_ts = parsed.get("ts")
        raw_time = parsed.get("time")
    except json.JSONDecodeError:
        pass

    message = {
        "raw_topic": topic,
        "reason": str(exc),
        "raw_ts": raw_ts,
        "raw_time": raw_time,
        "raw_payload": payload,
    }
    return json.dumps(message, ensure_ascii=False).encode("utf-8")


def serialize_direct_record(
    serializer: AvroSerializer, target_topic: str, payload: dict[str, Any]
) -> bytes:
    encoded = serializer(payload, SerializationContext(target_topic, MessageField.VALUE))
    if encoded is None:
        raise RuntimeError(f"serializer returned None for topic={target_topic}")
    return encoded


def main() -> None:
    args = parse_args()
    if args.topic_map:
        topic_profiles = parse_topic_mappings(args.topic_map)
    else:
        unknown_topics = sorted(set(args.topics) - set(LEGACY_TOPIC_PROFILE_MAP))
        if unknown_topics:
            raise RuntimeError(f"unsupported direct topics: {unknown_topics}")
        topic_profiles = {
            topic: LEGACY_TOPIC_PROFILE_MAP[topic]
            for topic in args.topics
        }
    args.topics = list(topic_profiles.keys())

    if args.reset_offsets:
        print(
            f"resetting offsets to earliest available for group={args.group_id} "
            f"topics={args.topics}"
        )
        reset_group_offsets(args)

    print(
        f"source={args.source_bootstrap} target={args.target_bootstrap} "
        f"topics={args.topics} group={args.group_id} "
        f"topic_profiles={topic_profiles} schema_registry={args.schema_registry_url} "
        f"reset_offsets={args.reset_offsets}"
    )

    consumer = build_consumer(args)
    producer = build_producer(args)
    sr_client = SchemaRegistryClient({"url": args.schema_registry_url})
    validators = {
        topic: Draft202012Validator(
            load_json(EVENT_PROFILE_CONFIG[topic_profiles[topic]]["validation_schema"])
        )
        for topic in args.topics
    }
    serializers = {
        topic: AvroSerializer(
            sr_client,
            EVENT_PROFILE_CONFIG[topic_profiles[topic]]["serializer_schema"].read_text(
                encoding="utf-8"
            ),
        )
        for topic in args.topics
    }
    consumer.subscribe(args.topics)

    processed = 0
    idle_started_at: Optional[float] = None
    try:
        while should_run:
            batch = consumer.consume(num_messages=100, timeout=args.poll_timeout)
            if not batch:
                idle_started_at = maybe_exit_on_idle(
                    idle_started_at, args.idle_exit_seconds
                )
                continue

            idle_started_at = None
            for msg in batch:
                if msg is None:
                    continue
                if msg.error():
                    print(f"consume error: {msg.error()}", file=sys.stderr)
                    continue
                raw_value = msg.value()
                if raw_value is None:
                    continue

                topic = msg.topic()
                raw_text = raw_value.decode("utf-8")
                try:
                    payload = json.loads(raw_text)
                    validators[topic].validate(payload)
                    profile = topic_profiles[topic]
                    target_topic = EVENT_PROFILE_CONFIG[profile]["target_topic"]
                    canonical_record = build_canonical_record(
                        target_topic=target_topic,
                        profile=profile,
                        payload=payload,
                        source_topic=topic,
                        partition=msg.partition(),
                        offset=msg.offset(),
                        ingest_run_id=args.group_id,
                    )
                    encoded = serialize_direct_record(
                        serializers[topic], target_topic, canonical_record
                    )
                    produce_with_retry(
                        producer,
                        target_topic,
                        encoded,
                        args.max_retries,
                        key=msg.key(),
                    )
                except Exception as exc:
                    dlq_value = validation_error_message(topic, raw_text, exc)
                    headers = [
                        ("source_topic", topic),
                        ("source_partition", str(msg.partition())),
                        ("source_offset", str(msg.offset())),
                    ]
                    produce_with_retry(
                        producer,
                        args.dlq_topic,
                        dlq_value,
                        args.max_retries,
                        headers=headers,
                    )

                processed += 1
                if args.max_records > 0 and processed >= args.max_records:
                    producer.flush()
                    consumer.commit(asynchronous=False)
                    return

            producer.flush()
            consumer.commit(asynchronous=False)
    except StopIteration:
        print("idle timeout reached, exiting")
    finally:
        try:
            producer.flush()
        finally:
            consumer.close()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    main()
