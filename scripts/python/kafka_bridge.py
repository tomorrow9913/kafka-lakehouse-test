import argparse
import signal
import sys
import time
from typing import List, Tuple

from confluent_kafka import Consumer, Producer, TopicPartition

should_run = True


def parse_topic_maps(entries: List[str]) -> List[Tuple[str, str]]:
    topic_maps: List[Tuple[str, str]] = []
    for entry in entries:
        if "=" in entry:
            source_topic, target_topic = entry.split("=", 1)
        else:
            source_topic = entry
            target_topic = entry
        source_topic = source_topic.strip()
        target_topic = target_topic.strip()
        if not source_topic or not target_topic:
            raise argparse.ArgumentTypeError(
                f"invalid topic map: {entry!r} (expected source=target or topic)"
            )
        topic_maps.append((source_topic, target_topic))
    return topic_maps


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Bridge Kafka topics between clusters"
    )
    parser.add_argument(
        "--source-bootstrap",
        nargs="+",
        default=["168.107.49.180:9092", "168.107.49.180:9093", "168.107.49.180:9094"],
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
        default=["test-process-events", "test-network-events", "test-file-events"],
        help="Topics to bridge 1:1 (source topic name equals target topic name)",
    )
    parser.add_argument(
        "--topic-map",
        nargs="+",
        default=[],
        help="Explicit source=target topic mapping; can be repeated as a space-separated list",
    )
    parser.add_argument(
        "--group-id",
        default="bridge-test-events",
        help="Consumer group id",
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
        for topic in args.source_topics:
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


def delivery_recorder(errors: List[str]):
    def _callback(err, msg):
        if err:
            errors.append(
                f"{msg.topic()} partition {msg.partition()} offset {msg.offset()}: {err}"
            )

    return _callback


def produce_with_retry(
    producer: Producer, msg, target_topic: str, max_retries: int, errors: List[str]
):
    attempt = 0
    while True:
        try:
            producer.produce(
                topic=target_topic,
                key=msg.key(),
                value=msg.value(),
                headers=msg.headers(),
                on_delivery=delivery_recorder(errors),
            )
            producer.poll(0)
            return
        except BufferError:
            attempt += 1
            if attempt > max_retries:
                raise
            producer.poll(0.1)
            time.sleep(0.1)


def bridge(args: argparse.Namespace) -> None:
    if args.reset_offsets:
        print(
            f"resetting offsets to earliest available for group={args.group_id} "
            f"topics={args.source_topics}"
        )
        reset_group_offsets(args)

    consumer = build_consumer(args)
    producer = build_producer(args)
    consumer.subscribe(args.source_topics)
    processed_records = 0
    idle_started_at = None
    try:
        while should_run:
            batch = consumer.consume(num_messages=100, timeout=args.poll_timeout)
            if not batch:
                if args.idle_exit_seconds > 0:
                    if idle_started_at is None:
                        idle_started_at = time.time()
                    elif time.time() - idle_started_at >= args.idle_exit_seconds:
                        return
                continue
            idle_started_at = None
            errors: List[str] = []
            for msg in batch:
                if msg is None:
                    continue
                if msg.error():
                    print(f"consume error: {msg.error()}", file=sys.stderr)
                    continue
                target_topic = args.topic_map[msg.topic()]
                produce_with_retry(
                    producer, msg, target_topic, args.max_retries, errors
                )
                processed_records += 1
                if args.max_records > 0 and processed_records >= args.max_records:
                    break
            producer.flush()
            if errors:
                raise RuntimeError(errors[0])
            consumer.commit(asynchronous=False)
            if args.max_records > 0 and processed_records >= args.max_records:
                return
    finally:
        try:
            producer.flush()
        finally:
            consumer.close()


def main() -> None:
    args = parse_args()
    topic_maps = parse_topic_maps(args.topic_map or args.topics)
    args.topic_map = dict(topic_maps)
    args.source_topics = [source_topic for source_topic, _ in topic_maps]
    print(
        f"source={args.source_bootstrap} target={args.target_bootstrap} "
        f"topic_map={topic_maps} group={args.group_id} "
        f"reset_offsets={args.reset_offsets} idle_exit_seconds={args.idle_exit_seconds} "
        f"max_records={args.max_records}"
    )
    bridge(args)


if __name__ == "__main__":
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    main()
