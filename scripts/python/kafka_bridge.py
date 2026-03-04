import argparse
import signal
import sys
import time
from typing import List

from confluent_kafka import Consumer, KafkaException, Producer

should_run = True


def parse_args() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Bridge test-* events between Kafka clusters"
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
        help="Topics to bridge",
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
    return parser


def handle_signal(sig: int, frame) -> None:  # type: ignore[override]
    global should_run
    should_run = False


def build_consumer(args) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": ",".join(args.source_bootstrap),
            "group.id": args.group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )


def build_producer(args) -> Producer:
    return Producer({"bootstrap.servers": ",".join(args.target_bootstrap)})


def delivery_recorder(errors: List[str]):
    def _callback(err, msg):
        if err:
            errors.append(
                f"{msg.topic()} partition {msg.partition()} offset {msg.offset()}: {err}"
            )

    return _callback


def produce_with_retry(producer: Producer, msg, max_retries: int, errors: List[str]):
    attempt = 0
    while True:
        try:
            producer.produce(
                topic=msg.topic(),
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


def bridge(args) -> None:
    consumer = build_consumer(args)
    producer = build_producer(args)
    consumer.subscribe(args.topics)
    try:
        while should_run:
            batch = consumer.consume(num_messages=100, timeout=args.poll_timeout)
            if not batch:
                continue
            errors: List[str] = []
            for msg in batch:
                if msg is None:
                    continue
                if msg.error():
                    print(f"consume error: {msg.error()}", file=sys.stderr)
                    continue
                produce_with_retry(producer, msg, args.max_retries, errors)
            producer.flush()
            if errors:
                raise RuntimeError(errors[0])
            consumer.commit(asynchronous=False)
    finally:
        try:
            producer.flush()
        finally:
            consumer.close()


def main() -> None:
    parser = parse_args()
    args = parser.parse_args()
    print(
        f"source={args.source_bootstrap} target={args.target_bootstrap} "
        f"topics={args.topics} group={args.group_id}"
    )
    bridge(args)


if __name__ == "__main__":
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    main()
