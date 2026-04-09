# Kafka test-*-events Python bridge Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Build a Python CLI script that consumes `test-process-events`, `test-network-events`, `test-file-events` from external broker `168.107.49.180:9092-9094` and republishes them to local Docker Kafka `localhost:{19092,29092,39092}` on the same topic names with manual offset commits after successful produce.

**Architecture:** Single-process bridge using `confluent-kafka` with one consumer and one producer. Poll batches from source, produce to target, commit source offsets only after successful production. Graceful shutdown flushes producer and commits last processed offsets.

**Tech Stack:** Python 3, `confluent-kafka`.

---

### Task 1: Add bridge script

**Files:**
- Create: `scripts/python/kafka_bridge.py`

**Step 1: Scaffold CLI and config**

```python
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="Bridge test-* events between Kafka clusters")
    p.add_argument("--source-bootstrap", nargs="+", default=["168.107.49.180:9092", "168.107.49.180:9093", "168.107.49.180:9094"], help="Source Kafka bootstrap servers")
    p.add_argument("--target-bootstrap", nargs="+", default=["localhost:19092", "localhost:29092", "localhost:39092"], help="Target Kafka bootstrap servers")
    p.add_argument("--topics", nargs="+", default=["test-process-events", "test-network-events", "test-file-events"], help="Topics to bridge")
    p.add_argument("--group-id", default="bridge-test-events", help="Consumer group id")
    p.add_argument("--poll-timeout", type=float, default=1.0, help="Consumer poll timeout seconds")
    p.add_argument("--max-retries", type=int, default=1, help="Producer retry per record")
    return p


def main():
    args = parse_args().parse_args()
    # placeholder for wiring consumer/producer


if __name__ == "__main__":
    main()
```

**Step 2: Run lint/check (optional)**

Run: `python -m py_compile scripts/python/kafka_bridge.py`

Expected: no output.

### Task 2: Implement consumer-producer bridge logic

**Files:**
- Modify: `scripts/python/kafka_bridge.py`

**Step 1: Wire consumer/producer configs and creation**

```python
from confluent_kafka import Consumer, Producer, KafkaException

def build_consumer(args):
    return Consumer({
        "bootstrap.servers": ",".join(args.source_bootstrap),
        "group.id": args.group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

def build_producer(args):
    return Producer({"bootstrap.servers": ",".join(args.target_bootstrap)})
```

**Step 2: Main loop with poll → produce → commit**

```python
import signal
import sys
import time

should_run = True

def handle_signal(sig, frame):
    global should_run
    should_run = False

signal.signal(signal.SIGINT, handle_signal)
signal.signal(signal.SIGTERM, handle_signal)


def bridge(args):
    consumer = build_consumer(args)
    producer = build_producer(args)
    consumer.subscribe(args.topics)
    try:
        while should_run:
            msgs = consumer.consume(num_messages=100, timeout=args.poll_timeout)
            if not msgs:
                continue
            for m in msgs:
                if m.error():
                    print(f"consume error: {m.error()}", file=sys.stderr)
                    continue
                retries = 0
                while True:
                    err = producer.produce(m.topic(), key=m.key(), value=m.value(), headers=m.headers(), on_delivery=None)
                    producer.poll(0)
                    if err is None:
                        break
                    retries += 1
                    if retries > args.max_retries:
                        raise KafkaException(err)
                    time.sleep(0.1)
            producer.flush()
            consumer.commit(asynchronous=False)
    finally:
        try:
            producer.flush()
        finally:
            consumer.close()
```

**Step 3: Call bridge from main and print startup config**

```python
def main():
    args = parse_args().parse_args()
    print(f"source={args.source_bootstrap} target={args.target_bootstrap} topics={args.topics} group={args.group_id}")
    bridge(args)
```

**Step 4: Run basic syntax check**

Run: `python -m py_compile scripts/python/kafka_bridge.py`

Expected: no output.

### Task 3: Smoke test locally

**Prereq:** Local docker-compose stack up (brokers on 19092/29092/39092) and reachable source broker (or temporarily point source=target to self-test wiring).

**Step 1: Start bridge**

Run: `python scripts/python/kafka_bridge.py --source-bootstrap localhost:19092 --target-bootstrap localhost:19092 --topics test-process-events`

**Step 2: Produce test message**

Run: `docker compose exec -T kafka-1 bash -lc 'echo "{\"x\":1}" | kafka-console-producer --bootstrap-server kafka-1:9092 --topic test-process-events'`

**Step 3: Consume from target**

Run: `docker compose exec -T kafka-1 bash -lc 'kafka-console-consumer --bootstrap-server kafka-1:9092 --topic test-process-events --from-beginning --max-messages 1'`

Expected: message appears once.

### Task 4: Document usage

**Files:**
- Modify: `docs/plans/2026-03-04-kafka-python-bridge-design.md`

**Step 1: Append short usage snippet**

```markdown
### Usage (bridge)

```bash
python scripts/python/kafka_bridge.py \
  --source-bootstrap 168.107.49.180:9092 168.107.49.180:9093 168.107.49.180:9094 \
  --target-bootstrap localhost:19092 localhost:29092 localhost:39092 \
  --topics test-process-events test-network-events test-file-events
```
```

**Step 2: Run py_compile again after edits**

Run: `python -m py_compile scripts/python/kafka_bridge.py`

Expected: no output.

### Task 5: (Optional) Prepare requirements file

**Files:**
- Add: `pyproject.toml` / `uv.lock`

**Step 1: Pin dependency**

```text
confluent-kafka>=2.3.0
```

**Step 2: Install locally**

Run: `uv add confluent-kafka`
Run: `uv run python scripts/python/kafka_bridge.py`

Expected: install succeeds.
