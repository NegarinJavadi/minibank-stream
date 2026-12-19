"""Shared Kafka settings, structured logs, shutdown, and Prometheus metrics."""

import json
import os
import signal
import threading
from collections.abc import Iterable
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

RAW_TOPIC = "transactions"
ENRICHED_TOPIC = "transactions.enriched"
DLQ_TOPIC = "transactions.dlq"
STATE_TOPIC = "transactions.enrichment-state"
ALERTS_TOPIC = "alerts"

PROCESSED = Counter("minibank_processed", "Messages handled by outcome", ["service", "outcome"])
LATENCY = Histogram(
    "minibank_processing_seconds", "Service processing time", ["service"],
    buckets=(0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.1, 0.25, 1, 5, 30),
)
BATCH_SIZE = Histogram(
    "minibank_batch_size", "Messages per batch", ["service"],
    buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000),
)

_stop = threading.Event()


def running() -> bool:
    return not _stop.is_set()


def log(event: str, **fields: object) -> None:
    print(json.dumps({"time": datetime.now(UTC).isoformat(), "event": event, **fields}), flush=True)


def start_health(service: str) -> None:
    def stop(_signum, _frame):
        _stop.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/metrics":
                payload, content_type, status = generate_latest(), CONTENT_TYPE_LATEST, 200
            elif self.path == "/-/ready":
                payload, content_type, status = b"ready\n", "text/plain", 200 if running() else 503
            else:
                payload, content_type, status = b"not found\n", "text/plain", 404
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, _format, *_args):
            pass

    for outcome in ("processed", "error"):
        PROCESSED.labels(service, outcome)
    server = ThreadingHTTPServer(("0.0.0.0", int(os.getenv("METRICS_PORT", "8000"))), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log("service_started", service=service)


def consumer(group: str, *topics: str, **overrides) -> Consumer:
    config = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
        "group.id": group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        "allow.auto.create.topics": False,
    }
    client = Consumer({**config, **overrides})
    if topics:
        client.subscribe(list(topics))
    return client


def producer(**overrides) -> Producer:
    config = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    }
    return Producer({**config, **overrides})


def encode(value: dict | bytes) -> bytes:
    if isinstance(value, bytes):
        return value
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def decode(message: Message) -> dict:
    value = json.loads(message.value() or b"null")
    if not isinstance(value, dict):
        raise ValueError("JSON object required")
    return value


def send(
    client: Producer,
    topic: str,
    key: str | bytes,
    value: dict | bytes,
    headers: dict[str, str | bytes | None] | None = None,
) -> None:
    failures = []

    def delivery(error, _message):
        if error is not None:
            failures.append(error)

    client.produce(topic, key=key, value=encode(value), on_delivery=delivery, headers=headers)
    if client.flush(35):
        raise TimeoutError("Kafka did not acknowledge the message")
    if failures:
        raise KafkaException(failures[0])


def location(message: Message) -> tuple[str, int, int]:
    topic, partition, offset = message.topic(), message.partition(), message.offset()
    if topic is None or partition is None or offset is None:
        raise ValueError("Kafka message is missing its location")
    return topic, partition, offset


def kafka_trace(message: Message) -> str:
    return f"{message.topic()}:{message.partition()}:{message.offset()}"


def next_offsets(messages: Iterable[Message]) -> list[TopicPartition]:
    offsets: dict[tuple[str, int], int] = {}
    for message in messages:
        topic, partition, offset = location(message)
        key = (topic, partition)
        offsets[key] = max(offsets.get(key, 0), offset + 1)
    return [TopicPartition(topic, partition, offset) for (topic, partition), offset in offsets.items()]


def commit(client: Consumer, messages: list[Message]) -> None:
    if messages:
        for partition in client.commit(offsets=next_offsets(messages), asynchronous=False):
            if partition.error:
                raise KafkaException(partition.error)


def check_message(message: Message) -> None:
    error = message.error()
    if error is not None:
        raise KafkaException(error)


def eof(message: Message) -> bool:
    error = message.error()
    return error is not None and error.code() == KafkaError._PARTITION_EOF
