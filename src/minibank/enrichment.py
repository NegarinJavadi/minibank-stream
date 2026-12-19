"""Validate and enrich raw input within a Kafka transaction."""

import hashlib
import hmac
import os
import re
import time
import unicodedata
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Literal

from confluent_kafka import KafkaException, TopicPartition
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, field_validator

from minibank.categorization import categorize
from minibank.runtime import (
    BATCH_SIZE,
    DLQ_TOPIC,
    ENRICHED_TOPIC,
    LATENCY,
    PROCESSED,
    RAW_TOPIC,
    STATE_TOPIC,
    check_message,
    consumer,
    decode,
    encode,
    eof,
    kafka_trace,
    location,
    log,
    next_offsets,
    producer,
    running,
    start_health,
)

SERVICE = "enricher"
GROUP = "minibank-enricher"
SAFE_ID = r"^[A-Za-z0-9][A-Za-z0-9._-]{0,95}$"
LETTERS = str.maketrans({"ي": "ی", "ى": "ی", "ك": "ک"})
NUMBER_SEQUENCE = re.compile(r"(?<!\d)(?:\d[ -]?){12,19}(?!\d)")
Identifier = Annotated[str, Field(pattern=SAFE_ID)]


class Transaction(BaseModel):
    model_config = ConfigDict(extra="forbid")

    trx_id: Identifier
    account_id: Identifier
    merchant_id: Identifier
    merchant_name: str = Field(min_length=1, max_length=160)
    amount: Decimal = Field(gt=0, max_digits=16, decimal_places=2, allow_inf_nan=False)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    occurred_at: AwareDatetime
    status: Literal["APPROVED", "REVERSED"]
    revision: int = Field(strict=True, ge=1, le=2_147_483_647)
    card_pan: str = Field(pattern=r"^[0-9]{16}$")
    mcc: str | None = Field(default=None, pattern=r"^[0-9]{4}$")

    @field_validator("merchant_name")
    @classmethod
    def normalize_name(cls, name: str) -> str:
        value = " ".join(unicodedata.normalize("NFKC", name).translate(LETTERS).split())
        if not value:
            raise ValueError("merchant name is empty")
        return NUMBER_SEQUENCE.sub("[redacted]", value)


def source_pos(message) -> dict:
    topic, partition, offset = location(message)
    return {"topic": topic, "partition": partition, "offset": offset}


def dlq_record(position: dict, reason: str) -> dict:
    return {"source_pos": position, "reason": reason, "failed_at": datetime.now(UTC).isoformat()}


def enrich(event: Transaction, position: dict, token_key: bytes) -> dict:
    public = event.model_dump(mode="json", exclude={"card_pan"})
    category, category_source, model_version = categorize(event.merchant_name, event.mcc)
    return {
        **public,
        "amount": format(event.amount, ".2f"),
        "occurred_at": event.occurred_at.astimezone(UTC).isoformat(),
        "pan_last4": event.card_pan[-4:],
        "card_token": hmac.new(token_key, event.card_pan.encode(), hashlib.sha256).hexdigest(),
        "category": category,
        "category_source": category_source,
        "model_version": model_version,
        "source_pos": position,
    }


def restore_state() -> dict[str, int]:
    client = consumer(f"{GROUP}-state", **{"enable.partition.eof": True})
    deadline = time.monotonic() + 60
    state: dict[str, int] = {}
    try:
        metadata = client.list_topics(STATE_TOPIC, timeout=10).topics[STATE_TOPIC]
        if metadata.error:
            raise KafkaException(metadata.error)
        targets = {
            partition: client.get_watermark_offsets(TopicPartition(STATE_TOPIC, partition), timeout=10)
            for partition in metadata.partitions
        }
        remaining = {partition for partition, (low, high) in targets.items() if low < high}
        if not remaining:
            return state
        client.assign([TopicPartition(STATE_TOPIC, p, targets[p][0]) for p in remaining])
        while remaining:
            if time.monotonic() >= deadline:
                raise TimeoutError("Timed out restoring enrichment revision state")
            message = client.poll(1)
            if message is None:
                continue
            _, partition, offset = location(message)
            end = targets[partition][1]
            if eof(message):
                if offset >= end:
                    remaining.discard(partition)
                continue
            check_message(message)
            if offset < end:
                item = decode(message)
                state[item["trx_id"]] = item["revision"]
            if offset >= end - 1:
                remaining.discard(partition)
        return state
    finally:
        client.close()


def process_batch(reader, writer, messages, state: dict[str, int], token_key: bytes) -> None:
    revisions: dict[str, int] = {}
    outcomes: dict[str, int] = {}
    errors = []

    def delivery(error, _message):
        if error is not None:
            errors.append(error)

    def publish(topic, key, value):
        writer.produce(topic, key=key, value=encode(value), on_delivery=delivery)

    writer.begin_transaction()
    try:
        for message in messages:
            check_message(message)
            position = source_pos(message)
            with LATENCY.labels(SERVICE).time():
                reason: str | None = None
                try:
                    event = Transaction.model_validate(decode(message))
                    if message.key() != event.account_id.encode():
                        raise ValueError("raw key must match account ID")
                except ValidationError:
                    reason = "invalid_schema"
                except (ValueError, UnicodeError):
                    reason = "invalid_json_or_key"
                if reason:
                    key = f"{position['topic']}:{position['partition']}:{position['offset']}"
                    publish(DLQ_TOPIC, key, dlq_record(position, reason))
                    outcome = "dlq"
                elif event.revision <= revisions.get(event.trx_id, state.get(event.trx_id, 0)):
                    outcome = "duplicate"
                else:
                    publish(ENRICHED_TOPIC, event.trx_id, enrich(event, position, token_key))
                    publish(STATE_TOPIC, event.trx_id, {"trx_id": event.trx_id, "revision": event.revision})
                    revisions[event.trx_id] = event.revision
                    outcome = "processed"
                outcomes[outcome] = outcomes.get(outcome, 0) + 1
        if writer.flush(35):
            raise TimeoutError("Timed out flushing enrichment records")
        if errors:
            raise KafkaException(errors[0])
        writer.send_offsets_to_transaction(next_offsets(messages), reader.consumer_group_metadata(), 20)
    except Exception:
        writer.abort_transaction(20)
        raise
    deadline = time.monotonic() + 35
    while True:
        try:
            writer.commit_transaction(10)
            break
        except KafkaException as error:
            kafka_error = error.args[0]
            if kafka_error.txn_requires_abort():
                writer.abort_transaction(20)
                raise
            if not kafka_error.retriable() or time.monotonic() >= deadline:
                raise
    state.update(revisions)
    BATCH_SIZE.labels(SERVICE).observe(len(messages))
    for outcome, count in outcomes.items():
        PROCESSED.labels(SERVICE, outcome).inc(count)
    log("enrichment_batch_committed", trace_id=kafka_trace(messages[0]), outcomes=outcomes)


def run() -> None:
    key = os.getenv("CARD_TOKEN_KEY", "minibank-synthetic-data-only").encode()
    writer = producer(**{"transactional.id": "minibank-enricher-v1", "transaction.timeout.ms": 90000})
    writer.init_transactions(60)
    state = restore_state()
    reader = consumer(GROUP, RAW_TOPIC)
    try:
        start_health(SERVICE)
        log("revision_state_restored", keys=len(state))
        while running():
            messages = reader.consume(100, 1)
            if messages:
                try:
                    process_batch(reader, writer, messages, state, key)
                except Exception:
                    PROCESSED.labels(SERVICE, "error").inc()
                    log("enrichment_batch_failed", trace_id=kafka_trace(messages[0]), size=len(messages))
                    raise
    finally:
        reader.close()
