"""Create synthetic purchases, duplicates, reversals, late events, and poison input."""

import hashlib
import random
import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

from confluent_kafka import KafkaException

from minibank.runtime import RAW_TOPIC, encode, log, producer

MERCHANTS = (
    ("market", "Fresh Market", "5411"),
    ("cafe", "کافه ياس", "5812"),
    ("fuel", "City Fuel", "5541"),
    ("online", "Parcel Books", "5942"),
    ("pharmacy", "Well Pharmacy", "5912"),
)
RUN_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,31}")
POISON = b'{"missing_end":'


@dataclass(frozen=True)
class Record:
    key: str
    value: dict | bytes


def make_records(
    count: int,
    duplicate_rate: float,
    late_rate: float,
    poison_rate: float,
    reversal_rate: float,
    burst_size: int,
    seed: int | None,
    run_id: str,
    now: datetime | None = None,
):
    rng = random.Random(seed)
    time_origin = now or datetime.now(UTC)
    latest: dict[str, Any] | None = None

    def fake_card(prefix: int) -> str:
        value = hashlib.sha256(f"{run_id}:{rng.getrandbits(64)}".encode()).hexdigest()[:16]
        return f"{prefix}{int(value, 16) % 10**15:015d}"

    burst_pan = fake_card(9)
    for i in range(count):
        burst = i < burst_size
        draw = rng.random()
        if not burst and draw < poison_rate:
            yield Record("acct-001", POISON)
            continue
        if not burst and latest and draw < poison_rate + duplicate_rate:
            yield Record(latest["account_id"], dict(latest))
            continue
        if not burst and latest and draw < poison_rate + duplicate_rate + reversal_rate:
            reversed_event = {**latest, "status": "REVERSED", "revision": 2}
            yield Record(latest["account_id"], reversed_event)
            continue
        account = "acct-001" if burst else f"acct-{rng.randint(1, 12):03d}"
        merchant, name, mcc = MERCHANTS[1] if burst else rng.choice(MERCHANTS)
        event_time = time_origin + timedelta(milliseconds=i * 10)
        if not burst and rng.random() < late_rate:
            event_time -= timedelta(seconds=rng.randrange(1, 121))
        latest = {
            "trx_id": f"{run_id}-t{i:08d}",
            "account_id": account,
            "merchant_id": merchant,
            "merchant_name": name,
            "amount": f"{rng.randint(1, 500)}.{rng.randrange(100):02d}",
            "currency": "USD",
            "occurred_at": event_time.isoformat(),
            "status": "APPROVED",
            "revision": 1,
            "card_pan": burst_pan if burst else fake_card(8),
            "mcc": None if i % 3 == 0 else mcc,
        }
        yield Record(account, dict(latest))


def run(
    count: int = 1000,
    rate: float = 0,
    duplicate_rate: float = 0.02,
    late_rate: float = 0.05,
    poison_rate: float = 0.01,
    reversal_rate: float = 0.02,
    burst_size: int = 0,
    seed: int | None = None,
    run_id: str | None = None,
) -> dict:
    run_id = run_id or uuid4().hex[:12]
    if not RUN_ID.fullmatch(run_id) or not 0 <= burst_size <= count or rate < 0:
        raise ValueError("Use a lowercase run ID, a nonnegative rate, and a burst no larger than count")
    probabilities = (duplicate_rate, late_rate, poison_rate, reversal_rate)
    if not all(0 <= value <= 1 for value in probabilities) or sum(
        (duplicate_rate, poison_rate, reversal_rate)
    ) > 1:
        raise ValueError("Rates must be within [0, 1]. Duplicate, poison and reversal rates must sum to at most 1.")
    client = producer()
    errors = []
    offsets: dict[int, tuple[int, int]] = {}

    def delivered(error, message):
        if error is not None:
            errors.append(error)
            return
        partition, offset = message.partition(), message.offset()
        low, high = offsets.get(partition, (offset, offset))
        offsets[partition] = (min(low, offset), max(high, offset))

    start = time.monotonic()
    for i, record in enumerate(make_records(
        count, duplicate_rate, late_rate, poison_rate, reversal_rate, burst_size, seed, run_id
    )):
        if rate:
            time.sleep(max(0, start + i / rate - time.monotonic()))
        while True:
            try:
                client.produce(
                    RAW_TOPIC, key=record.key, value=encode(record.value), on_delivery=delivered,
                    headers={"minibank-run-id": run_id},
                )
                break
            except BufferError:
                client.poll(0.25)
        client.poll(0)
    if client.flush(35):
        raise TimeoutError("Kafka did not acknowledge all generated messages")
    if errors:
        raise KafkaException(errors[0])
    elapsed = time.monotonic() - start
    summary = {"run_id": run_id, "messages": count, "seconds": round(elapsed, 3), "offsets": offsets}
    log("generation_complete", **summary)
    return summary
