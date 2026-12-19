"""Replay, verification, benchmarks, drift checks, and the Compose demo."""

import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

import psycopg
from confluent_kafka import KafkaException, Message, TopicPartition
from prometheus_client import Gauge
from pydantic import ValidationError

from minibank.categorization import band, load_model, proportions, psi
from minibank.enrichment import Transaction
from minibank.generator import RUN_ID
from minibank.generator import run as generate
from minibank.runtime import (
    ALERTS_TOPIC,
    DLQ_TOPIC,
    ENRICHED_TOPIC,
    LATENCY,
    PROCESSED,
    RAW_TOPIC,
    check_message,
    consumer,
    decode,
    eof,
    location,
    log,
    producer,
    running,
    send,
    start_health,
)
from minibank.warehouse import dsn, migrate

DRIFT_PSI = Gauge("minibank_drift_psi", "Population stability index", ["feature"])
DRIFT_DETECTED = Gauge("minibank_drift_detected", "Drift threshold exceeded")


def snapshot(topic: str, timeout: float = 25):
    """Read retained committed messages up to the watermarks observed at startup."""
    client = consumer(f"minibank-inspect-{uuid4().hex}", **{"enable.partition.eof": True})
    deadline = time.monotonic() + timeout
    try:
        topic_metadata = client.list_topics(topic, timeout=5).topics[topic]
        if topic_metadata.error:
            raise KafkaException(topic_metadata.error)
        targets = {
            partition: client.get_watermark_offsets(TopicPartition(topic, partition), timeout=5)
            for partition in topic_metadata.partitions
        }
        remaining = {partition for partition, (low, high) in targets.items() if low < high}
        if not remaining:
            return
        client.assign([TopicPartition(topic, part, targets[part][0]) for part in remaining])
        while remaining:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Timed out reading Kafka snapshot for {topic}")
            message = client.poll(0.5)
            if message is None:
                continue
            _, partition, offset = location(message)
            if partition not in remaining:
                continue
            end = targets[partition][1]
            if eof(message):
                if offset >= end:
                    remaining.discard(partition)
                continue
            check_message(message)
            if offset < end:
                yield message
            if offset >= end - 1:
                remaining.discard(partition)
    finally:
        client.close()


def offset_record(partition: int, offset: int) -> Message:
    client = consumer("minibank-replay", **{"enable.partition.eof": True, "auto.offset.reset": "error"})
    deadline = time.monotonic() + 15
    try:
        client.assign([TopicPartition(RAW_TOPIC, partition, offset)])
        while time.monotonic() < deadline:
            message = client.poll(0.5)
            if message is None:
                continue
            if eof(message):
                break
            check_message(message)
            if message.offset() == offset:
                return message
            break
    finally:
        client.close()
    raise ValueError(f"No retained raw record at partition {partition}, offset {offset}")


def replay(partition: int, offset: int, replacement: Path | None) -> None:
    data = None
    if replacement is not None:
        try:
            data = replacement.read_bytes()
        except IsADirectoryError:
            raise ValueError(f"{replacement} is a directory. Pass a JSON file to --replacement.") from None
        except OSError as error:
            raise ValueError(f"Cannot read replacement file {replacement}. {error.strerror}.") from None
    original = offset_record(partition, offset)
    try:
        event = Transaction.model_validate_json(data if data is not None else (original.value() or b"null"))
        if replacement is None and original.key() != event.account_id.encode():
            raise ValueError("Original key does not match the account ID")
    except (ValueError, ValidationError):
        raise ValueError("Supply --replacement with a valid synthetic transaction JSON file") from None
    run_id = dict(original.headers() or []).get("minibank-run-id")
    send(
        producer(), RAW_TOPIC, event.account_id, event.model_dump(mode="json"),
        headers={"minibank-run-id": run_id} if run_id is not None else None,
    )
    log("raw_record_replayed", partition=partition, offset=offset, corrected=replacement is not None)


def verify(run_id: str) -> dict:
    if not RUN_ID.fullmatch(run_id):
        raise ValueError("Invalid run ID")
    revisions: dict[str, int] = {}
    expected: set[tuple[str, int]] = set()
    bad: set[tuple[int, int]] = set()
    raw_count = 0
    for message in snapshot(RAW_TOPIC):
        headers = dict(message.headers() or [])
        if headers.get("minibank-run-id") != run_id.encode():
            continue
        raw_count += 1
        try:
            event = Transaction.model_validate(decode(message))
            if message.key() != event.account_id.encode():
                raise ValueError("key mismatch")
        except (ValueError, ValidationError):
            _, partition, offset = location(message)
            bad.add((partition, offset))
            continue
        if event.revision > revisions.get(event.trx_id, 0):
            expected.add((event.trx_id, event.revision))
            revisions[event.trx_id] = event.revision
    if not raw_count:
        raise ValueError(f"No retained generator records for run {run_id}")

    enriched = []
    exposed_pan = False
    for message in snapshot(ENRICHED_TOPIC):
        value = decode(message)
        if value["trx_id"].startswith(f"{run_id}-t"):
            enriched.append((value["trx_id"], value["revision"]))
            exposed_pan |= "card_pan" in value

    dead_letters = []
    for message in snapshot(DLQ_TOPIC):
        pointer = decode(message)["source_pos"]
        key = (pointer["partition"], pointer["offset"])
        if pointer["topic"] == RAW_TOPIC and key in bad:
            dead_letters.append(key)

    with psycopg.connect(dsn()) as connection:
        facts: dict[str, int] = dict(connection.execute(
            "SELECT trx_id, revision FROM fact_transaction WHERE starts_with(trx_id, %s)", (f"{run_id}-t",)
        ))
    return {
        "run_id": run_id,
        "raw": raw_count,
        "expected_enriched": len(expected),
        "enriched": len(enriched),
        "expected_dlq": len(bad),
        "dlq": len(dead_letters),
        "warehouse_facts": len(facts),
        "ok": (
            set(enriched) == expected
            and len(enriched) == len(expected)
            and set(dead_letters) == bad
            and len(dead_letters) == len(bad)
            and revisions == facts
            and not exposed_pan
        ),
    }


def checksum() -> dict:
    with psycopg.connect(dsn()) as connection:
        row = connection.execute("""
            SELECT count(*), md5(COALESCE(string_agg(to_jsonb(f)::text, '' ORDER BY trx_id), ''))
            FROM fact_transaction AS f
        """).fetchone()
    assert row is not None
    return {"facts": row[0], "checksum": row[1]}


def source_dsn() -> str:
    return os.environ.get("SOURCE_DSN", "postgresql://minibank:minibank@source-db:5432/bank")


def search_document(trx_id: str, query: str) -> bool:
    url = os.environ.get("ELASTICSEARCH_URL", "http://elasticsearch:9200").rstrip("/")
    body = {"query": {"bool": {"must": [
        {"ids": {"values": [trx_id]}}, {"match": {"merchant_name": query}},
    ]}}}
    request = Request(f"{url}/transactions.enriched/_search", json.dumps(body).encode(), {
        "Content-Type": "application/json",
    })
    try:
        with urlopen(request, timeout=4) as response:
            result = json.load(response)
    except HTTPError as error:
        if error.code == 404:
            return False
        raise
    except (TimeoutError, URLError):
        return False
    return bool(result["hits"]["hits"])


def demo(timeout: int, *, full_stack: bool = True, check_workers: Callable[[], None] | None = None) -> dict:
    run_id = uuid4().hex[:12]
    tier = f"demo-{run_id}"
    if full_stack:
        with psycopg.connect(source_dsn()) as connection:
            connection.execute(
                "UPDATE accounts SET tier=%s, updated_at=now() WHERE account_id='acct-001'", (tier,)
            )
    started = time.monotonic()
    generated = generate(
        count=80, duplicate_rate=0.15, late_rate=0.25, poison_rate=0.14,
        reversal_rate=0.15, burst_size=8, seed=2026, run_id=run_id,
    )
    trx_id = f"{run_id}-t00000000"
    deadline = started + timeout
    result: dict = {}
    while time.monotonic() < deadline:
        if check_workers:
            check_workers()
        connector_checks = {}
        with psycopg.connect(dsn()) as connection:
            if full_stack:
                connector_checks["account_cdc"] = bool(connection.execute(
                    "SELECT 1 FROM dim_account WHERE account_id='acct-001' AND tier=%s", (tier,)
                ).fetchone())
            fraud = connection.execute("""
                SELECT count(*) FROM fraud_alert_outbox AS o
                JOIN fact_transaction AS f ON f.card_token = o.payload->>'card_token'
                WHERE f.trx_id=%s AND o.payload->>'rule'='velocity' AND o.published_at IS NOT NULL
            """, (trx_id,)).fetchone()
        if full_stack:
            connector_checks["search_both_spellings"] = (
                search_document(trx_id, "کافه ياس") and search_document(trx_id, "کافه یاس")
            )
        result = verify(run_id)
        result.update(connector_checks)
        result["velocity_alerts"] = fraud[0] if fraud else 0
        if result["ok"] and all(connector_checks.values()) and result["velocity_alerts"] == 1:
            published = [item for item in alerts(run_id) if item["rule"] == "velocity"]
            if len(published) != 1:
                time.sleep(2)
                continue
            result["demo_seconds"] = round(time.monotonic() - started, 3)
            result["producer_messages_per_second"] = round(
                generated["messages"] / max(generated["seconds"], 0.001), 2
            )
            return result
        time.sleep(2)
    raise RuntimeError(f"Demo verification timed out. Last observed results were {json.dumps(result)}")


def core_demo(timeout: int) -> dict:
    """Run the Python workers locally against the Compose Kafka and warehouse services."""
    migrate()
    workers: dict[str, subprocess.Popen] = {}

    def check_workers() -> None:
        for service, process in workers.items():
            if process.poll() is not None:
                raise RuntimeError(f"The local {service} worker exited with status {process.returncode}")

    try:
        for service in ("enricher", "warehouse", "fraud"):
            workers[service] = subprocess.Popen(
                [sys.executable, "-m", "minibank", service],
                env={**os.environ, "METRICS_PORT": "0"},
            )
        return demo(timeout, full_stack=False, check_workers=check_workers)
    finally:
        for process in workers.values():
            if process.poll() is None:
                process.terminate()
        for process in workers.values():
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def drift(hours: float, threshold: float, simulate_shift: bool) -> dict:
    if simulate_shift:
        rows = [(1000, "other")] * 100
    else:
        with psycopg.connect(dsn()) as connection:
            rows = connection.execute("""
                SELECT amount, category FROM fact_transaction
                WHERE occurred_at >= now() - (%s * interval '1 hour')
            """, (hours,)).fetchall()
    if not rows:
        return {"rows": 0, "threshold": threshold, "drift": False}
    baseline = load_model()["baseline"]
    values = {
        "amount": psi(baseline["amount"], proportions(band(float(amount)) for amount, _ in rows)),
        "category": psi(baseline["category"], proportions(category for _, category in rows)),
    }
    for feature, value in values.items():
        DRIFT_PSI.labels(feature).set(value)
    triggered = len(rows) >= 30 and max(values.values()) > threshold
    DRIFT_DETECTED.set(int(triggered))
    return {"rows": len(rows), "threshold": threshold, "drift": triggered, "psi": values}


def schedule_drift(hours: float, threshold: float, interval_hours: float) -> None:
    start_health("drift")
    while running():
        try:
            with LATENCY.labels("drift").time():
                report = drift(hours, threshold, False)
            PROCESSED.labels("drift", "processed").inc()
            log("drift_check", **report)
        except psycopg.Error as error:
            PROCESSED.labels("drift", "error").inc()
            log("drift_check_failed", error_type=type(error).__name__)
        next_run = time.monotonic() + interval_hours * 3600
        while running() and time.monotonic() < next_run:
            time.sleep(min(1, max(0, next_run - time.monotonic())))


def alerts(run_id: str) -> list[dict]:
    with psycopg.connect(dsn()) as connection:
        tokens = {row[0] for row in connection.execute(
            "SELECT DISTINCT card_token FROM fact_transaction WHERE starts_with(trx_id, %s)", (f"{run_id}-t",)
        )}
    found: dict[str, dict] = {}
    for message in snapshot(ALERTS_TOPIC):
        value = decode(message)
        if value["card_token"] in tokens:
            found[value["alert_id"]] = value
    return list(found.values())
