import os
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256

import psycopg
from confluent_kafka import Producer
from psycopg.rows import class_row
from psycopg.types.json import Jsonb

from minibank.categorization import fraud_score
from minibank.runtime import (
    ALERTS_TOPIC,
    BATCH_SIZE,
    ENRICHED_TOPIC,
    LATENCY,
    PROCESSED,
    check_message,
    commit,
    consumer,
    decode,
    kafka_trace,
    log,
    producer,
    running,
    send,
    start_health,
)
from minibank.warehouse import dsn

SERVICE = "fraud"
STATE_COLUMNS = "card_token, max_seen, finalized_through, activity_end, alert_id"


@dataclass(frozen=True)
class Settings:
    threshold: int = 5
    window_seconds: int = 60
    lateness_seconds: int = 15
    amount_threshold: float = 0.999

    def __post_init__(self) -> None:
        if self.threshold < 1 or self.window_seconds < 1 or self.lateness_seconds < 0:
            raise ValueError(
                "fraud threshold and window must be positive, lateness must be nonnegative"
            )
        if not 0 <= self.amount_threshold <= 1:
            raise ValueError("FRAUD_AMOUNT_THRESHOLD must be between 0 and 1")

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            threshold=int(os.environ.get("FRAUD_THRESHOLD", "5")),
            window_seconds=int(os.environ.get("FRAUD_WINDOW_SECONDS", "60")),
            lateness_seconds=int(os.environ.get("FRAUD_LATENESS_SECONDS", "15")),
            amount_threshold=float(os.environ.get("FRAUD_AMOUNT_THRESHOLD", "0.999")),
        )


@dataclass
class CardState:
    card_token: str
    max_seen: datetime | None
    finalized_through: datetime | None
    activity_end: datetime | None
    alert_id: str | None

    def is_late(self, occurred_at: datetime, settings: Settings) -> bool:
        event_watermark = (
            self.max_seen - timedelta(seconds=settings.lateness_seconds)
            if self.max_seen
            else occurred_at
        )
        return occurred_at < max(
            event_watermark, self.finalized_through or event_watermark
        )

    def begin_event(self, occurred_at: datetime, settings: Settings) -> None:
        window = timedelta(seconds=settings.window_seconds)
        if self.activity_end is None or occurred_at - self.activity_end > window:
            self.alert_id = None
        self.activity_end = occurred_at


def alert_id(rule: str, card_token: str, trx_id: str) -> str:
    return sha256(f"{rule}:{card_token}:{trx_id}".encode()).hexdigest()


def queue_alert(connection: psycopg.Connection, value: dict) -> None:
    connection.execute(
        "INSERT INTO fraud_alert_outbox (alert_id, payload) VALUES (%s, %s) ON CONFLICT DO NOTHING",
        (value["alert_id"], Jsonb(value)),
    )


def check_velocity(
    connection: psycopg.Connection,
    state: CardState,
    trx_id: str,
    occurred_at: datetime,
    settings: Settings,
) -> None:
    state.begin_event(occurred_at, settings)
    if state.alert_id is not None:
        return
    window_start = occurred_at - timedelta(seconds=settings.window_seconds)
    summary = connection.execute(
        """
        SELECT count(*), min(occurred_at), max(anomaly_score)
        FROM fraud_seen
        WHERE card_token = %s AND NOT pending AND occurred_at BETWEEN %s AND %s
        """,
        (state.card_token, window_start, occurred_at),
    ).fetchone()
    assert summary is not None
    count, first_occurred, score = summary
    if count <= settings.threshold:
        return
    state.alert_id = alert_id("velocity", state.card_token, trx_id)
    queue_alert(
        connection,
        {
            "alert_id": state.alert_id,
            "card_token": state.card_token,
            "rule": "velocity",
            "threshold": settings.threshold,
            "window_seconds": settings.window_seconds,
            "event_count": count,
            "window_start": first_occurred.astimezone(UTC).isoformat(),
            "window_end": occurred_at.astimezone(UTC).isoformat(),
            "amount_anomaly_score": score,
        },
    )


def finalize(
    connection: psycopg.Connection,
    state: CardState,
    watermark: datetime,
    settings: Settings,
) -> None:
    pending = connection.execute(
        """
        SELECT trx_id, occurred_at
        FROM fraud_seen
        WHERE card_token = %s AND pending AND occurred_at <= %s
        ORDER BY occurred_at, trx_id
        """,
        (state.card_token, watermark),
    )
    for trx_id, occurred_at in pending:
        connection.execute(
            "UPDATE fraud_seen SET pending = false WHERE trx_id = %s", (trx_id,)
        )
        check_velocity(connection, state, trx_id, occurred_at, settings)
    connection.execute(
        """
        UPDATE fraud_card_state
        SET finalized_through = %s, activity_end = %s, alert_id = %s
        WHERE card_token = %s
        """,
        (watermark, state.activity_end, state.alert_id, state.card_token),
    )


def record_event(
    connection: psycopg.Connection, event: dict, settings: Settings
) -> str:
    if event["status"] != "APPROVED":
        return "ignored"
    card_token = event["card_token"]
    trx_id = event["trx_id"]
    occurred_at = datetime.fromisoformat(event["occurred_at"])
    with connection.transaction():
        connection.execute(
            "INSERT INTO fraud_card_state (card_token) VALUES (%s) ON CONFLICT DO NOTHING",
            (card_token,),
        )
        with connection.cursor(row_factory=class_row(CardState)) as cursor:
            state = cursor.execute(
                f"SELECT {STATE_COLUMNS} FROM fraud_card_state WHERE card_token = %s FOR UPDATE",
                (card_token,),
            ).fetchone()
        assert state is not None
        if state.is_late(occurred_at, settings):
            return "late"
        inserted = connection.execute(
            """
            INSERT INTO fraud_seen (trx_id, card_token, occurred_at)
            VALUES (%s, %s, %s) ON CONFLICT DO NOTHING
            """,
            (trx_id, card_token, occurred_at),
        ).rowcount
        if not inserted:
            return "duplicate"
        score = float(fraud_score(event["amount"]))
        connection.execute(
            "UPDATE fraud_seen SET anomaly_score = %s WHERE trx_id = %s",
            (score, trx_id),
        )
        if score >= settings.amount_threshold:
            queue_alert(
                connection,
                {
                    "alert_id": alert_id("amount_anomaly", card_token, trx_id),
                    "card_token": card_token,
                    "rule": "amount_anomaly",
                    "trx_id": trx_id,
                    "occurred_at": occurred_at.astimezone(UTC).isoformat(),
                    "threshold": settings.amount_threshold,
                    "amount_anomaly_score": score,
                },
            )
        max_seen = max(state.max_seen or occurred_at, occurred_at)
        connection.execute(
            "UPDATE fraud_card_state SET max_seen = %s, last_arrival_at = clock_timestamp() WHERE card_token = %s",
            (max_seen, card_token),
        )
        watermark = max_seen - timedelta(seconds=settings.lateness_seconds)
        finalize(
            connection,
            state,
            max(state.finalized_through or watermark, watermark),
            settings,
        )
    return "processed"


def finalize_idle(connection: psycopg.Connection, settings: Settings) -> None:
    with (
        connection.transaction(),
        connection.cursor(row_factory=class_row(CardState)) as cursor,
    ):
        rows = cursor.execute(
            f"""
            SELECT {STATE_COLUMNS}
            FROM fraud_card_state
            WHERE (finalized_through IS NULL OR finalized_through < max_seen)
              AND last_arrival_at <= now() - %s
            ORDER BY card_token
            LIMIT 100
            FOR UPDATE SKIP LOCKED
            """,
            (timedelta(seconds=settings.lateness_seconds),),
        ).fetchall()
        for state in rows:
            if state.max_seen is not None:
                finalize(connection, state, state.max_seen, settings)


def drain_outbox(connection: psycopg.Connection, publisher: Producer) -> None:
    for _ in range(100):
        with connection.transaction():
            row = connection.execute(
                """
                SELECT alert_id, payload
                FROM fraud_alert_outbox
                WHERE published_at IS NULL
                ORDER BY created_at, alert_id
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """
            ).fetchone()
            if row is None:
                return
            key, payload = row
            send(publisher, ALERTS_TOPIC, key, payload)
            connection.execute(
                "UPDATE fraud_alert_outbox SET published_at = clock_timestamp() WHERE alert_id = %s",
                (key,),
            )
        PROCESSED.labels(SERVICE, "alert").inc()
        log("fraud_alert_published", trace_id=key, rule=payload["rule"])


def run() -> None:
    settings = Settings.from_env()
    publisher = producer()
    kafka = consumer("minibank-fraud", ENRICHED_TOPIC)
    try:
        with psycopg.connect(dsn(), autocommit=True) as connection:
            start_health(SERVICE)
            while running():
                messages = kafka.consume(num_messages=100, timeout=1.0)
                try:
                    with LATENCY.labels(SERVICE).time():
                        for message in messages:
                            check_message(message)
                            outcome = record_event(
                                connection, decode(message), settings
                            )
                            PROCESSED.labels(SERVICE, outcome).inc()
                        if messages:
                            commit(kafka, messages)
                            BATCH_SIZE.labels(SERVICE).observe(len(messages))
                        finalize_idle(connection, settings)
                        drain_outbox(connection, publisher)
                except Exception as error:  # noqa: BLE001 - Log the type without record contents.
                    PROCESSED.labels(SERVICE, "error").inc()
                    log(
                        "fraud_processing_failed",
                        trace_id=kafka_trace(messages[0]) if messages else None,
                        error_type=type(error).__name__,
                    )
                    raise RuntimeError(
                        "fraud processing failed, restart will resume durable work"
                    ) from None
    finally:
        kafka.close()
