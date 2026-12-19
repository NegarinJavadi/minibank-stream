import os
from pathlib import Path

import psycopg
from alembic import command
from alembic.config import Config
from psycopg.types.json import Jsonb
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from minibank.runtime import (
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
    running,
    start_health,
)

SERVICE = "warehouse"
BATCH_LIMIT = 500
BATCH_SECONDS = 1.0
DEFAULT_DSN = "postgresql://minibank:minibank@warehouse-db:5432/warehouse"

LOCK_FACT_IDS = """
SELECT pg_advisory_xact_lock(lock_id)
FROM (
    SELECT DISTINCT hashtextextended(trx_id, 82410) AS lock_id
    FROM unnest(%s::text[]) AS ids(trx_id)
    ORDER BY lock_id
) AS locks
"""

NEWER_FACT_IDS = """
SELECT batch.trx_id
FROM jsonb_to_recordset(%s) AS batch(trx_id text, revision integer)
LEFT JOIN fact_transaction AS stored ON stored.trx_id = batch.trx_id
WHERE stored.trx_id IS NULL OR batch.revision > stored.revision
"""

ACCOUNT_INSERT = """
INSERT INTO dim_account (account_id)
SELECT DISTINCT account_id
FROM jsonb_to_recordset(%s) AS batch(account_id text)
ORDER BY account_id
ON CONFLICT (account_id) DO NOTHING
"""

MERCHANT_INSERT = """
INSERT INTO dim_merchant (merchant_id, merchant_name)
SELECT DISTINCT ON (merchant_id) merchant_id, merchant_name
FROM jsonb_to_recordset(%s) AS batch(merchant_id text, merchant_name text)
ORDER BY merchant_id, merchant_name
ON CONFLICT (merchant_id) DO NOTHING
"""

FACT_UPSERT = """
INSERT INTO fact_transaction (
    trx_id, account_id, merchant_id, amount, currency, occurred_at, status, revision,
    card_token, pan_last4, mcc, category, category_source, model_version,
    source_topic, source_partition, source_pos
)
SELECT
    trx_id, account_id, merchant_id, amount, currency, occurred_at, status, revision,
    card_token, pan_last4, mcc, category, category_source, model_version,
    source_pos->>'topic', (source_pos->>'partition')::integer,
    (source_pos->>'offset')::bigint
FROM jsonb_to_recordset(%s) AS batch(
    trx_id text, account_id text, merchant_id text, amount numeric(18, 2),
    currency varchar(3), occurred_at timestamptz, status text, revision integer,
    card_token text, pan_last4 varchar(4), mcc text, category text, category_source text,
    model_version text, source_pos jsonb
)
ORDER BY trx_id
ON CONFLICT (trx_id) DO UPDATE SET
    account_id = EXCLUDED.account_id,
    merchant_id = EXCLUDED.merchant_id,
    amount = EXCLUDED.amount,
    currency = EXCLUDED.currency,
    occurred_at = EXCLUDED.occurred_at,
    status = EXCLUDED.status,
    revision = EXCLUDED.revision,
    card_token = EXCLUDED.card_token,
    pan_last4 = EXCLUDED.pan_last4,
    mcc = EXCLUDED.mcc,
    category = EXCLUDED.category,
    category_source = EXCLUDED.category_source,
    model_version = EXCLUDED.model_version,
    source_topic = EXCLUDED.source_topic,
    source_partition = EXCLUDED.source_partition,
    source_pos = EXCLUDED.source_pos
WHERE EXCLUDED.revision > fact_transaction.revision
"""


def dsn() -> str:
    return os.environ.get("WAREHOUSE_DSN", DEFAULT_DSN)


def migrate() -> None:
    engine = create_engine(make_url(dsn()).set(drivername="postgresql+psycopg"))
    config = Config()
    config.set_main_option("script_location", str(Path(__file__).with_name("migrations")))
    try:
        with engine.begin() as connection:
            connection.execute(text("SELECT pg_advisory_xact_lock(82410, 10)"))
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
    finally:
        engine.dispose()
    log("warehouse_migrated")


def latest_revisions(events: list[dict]) -> list[dict]:
    latest: dict[str, dict] = {}
    for event in events:
        trx_id = event["trx_id"]
        current = latest.get(trx_id)
        if current is None or event["revision"] > current["revision"]:
            latest[trx_id] = event
    return list(latest.values())


def load_batch(connection: psycopg.Connection, events: list[dict]) -> int:
    candidates = latest_revisions(events)
    if not candidates:
        return 0
    with connection.transaction():
        # Serialize overlapping batches before comparing revisions, including facts
        # whose primary key does not exist yet. Stale rows cannot add dimensions.
        connection.execute(LOCK_FACT_IDS, ([event["trx_id"] for event in candidates],))
        accepted = {row[0] for row in connection.execute(NEWER_FACT_IDS, (Jsonb(candidates),))}
        if not accepted:
            return 0
        payload = Jsonb([event for event in candidates if event["trx_id"] in accepted])
        connection.execute(ACCOUNT_INSERT, (payload,))
        connection.execute(MERCHANT_INSERT, (payload,))
        return connection.execute(FACT_UPSERT, (payload,)).rowcount


def run() -> None:
    kafka = consumer("minibank-warehouse", ENRICHED_TOPIC)
    try:
        with psycopg.connect(dsn(), autocommit=True) as connection:
            start_health(SERVICE)
            while running():
                messages = kafka.consume(num_messages=BATCH_LIMIT, timeout=BATCH_SECONDS)
                if not messages:
                    continue
                with LATENCY.labels(SERVICE).time():
                    try:
                        for message in messages:
                            check_message(message)
                        changed = load_batch(connection, [decode(message) for message in messages])
                        commit(kafka, messages)
                    except Exception as error:  # noqa: BLE001 - Log the type without record contents.
                        PROCESSED.labels(SERVICE, "error").inc()
                        log("warehouse_batch_failed", trace_id=kafka_trace(messages[0]), error_type=type(error).__name__)
                        raise RuntimeError(
                            "warehouse batch failed before successful offset commit"
                        ) from None
                BATCH_SIZE.labels(SERVICE).observe(len(messages))
                PROCESSED.labels(SERVICE, "processed").inc(len(messages))
                log("warehouse_batch_loaded", trace_id=kafka_trace(messages[0]), received=len(messages), changed=changed)
    finally:
        kafka.close()
