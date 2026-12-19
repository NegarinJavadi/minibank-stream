from datetime import datetime

import psycopg

from minibank.runtime import (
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
from minibank.warehouse import dsn

SERVICE = "cdc"
ACCOUNTS_TOPIC = "minibank.public.accounts"

ACCOUNT_UPSERT = """
INSERT INTO dim_account (account_id, name, tier, updated_at, is_deleted, cdc_partition, cdc_offset)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (account_id) DO UPDATE SET
    name = EXCLUDED.name,
    tier = EXCLUDED.tier,
    updated_at = CASE WHEN EXCLUDED.is_deleted THEN dim_account.updated_at ELSE EXCLUDED.updated_at END,
    is_deleted = EXCLUDED.is_deleted,
    cdc_partition = EXCLUDED.cdc_partition,
    cdc_offset = EXCLUDED.cdc_offset
WHERE dim_account.cdc_offset IS NULL
   OR (dim_account.cdc_partition = EXCLUDED.cdc_partition
       AND dim_account.cdc_offset < EXCLUDED.cdc_offset)
"""


def account_values(change: dict, partition: int, offset: int) -> tuple | None:
    operation = change["op"]
    if operation == "d":
        return (
            change["before"]["account_id"],
            None,
            None,
            None,
            True,
            partition,
            offset,
        )
    if operation not in {"c", "u", "r"}:
        return None
    account = change["after"]
    return (
        account["account_id"],
        account["name"],
        account["tier"],
        datetime.fromisoformat(account["updated_at"]),
        False,
        partition,
        offset,
    )


def run() -> None:
    kafka = consumer("minibank-cdc", ACCOUNTS_TOPIC)
    try:
        with psycopg.connect(dsn(), autocommit=True) as connection:
            start_health(SERVICE)
            while running():
                message = kafka.poll(1.0)
                if message is None:
                    continue
                with LATENCY.labels(SERVICE).time():
                    try:
                        check_message(message)
                        values = None
                        if message.value() is not None:
                            partition, offset = message.partition(), message.offset()
                            if partition is None or offset is None:
                                raise ValueError("account change is missing its Kafka position")
                            values = account_values(decode(message), partition, offset)
                            if values is not None:
                                connection.execute(ACCOUNT_UPSERT, values)
                        commit(kafka, [message])
                    except Exception as error:  # noqa: BLE001 - Log the type without record contents.
                        PROCESSED.labels(SERVICE, "error").inc()
                        log("account_change_failed", trace_id=kafka_trace(message), error_type=type(error).__name__)
                        raise RuntimeError(
                            "account change failed before successful offset commit"
                        ) from None
                outcome = "processed" if values is not None else "ignored"
                PROCESSED.labels(SERVICE, outcome).inc()
                log("account_change", trace_id=kafka_trace(message), outcome=outcome)
    finally:
        kafka.close()
