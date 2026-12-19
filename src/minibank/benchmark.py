"""Compare statement batching against the warehouse upsert with isolated data."""

from itertools import batched
from math import ceil
from time import perf_counter, perf_counter_ns

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from minibank.categorization import load_model
from minibank.enrichment import Transaction, enrich
from minibank.generator import make_records
from minibank.warehouse import BATCH_LIMIT, FACT_UPSERT, dsn


def measure(
    connection: psycopg.Connection, schema: str, events: list[dict], batch_size: int
) -> tuple:
    with connection.transaction():
        connection.execute(
            sql.SQL(
                "CREATE TEMP TABLE fact_transaction (LIKE {}.fact_transaction INCLUDING ALL) ON COMMIT DROP"
            ).format(sql.Identifier(schema)),
        )
        start = perf_counter()
        for batch in batched(events, batch_size):
            connection.execute(FACT_UPSERT, (Jsonb(batch),))
        elapsed = perf_counter() - start
        verification = connection.execute(
            """
            SELECT COUNT(*), md5(string_agg(trx_id || ':' || revision || ':' || amount, ',' ORDER BY trx_id))
            FROM pg_temp.fact_transaction
            """,
        ).fetchone()
    return elapsed, verification


def run(rows: int = 10000) -> dict:
    if not 1 <= rows <= 100000:
        raise ValueError("benchmark row count must be between 1 and 100000")
    events = [
        enrich(
            Transaction.model_validate(record.value),
            {"topic": "benchmark", "partition": 0, "offset": offset},
            b"benchmark-synthetic-data",
        )
        for offset, record in enumerate(
            make_records(rows, 0, 0, 0, 0, 0, 42, "benchmark")
        )
    ]
    with psycopg.connect(dsn(), autocommit=True) as connection:
        active_schema = connection.execute("SELECT current_schema()").fetchone()
        if active_schema is None or active_schema[0] is None:
            raise RuntimeError("warehouse schema is unavailable")
        one_at_a_time, row_verification = measure(
            connection, active_schema[0], events, 1
        )
        batched_time, batch_verification = measure(
            connection, active_schema[0], events, BATCH_LIMIT
        )
    if (
        row_verification is None
        or row_verification[0] != rows
        or row_verification != batch_verification
    ):
        raise RuntimeError(
            "the per-row and batched runs produced different warehouse facts"
        )
    return {
        "rows": rows,
        "batch_size": BATCH_LIMIT,
        "per_row_seconds": round(one_at_a_time, 4),
        "batched_seconds": round(batched_time, 4),
        "per_row_rows_per_second": round(rows / one_at_a_time),
        "batched_rows_per_second": round(rows / batched_time),
        "checksum": row_verification[1],
    }


def enrichment_latency(rows: int) -> dict:
    if not 1 <= rows <= 100000:
        raise ValueError("benchmark row count must be between 1 and 100000")
    load_model()
    samples = []
    position = {"topic": "benchmark", "partition": 0, "offset": 0}
    token_key = b"benchmark-synthetic-data"
    for record in make_records(rows, 0, 0, 0, 0, 0, 42, "benchmark"):
        assert isinstance(record.value, dict)
        raw = {**record.value, "mcc": None}
        start = perf_counter_ns()
        enrich(Transaction.model_validate(raw), position, token_key)
        samples.append(perf_counter_ns() - start)
    samples.sort()
    return {
        "rows": rows,
        "p50_microseconds": round(samples[ceil(0.50 * rows) - 1] / 1000, 2),
        "p99_microseconds": round(samples[ceil(0.99 * rows) - 1] / 1000, 2),
    }
