import os
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from sqlalchemy.engine import make_url

from minibank.benchmark import run as benchmark
from minibank.cdc import ACCOUNT_UPSERT, account_values
from minibank.fraud import (
    CardState,
    Settings,
    drain_outbox,
    finalize_idle,
    record_event,
)
from minibank.warehouse import latest_revisions, load_batch, migrate

START = datetime(2026, 1, 1, tzinfo=UTC)


def event(trx_id: str, second: int, revision: int = 1, status: str = "APPROVED") -> dict:
    return {
        "trx_id": trx_id,
        "account_id": "account-001",
        "merchant_id": "merchant-001",
        "merchant_name": "کافه یاس",
        "amount": "12.34",
        "currency": "USD",
        "occurred_at": (START + timedelta(seconds=second)).isoformat(),
        "status": status,
        "revision": revision,
        "card_token": "card-token",
        "pan_last4": "3141",
        "mcc": "5812",
        "category": "dining",
        "category_source": "rule",
        "model_version": "synthetic-nb-v1",
        "source_pos": {"topic": "transactions", "partition": 0, "offset": revision},
    }


def test_batch_keeps_latest_revision_and_first_equal_revision() -> None:
    approved = event("trx-1", 0)
    reversal = event("trx-1", 0, revision=2, status="REVERSED")
    conflict = event("trx-1", 0, revision=2)
    assert latest_revisions([approved, reversal, conflict, approved]) == [reversal]


def test_debezium_snapshot_and_delete() -> None:
    after = {
        "account_id": "account-001",
        "name": "Demo",
        "tier": "gold",
        "updated_at": START.isoformat(),
    }
    snapshot = account_values({"op": "r", "after": after}, 0, 3)
    delete = account_values({"op": "d", "before": {"account_id": "account-001"}}, 0, 4)
    assert snapshot == ("account-001", "Demo", "gold", START, False, 0, 3)
    assert delete == ("account-001", None, None, None, True, 0, 4)


def test_watermark_boundary_and_velocity_cooldown() -> None:
    settings = Settings(window_seconds=60, lateness_seconds=15)
    current_time = START + timedelta(seconds=30)
    state = CardState("card-1", current_time, None, START, "prior-alert")
    assert not state.is_late(current_time - timedelta(seconds=15), settings)
    assert state.is_late(current_time - timedelta(seconds=16), settings)
    state.finalized_through = current_time
    assert not state.is_late(current_time, settings)
    assert state.is_late(current_time - timedelta(seconds=1), settings)
    state.begin_event(START + timedelta(seconds=60), settings)
    assert state.alert_id == "prior-alert"
    state.begin_event(START + timedelta(seconds=121), settings)
    assert state.alert_id is None


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch):
    with ExitStack() as stack:
        base = os.getenv("MINIBANK_TEST_DSN")
        if not base and os.getenv("MINIBANK_TESTCONTAINERS") == "1":
            from testcontainers.community.postgres import PostgresContainer

            postgres = stack.enter_context(PostgresContainer("postgres:17.10", driver=None))
            base = postgres.get_connection_url()
        if not base:
            pytest.skip("Set MINIBANK_TEST_DSN or MINIBANK_TESTCONTAINERS=1 to run PostgreSQL tests")
        schema = f"minibank_test_{uuid4().hex}"
        with psycopg.connect(base, autocommit=True) as administration:
            administration.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            try:
                isolated = make_url(base).update_query_dict({"options": f"-csearch_path={schema}"})
                uri = isolated.render_as_string(hide_password=False)
                monkeypatch.setenv("WAREHOUSE_DSN", uri)
                migrate()
                with psycopg.connect(uri, autocommit=True) as connection:
                    yield connection
            finally:
                administration.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_warehouse_replay_and_account_cdc(db: psycopg.Connection) -> None:
    initial = event("trx-1", 0)
    reversal = event("trx-1", 1, revision=2, status="REVERSED")
    assert load_batch(db, [initial, initial]) == 1
    change = {
        "op": "u",
        "after": {
            "account_id": "account-001",
            "name": "Demo",
            "tier": "gold",
            "updated_at": START.isoformat(),
        },
    }
    assert db.execute(ACCOUNT_UPSERT, account_values(change, 0, 4)).rowcount == 1
    assert db.execute(ACCOUNT_UPSERT, account_values(change, 0, 3)).rowcount == 0
    assert load_batch(db, [initial, reversal]) == 1
    assert load_batch(db, [initial, reversal]) == 0
    stale = {**initial, "account_id": "stale-account", "merchant_id": "stale-merchant"}
    assert load_batch(db, [stale]) == 0
    assert db.execute("SELECT status, revision, amount, source_pos FROM fact_transaction").fetchone() == (
        "REVERSED",
        2,
        Decimal("12.34"),
        2,
    )
    assert db.execute("SELECT tier, is_deleted FROM dim_account").fetchone() == (
        "gold",
        False,
    )
    assert db.execute("SELECT merchant_id FROM dim_merchant").fetchall() == [("merchant-001",)]
    assert benchmark(20)["rows"] == 20
    assert db.execute("SELECT COUNT(*) FROM fact_transaction").fetchone() == (1,)


def test_fraud_deduplicates_and_counts_events_within_lateness(
    db: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = Settings(threshold=2, window_seconds=10, lateness_seconds=3, amount_threshold=1)
    for trx_id, second in [("a", 0), ("b", 3), ("c", 1), ("d", 5)]:
        assert record_event(db, event(trx_id, second), settings) == "processed"
    assert record_event(db, event("d", 5), settings) == "duplicate"
    assert record_event(db, event("d", 100, revision=2, status="REVERSED"), settings) == "ignored"
    assert record_event(db, event("too-late", 0), settings) == "late"
    for trx_id, second in [("e", 20), ("f", 21), ("g", 22), ("h", 23)]:
        assert record_event(db, event(trx_id, second), settings) == "processed"
    db.execute("UPDATE fraud_card_state SET last_arrival_at = now() - interval '1 minute'")
    finalize_idle(db, settings)
    assert record_event(db, event("arrived-after-idle", 22), settings) == "late"
    rows = db.execute(
        "SELECT payload FROM fraud_alert_outbox WHERE payload->>'rule' = 'velocity' ORDER BY payload->>'window_end'"
    ).fetchall()
    assert len(rows) == 2
    assert [row[0]["event_count"] for row in rows] == [3, 3]
    assert rows[0][0]["window_end"] == (START + timedelta(seconds=3)).isoformat()
    assert rows[1][0]["window_end"] == (START + timedelta(seconds=22)).isoformat()

    sent = []

    def publish(_publisher, _topic, key, _value):
        sent.append(key)
        if len(sent) == 1:
            raise TimeoutError("simulated uncertain acknowledgement")

    monkeypatch.setattr("minibank.fraud.send", publish)
    with pytest.raises(TimeoutError):
        drain_outbox(db, None)
    drain_outbox(db, None)
    drain_outbox(db, None)
    assert sent[0] == sent[1]
    assert set(sent) == {row[0]["alert_id"] for row in rows}
    assert len(sent) == 3
