import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001_stream_schema"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "dim_account",
        sa.Column("account_id", sa.Text(), primary_key=True),
        sa.Column("name", sa.Text()),
        sa.Column("tier", sa.Text()),
        sa.Column("updated_at", sa.DateTime(timezone=True)),
        sa.Column(
            "is_deleted", sa.Boolean(), nullable=False, server_default=sa.false()
        ),
        sa.Column("cdc_partition", sa.Integer()),
        sa.Column("cdc_offset", sa.BigInteger()),
    )
    op.create_table(
        "dim_merchant",
        sa.Column("merchant_id", sa.Text(), primary_key=True),
        sa.Column("merchant_name", sa.Text(), nullable=False),
    )
    op.create_table(
        "fact_transaction",
        sa.Column("trx_id", sa.Text(), primary_key=True),
        sa.Column(
            "account_id", sa.Text(), sa.ForeignKey("dim_account.account_id"), nullable=False
        ),
        sa.Column(
            "merchant_id", sa.Text(), sa.ForeignKey("dim_merchant.merchant_id"), nullable=False
        ),
        sa.Column("amount", sa.Numeric(18, 2), nullable=False),
        sa.Column("currency", sa.String(3), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("card_token", sa.Text(), nullable=False),
        sa.Column("pan_last4", sa.String(4), nullable=False),
        sa.Column("mcc", sa.Text()),
        sa.Column("category", sa.Text(), nullable=False),
        sa.Column("category_source", sa.Text(), nullable=False),
        sa.Column("model_version", sa.Text()),
        sa.Column("source_topic", sa.Text(), nullable=False),
        sa.Column("source_partition", sa.Integer(), nullable=False),
        sa.Column("source_pos", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("revision > 0", name="positive_revision"),
        sa.CheckConstraint("status IN ('APPROVED', 'REVERSED')", name="valid_status"),
    )
    op.create_index(
        "ix_fact_transaction_account_time",
        "fact_transaction",
        ["account_id", "occurred_at"],
    )
    op.create_table(
        "fraud_card_state",
        sa.Column("card_token", sa.Text(), primary_key=True),
        sa.Column("max_seen", sa.DateTime(timezone=True)),
        sa.Column("finalized_through", sa.DateTime(timezone=True)),
        sa.Column("last_arrival_at", sa.DateTime(timezone=True)),
        sa.Column("activity_end", sa.DateTime(timezone=True)),
        sa.Column("alert_id", sa.Text()),
    )
    op.create_table(
        "fraud_seen",
        sa.Column("trx_id", sa.Text(), primary_key=True),
        sa.Column(
            "card_token", sa.Text(), sa.ForeignKey("fraud_card_state.card_token"), nullable=False
        ),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("pending", sa.Boolean(), nullable=False, server_default=sa.true()),
        sa.Column("anomaly_score", sa.Float()),
    )
    op.create_index(
        "ix_fraud_card_pending",
        "fraud_card_state",
        ["last_arrival_at"],
        postgresql_where=sa.text("finalized_through IS NULL OR finalized_through < max_seen"),
    )
    op.create_index(
        "ix_fraud_seen_card_time", "fraud_seen", ["card_token", "occurred_at"]
    )
    op.create_index(
        "ix_fraud_seen_pending",
        "fraud_seen",
        ["card_token", "occurred_at"],
        postgresql_where=sa.text("pending"),
    )
    op.create_table(
        "fraud_alert_outbox",
        sa.Column("alert_id", sa.Text(), primary_key=True),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("published_at", sa.DateTime(timezone=True)),
    )
    op.create_index(
        "ix_fraud_outbox_unpublished",
        "fraud_alert_outbox",
        ["created_at"],
        postgresql_where=sa.text("published_at IS NULL"),
    )


def downgrade() -> None:
    for table in (
        "fraud_alert_outbox",
        "fraud_seen",
        "fraud_card_state",
        "fact_transaction",
        "dim_merchant",
        "dim_account",
    ):
        op.drop_table(table)
