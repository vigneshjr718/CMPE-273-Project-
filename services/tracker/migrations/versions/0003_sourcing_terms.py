"""Customer sourcing (order.created v2): approved line terms and actual reservation price.

Additive only: nullable columns on line_status, no data rewritten. Existing rows (v1 orders)
keep null terms, which is exactly what a replay of their v1 events produces.

Revision ID: 0003_sourcing_terms
Revises: 0002_dead_letter
"""
import sqlalchemy as sa
from alembic import op

revision = "0003_sourcing_terms"
down_revision = "0002_dead_letter"
branch_labels = None
depends_on = None

TS = sa.DateTime(timezone=True)
COLUMNS = (
    ("policy", sa.String(40)),
    ("timing_mode", sa.String(10)),
    ("preferred_by", TS),
    ("hard_deadline", TS),
    ("approved_seller_id", sa.String(128)),
    ("max_unit_price_cents", sa.Integer()),
    ("currency", sa.String(3)),
    ("latest_acceptable_delivery_at", TS),
    ("reserved_unit_price_cents", sa.Integer()),
    ("reserved_currency", sa.String(3)),
)


def upgrade() -> None:
    with op.batch_alter_table("line_status") as batch:  # batch: SQLite tests
        for name, type_ in COLUMNS:
            batch.add_column(sa.Column(name, type_, nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("line_status") as batch:
        for name, _ in reversed(COLUMNS):
            batch.drop_column(name)
