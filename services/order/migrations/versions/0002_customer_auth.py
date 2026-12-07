"""Add customer ownership and expiring sessions, preserving old orders."""
from alembic import op
import sqlalchemy as sa

revision = "0002_customer_auth"
down_revision = "0001_order"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("orders", sa.Column("owner_id", sa.String(128), nullable=True))
    op.create_index("ix_orders_owner_id", "orders", ["owner_id"])
    op.create_table("login_flows",
        sa.Column("token_hash", sa.String(64), primary_key=True),
        sa.Column("verifier", sa.String(128), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False))
    op.create_index("ix_login_flows_expires_at", "login_flows", ["expires_at"])
    op.create_table("customer_sessions",
        sa.Column("token_hash", sa.String(64), primary_key=True),
        sa.Column("user_id", sa.String(128), nullable=False),
        sa.Column("display_name", sa.String(200), nullable=False),
        sa.Column("csrf_token", sa.String(128), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False))
    op.create_index("ix_customer_sessions_expires_at", "customer_sessions", ["expires_at"])


def downgrade():
    op.drop_index("ix_customer_sessions_expires_at", table_name="customer_sessions")
    op.drop_table("customer_sessions")
    op.drop_index("ix_login_flows_expires_at", table_name="login_flows")
    op.drop_table("login_flows")
    op.drop_index("ix_orders_owner_id", table_name="orders")
    op.drop_column("orders", "owner_id")
