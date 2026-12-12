"""Add durable sourcing plan snapshots."""

from alembic import op
import sqlalchemy as sa


revision = "0003_sourcing_plans"
down_revision = "0002_customer_auth"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "sourcing_plans",
        sa.Column("plan_id", sa.String(128), primary_key=True),
        sa.Column(
            "owner_id",
            sa.String(128),
            nullable=False,
        ),
        sa.Column(
            "request_fingerprint",
            sa.String(64),
            nullable=False,
        ),
        sa.Column(
            "cart",
            sa.JSON(),
            nullable=False,
        ),
        sa.Column(
            "options",
            sa.JSON(),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
        ),
        sa.Column(
            "expires_at",
            sa.DateTime(timezone=True),
            nullable=False,
        ),
    )

    op.create_index(
        "ix_sourcing_plans_owner_id",
        "sourcing_plans",
        ["owner_id"],
    )
    op.create_index(
        "ix_sourcing_plans_expires_at",
        "sourcing_plans",
        ["expires_at"],
    )


def downgrade():
    op.drop_index(
        "ix_sourcing_plans_expires_at",
        table_name="sourcing_plans",
    )
    op.drop_index(
        "ix_sourcing_plans_owner_id",
        table_name="sourcing_plans",
    )
    op.drop_table("sourcing_plans")