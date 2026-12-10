"""Persist exact reservation requests without rewriting legacy business state."""
from alembic import op
import sqlalchemy as sa

revision = "0006_approved_requests"
down_revision = "0005_workflow_jobs"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table("attempt_requests",
        sa.Column("attempt_id", sa.String(36), sa.ForeignKey("line_attempts.attempt_id", ondelete="CASCADE"), primary_key=True),
        sa.Column("payload", sa.JSON(), nullable=False))


def downgrade():
    # Preserve new approvals/retry evidence. Roll back code only after assessing v2 compatibility.
    connection = op.get_bind()
    if connection.execute(sa.text("SELECT COUNT(*) FROM attempt_requests")).scalar():
        raise RuntimeError("cannot discard persisted reservation request evidence")
    op.drop_table("attempt_requests")
