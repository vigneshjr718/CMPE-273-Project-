"""The Alembic migration creates exactly the tables/columns the ORM models expect."""
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, inspect

from app.db import SCHEMA_REVISION
from app.models import Base

SERVICE_ROOT = Path(__file__).resolve().parents[1]


def test_migration_matches_models_and_downgrades(tmp_path):
    db = tmp_path / "migrated.db"
    config = Config(str(SERVICE_ROOT / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", f"sqlite+aiosqlite:///{db}")
    command.upgrade(config, "head")

    engine = create_engine(f"sqlite:///{db}")
    inspector = inspect(engine)
    for table in Base.metadata.sorted_tables:
        migrated = {c["name"] for c in inspector.get_columns(table.name)}
        assert migrated == {c.name for c in table.columns}, table.name
    with engine.connect() as connection:
        assert connection.exec_driver_sql("SELECT version_num FROM alembic_version").scalar() \
            == SCHEMA_REVISION

    command.downgrade(config, "base")
    assert set(inspect(engine).get_table_names()) == {"alembic_version"}
    engine.dispose()


# ---------------------------------------------------------------- 0003 on existing data
import asyncio  # noqa: E402
import os  # noqa: E402

import pytest  # noqa: E402
from sqlalchemy import text  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402

PG_URL = os.environ.get("TRACKER_TEST_DATABASE_URL", "")
TERMS = ["policy", "timing_mode", "preferred_by", "hard_deadline", "approved_seller_id",
         "max_unit_price_cents", "currency", "latest_acceptable_delivery_at",
         "reserved_unit_price_cents", "reserved_currency"]


def _sql(url, *statements):
    async def run():
        engine = create_async_engine(url)
        try:
            async with engine.begin() as connection:
                rows = None
                for statement in statements:
                    result = await connection.execute(text(statement))
                    rows = result.mappings().all() if result.returns_rows else rows
                return rows
        finally:
            await engine.dispose()
    return asyncio.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgresql"])
def test_0003_upgrade_keeps_existing_v1_rows(tmp_path, backend):
    """A tracker_db at 0002 with live v1 data upgrades in place: rows untouched, new columns
    null. No reset, no rewrite. On PostgreSQL this DROPS the tracker tables (disposable DB)."""
    url = {"sqlite": f"sqlite+aiosqlite:///{tmp_path / 'upgrade.db'}", "postgresql": PG_URL}[backend]
    if not url.startswith(backend):
        pytest.skip("needs TRACKER_TEST_DATABASE_URL pointing at PostgreSQL")
    tables = ["dead_letter_events", "processed_events", "status_history", "line_status",
              "order_status", "alembic_version"]
    _sql(url, *[f"DROP TABLE IF EXISTS {t}" for t in tables])
    config = Config(str(SERVICE_ROOT / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", url)
    command.upgrade(config, "0002_dead_letter")
    _sql(url,
         "INSERT INTO order_status (order_id, status, order_created_seen, creation_event_id, "
         "created_at, state_version, last_event_id, last_updated, projected_at) VALUES "
         "('ord-old', 'RESERVED', true, 'e1', '2026-11-23 17:00:00+00', 5, 'e5', "
         "'2026-11-23 17:00:05+00', '2026-11-23 17:00:05+00')",
         "INSERT INTO line_status (order_id, line_id, part_id, quantity, needed_by, "
         "creation_source, status, reason, current_attempt_id, seller_id, "
         "estimated_delivery_at, attempt_count, last_updated) VALUES ('ord-old', 'line-1', "
         "'PART-0001', 2, '2026-11-25 17:00:00+00', 'order', 'RESERVED', NULL, 'a1', "
         "'seller-2', '2026-11-24 21:00:00+00', 1, '2026-11-23 17:00:05+00')")

    command.upgrade(config, "head")
    row = _sql(url, "SELECT * FROM line_status")[0]
    assert (row["part_id"], row["quantity"], row["status"], row["seller_id"],
            row["attempt_count"]) == ("PART-0001", 2, "RESERVED", "seller-2", 1)
    assert all(row[column] is None for column in TERMS)
    assert _sql(url, "SELECT version_num FROM alembic_version")[0]["version_num"] == SCHEMA_REVISION

    command.downgrade(config, "0002_dead_letter")  # rollback keeps the v1 data too
    assert _sql(url, "SELECT status FROM line_status")[0]["status"] == "RESERVED"
    _sql(url, *[f"DROP TABLE IF EXISTS {t}" for t in tables])
