"""Harness correctness only; SQLite durations are never benchmark evidence."""
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import create_async_engine

from app.consumers.order_created import accept_order
from app.db import make_sessions
from app.models import Base
from app.tools.benchmark_intake import (
    audit, cleanup_rows, events, inspect_rows, latency_stats, measure, trial,
)


@pytest_asyncio.fixture
async def sessions(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'harness.db'}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield make_sessions(engine)
    await engine.dispose()


def namespace():
    return "bench-intake-" + uuid4().hex + "-"


async def test_trial_checks_duplicates_and_changed_payloads(sessions):
    result = await trial(sessions, namespace(), 3, 1, "bench-topic", seed=1)
    assert result["passed"]
    assert result["audit"]["row_counts"]["workflows"] == 6
    assert result["audit"]["row_counts"]["processed_events"] == 9
    assert result["workloads"]["concurrent_duplicate_race"]["outcomes"] == {
        "created": 3, "duplicate_order": 3, "duplicate_event": 3,
    }


async def test_audit_detects_mutation_with_unchanged_counts(sessions):
    from app.models import Workflow
    prefix = namespace()
    original = events(prefix, 1)
    await accept_order(original[0], sessions, workflow_topic="bench-topic")
    async with sessions.begin() as session:
        row = await session.get(Workflow, original[0].payload.order_id)
        row.payload = {**row.payload, "order_id": "incorrect"}
    result = await audit(sessions, prefix, original, "bench-topic")
    assert not result["passed"]
    assert not result["checks"]["workflow_state_and_payload"]
    assert result["row_counts"]["workflows"] == 1


async def test_cleanup_preserves_other_orders_and_rejects_broad_prefix(sessions):
    prefix, other = namespace(), namespace()
    for scope in (prefix, other):
        await accept_order(events(scope, 1)[0], sessions, workflow_topic="bench-topic")
    with pytest.raises(ValueError, match="exact benchmark"):
        await cleanup_rows(sessions, "bench-intake-")
    await cleanup_rows(sessions, prefix)
    assert all(not rows for rows in (await inspect_rows(sessions, prefix)).values())
    assert len((await inspect_rows(sessions, other))["workflows"]) == 1


async def test_measure_records_failure_and_keeps_processing(sessions, monkeypatch):
    import app.tools.benchmark_intake as module
    real = module.accept_order
    calls = 0

    async def flaky(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("do not leak raw exception content")
        return await real(*args, **kwargs)

    monkeypatch.setattr(module, "accept_order", flaky)
    result = await measure(sessions, events(namespace(), 2), 1, "bench-topic")
    assert result["successful"] == 1
    assert result["errors"] == {"RuntimeError": 1}
    assert result["latency_ms_all_attempts"]["count"] == 2
    assert "do not leak" not in str(result)


def test_percentiles_use_nearest_rank():
    result = latency_stats(list(range(1, 101)))
    assert result["median"] == 50.5
    assert result["p95"] == 95
    assert result["p99"] == 99


@pytest.mark.skipif(__import__('os').environ.get('COORDINATOR_POSTGRES_TESTS') != '1',
                    reason='requires explicit migrated PostgreSQL opt-in')
async def test_postgresql_concurrent_duplicate_race():
    from app.config import Settings
    from app.db import check_database, make_engine
    engine = make_engine(Settings().database_url.get_secret_value())
    if engine.dialect.name != 'postgresql':
        await engine.dispose()
        pytest.fail('PostgreSQL opt-in must use PostgreSQL')
    factory, prefix = make_sessions(engine), namespace()
    try:
        await check_database(engine)
        result = await trial(factory, prefix, 10, 10, 'benchmark.coordinator.harness', seed=1)
        assert result['passed'], result
    finally:
        try:
            await cleanup_rows(factory, prefix)
        finally:
            await engine.dispose()
