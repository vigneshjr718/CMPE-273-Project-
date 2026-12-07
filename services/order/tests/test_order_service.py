from datetime import datetime, timedelta, timezone

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.db import create_tables, make_engine
from app.main import create_app


@pytest.fixture
async def app(tmp_path):
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'order.db'}"

    settings = Settings(
        _env_file=None,
        database_url=database_url,
    )

    # Test-only schema setup.
    # Production uses Alembic migrations explicitly.
    engine = make_engine(database_url)
    await create_tables(engine)
    await engine.dispose()

    return create_app(settings)


def body():
    return {
        "lines": [
            {
                "part_id": "bumper",
                "quantity": 1,
                "needed_by": (
                    datetime.now(timezone.utc)
                    + timedelta(days=5)
                ).isoformat(),
            }
        ]
    }


async def test_order_is_accepted_and_duplicate_is_replayed(app):
    async with app.router.lifespan_context(app):
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            request_body = body()

            first = await client.post(
                "/orders",
                json=request_body,
                headers={"Idempotency-Key": "key-1"},
            )

            second = await client.post(
                "/orders",
                json=request_body,
                headers={"Idempotency-Key": "key-1"},
            )

            assert first.status_code == 202
            assert second.status_code == 202
            assert first.json()["order_id"] == second.json()["order_id"]
            assert len(first.json()["lines"]) == 1


async def test_conflicting_reuse_is_rejected(app):
    async with app.router.lifespan_context(app):
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            await client.post(
                "/orders",
                json=body(),
                headers={"Idempotency-Key": "key-2"},
            )

            changed = {
                "lines": [
                    {
                        "part_id": "hood",
                        "quantity": 1,
                        "needed_by": (
                            datetime.now(timezone.utc)
                            + timedelta(days=5)
                        ).isoformat(),
                    }
                ]
            }

            response = await client.post(
                "/orders",
                json=changed,
                headers={"Idempotency-Key": "key-2"},
            )

            assert response.status_code == 409


async def test_validation_and_health(app):
    async with app.router.lifespan_context(app):
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            health = await client.get("/health")
            assert health.status_code == 200
            assert health.json()["status"] == "alive"

            invalid = await client.post(
                "/orders",
                json={"lines": []},
                headers={"Idempotency-Key": "x"},
            )
            assert invalid.status_code == 422

            missing_key = await client.post(
                "/orders",
                json=body(),
            )
            assert missing_key.status_code == 400


async def test_multi_part_customer_order_preserves_each_line_and_replays(app):
    request_body = body()
    request_body["lines"][0]["part_id"] = "PART-0002"
    request_body["lines"].append({
        "part_id": "PART-0003", "quantity": 2,
        "needed_by": (datetime.now(timezone.utc) + timedelta(days=8)).isoformat(),
    })
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            first = await client.post("/orders", json=request_body, headers={"Idempotency-Key": "web-multi-line"})
            replay = await client.post("/orders", json=request_body, headers={"Idempotency-Key": "web-multi-line"})
    assert first.status_code == replay.status_code == 202
    # SQLite may deserialize created_at without its UTC suffix; compare business identity.
    assert first.json()["order_id"] == replay.json()["order_id"]
    assert first.json()["lines"] == replay.json()["lines"]
    lines = first.json()["lines"]
    assert [(line["part_id"], line["quantity"]) for line in lines] == [("PART-0002",1),("PART-0003",2)]
    assert len({line["line_id"] for line in lines}) == 2
