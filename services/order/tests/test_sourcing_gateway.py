import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, update

from app.config import Settings
from app.db import create_tables, make_engine
from app.main import create_app
from app.models import OutboxEvent, SourcingPlan
from app.schemas import (
    SourcingCompareRequest,
    SourcingCompareResponse,
    SourcingOption,
    SourcingOptionLine,
)
from app.sourcing_gateway import compare as gateway_compare


@pytest.fixture
async def sourcing_app(tmp_path):
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'sourcing.db'}"

    settings = Settings(
        _env_file=None,
        database_url=database_url,
    )

    engine = make_engine(database_url)
    await create_tables(engine)
    await engine.dispose()

    return create_app(settings)


def approved_option() -> SourcingOption:
    preferred = datetime.now(timezone.utc) + timedelta(days=5)
    delivery = preferred + timedelta(days=1)

    return SourcingOption(
        option_id="custom",
        policy="custom",
        complete=True,
        currency="USD",
        parts_subtotal_cents=12000,
        all_parts_eta=delivery,
        lines=[
            SourcingOptionLine(
                client_line_id="line-1",
                part_id="PART-0002",
                quantity=1,
                preferred_by=preferred,
                hard_deadline=delivery,
                policy="fastest_by_deadline",
                seller_id="seller-1",
                unit_price_cents=12000,
                currency="USD",
                estimated_delivery_at=delivery,
                reason_code=None,
            )
        ],
    )


def comparison_response() -> SourcingCompareResponse:
    return SourcingCompareResponse(
        comparison_incomplete=False,
        options=[approved_option()],
        exclusions={},
    )


def compare_body():
    preferred = datetime.now(timezone.utc) + timedelta(days=5)
    deadline = preferred + timedelta(days=1)

    return {
        "lines": [
            {
                "client_line_id": "line-1",
                "part_id": "PART-0002",
                "quantity": 1,
                "preferred_by": preferred.isoformat(),
                "hard_deadline": deadline.isoformat(),
            }
        ],
        "line_policies": {
            "line-1": "fastest_by_deadline",
        },
    }


async def fake_customer(request, mutation=False):
    return SimpleNamespace(user_id="customer-1")


async def test_compare_stores_owned_plan(
    sourcing_app,
    monkeypatch,
):
    import app.main as main_module

    async def fake_compare(client, settings, request):
        return comparison_response()

    monkeypatch.setattr(
        main_module,
        "require_customer",
        fake_customer,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_compare",
        fake_compare,
    )

    async with sourcing_app.router.lifespan_context(
        sourcing_app
    ):
        async with AsyncClient(
            transport=ASGITransport(app=sourcing_app),
            base_url="http://test",
        ) as client:
            response = await client.post(
                "/sourcing/compare",
                json=compare_body(),
            )

            assert response.status_code == 200

            body = response.json()

            assert body["plan_id"].startswith("plan-")
            assert body["comparison_incomplete"] is False
            assert len(body["options"]) == 1

            async with sourcing_app.state.sessions() as session:
                plan = await session.scalar(
                    select(SourcingPlan).where(
                        SourcingPlan.plan_id == body["plan_id"]
                    )
                )

                assert plan is not None
                assert plan.owner_id == "customer-1"


async def test_confirm_emits_v2_event_and_replays_same_key(
    sourcing_app,
    monkeypatch,
):
    import app.main as main_module

    async def fake_compare(client, settings, request):
        return comparison_response()

    async def fake_validate(client, settings, option):
        return option

    monkeypatch.setattr(
        main_module,
        "require_customer",
        fake_customer,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_compare",
        fake_compare,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_validate",
        fake_validate,
    )

    async with sourcing_app.router.lifespan_context(
        sourcing_app
    ):
        async with AsyncClient(
            transport=ASGITransport(app=sourcing_app),
            base_url="http://test",
        ) as client:
            comparison = await client.post(
                "/sourcing/compare",
                json=compare_body(),
            )

            assert comparison.status_code == 200

            plan_id = comparison.json()["plan_id"]

            confirm_body = {
                "plan_id": plan_id,
                "option_id": "custom",
            }

            headers = {
                "Idempotency-Key": "confirm-key-1",
            }

            first = await client.post(
                "/orders",
                json=confirm_body,
                headers=headers,
            )

            second = await client.post(
                "/orders",
                json=confirm_body,
                headers=headers,
            )

            assert first.status_code == 202
            assert second.status_code == 202
            assert (
                first.json()["order_id"]
                == second.json()["order_id"]
            )

            async with sourcing_app.state.sessions() as session:
                event = await session.scalar(
                    select(OutboxEvent)
                )

                assert event is not None
                assert event.payload["schema_version"] == 2

                line = event.payload["payload"]["lines"][0]

                required_fields = {
                    "policy",
                    "timing_mode",
                    "preferred_by",
                    "hard_deadline",
                    "approved_seller_id",
                    "max_unit_price_cents",
                    "currency",
                    "latest_acceptable_delivery_at",
                }

                assert required_fields <= set(line)
                assert line["approved_seller_id"] == "seller-1"
                assert line["currency"] == "USD"


async def test_same_key_different_confirmation_is_rejected(
    sourcing_app,
    monkeypatch,
):
    import app.main as main_module

    async def fake_compare(client, settings, request):
        return comparison_response()

    async def fake_validate(client, settings, option):
        return option

    monkeypatch.setattr(
        main_module,
        "require_customer",
        fake_customer,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_compare",
        fake_compare,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_validate",
        fake_validate,
    )

    async with sourcing_app.router.lifespan_context(
        sourcing_app
    ):
        async with AsyncClient(
            transport=ASGITransport(app=sourcing_app),
            base_url="http://test",
        ) as client:
            comparison = await client.post(
                "/sourcing/compare",
                json=compare_body(),
            )

            plan_id = comparison.json()["plan_id"]

            first = await client.post(
                "/orders",
                json={
                    "plan_id": plan_id,
                    "option_id": "custom",
                },
                headers={
                    "Idempotency-Key": "conflict-key-1",
                },
            )

            second = await client.post(
                "/orders",
                json={
                    "plan_id": plan_id,
                    "option_id": "different-option",
                },
                headers={
                    "Idempotency-Key": "conflict-key-1",
                },
            )

            assert first.status_code == 202
            assert second.status_code == 409


async def test_same_key_replays_after_plan_expiry(
    sourcing_app,
    monkeypatch,
):
    import app.main as main_module

    async def fake_compare(client, settings, request):
        return comparison_response()

    async def fake_validate(client, settings, option):
        return option

    monkeypatch.setattr(
        main_module,
        "require_customer",
        fake_customer,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_compare",
        fake_compare,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_validate",
        fake_validate,
    )

    async with sourcing_app.router.lifespan_context(
        sourcing_app
    ):
        async with AsyncClient(
            transport=ASGITransport(app=sourcing_app),
            base_url="http://test",
        ) as client:
            comparison = await client.post(
                "/sourcing/compare",
                json=compare_body(),
            )

            plan_id = comparison.json()["plan_id"]

            confirm_body = {
                "plan_id": plan_id,
                "option_id": "custom",
            }

            headers = {
                "Idempotency-Key": "expiry-key-1",
            }

            first = await client.post(
                "/orders",
                json=confirm_body,
                headers=headers,
            )

            assert first.status_code == 202

            async with sourcing_app.state.sessions.begin() as session:
                await session.execute(
                    update(SourcingPlan)
                    .where(
                        SourcingPlan.plan_id == plan_id
                    )
                    .values(
                        expires_at=(
                            datetime.now(timezone.utc)
                            - timedelta(minutes=1)
                        )
                    )
                )

            replay = await client.post(
                "/orders",
                json=confirm_body,
                headers=headers,
            )

            assert replay.status_code == 202
            assert (
                replay.json()["order_id"]
                == first.json()["order_id"]
            )


async def test_invalid_validated_terms_create_no_order_or_outbox(
    sourcing_app,
    monkeypatch,
):
    import app.main as main_module

    async def fake_compare(client, settings, request):
        return comparison_response()

    async def fake_validate(client, settings, option):
        option.lines[0].unit_price_cents = 0
        return option

    monkeypatch.setattr(
        main_module,
        "require_customer",
        fake_customer,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_compare",
        fake_compare,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_validate",
        fake_validate,
    )

    async with sourcing_app.router.lifespan_context(
        sourcing_app
    ):
        async with AsyncClient(
            transport=ASGITransport(app=sourcing_app),
            base_url="http://test",
        ) as client:
            comparison = await client.post(
                "/sourcing/compare",
                json=compare_body(),
            )

            plan_id = comparison.json()["plan_id"]

            response = await client.post(
                "/orders",
                json={
                    "plan_id": plan_id,
                    "option_id": "custom",
                },
                headers={
                    "Idempotency-Key": "invalid-terms-key",
                },
            )

            assert response.status_code == 502

            async with sourcing_app.state.sessions() as session:
                outbox_rows = list(
                    (
                        await session.scalars(
                            select(OutboxEvent)
                        )
                    ).all()
                )

                assert len(outbox_rows) == 0


async def test_parallel_same_key_confirmations_replay_one_order(
    sourcing_app,
    monkeypatch,
):
    import app.main as main_module

    async def fake_compare(client, settings, request):
        return comparison_response()

    async def fake_validate(client, settings, option):
        await asyncio.sleep(0.05)
        return option

    monkeypatch.setattr(
        main_module,
        "require_customer",
        fake_customer,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_compare",
        fake_compare,
    )
    monkeypatch.setattr(
        main_module,
        "coordinator_validate",
        fake_validate,
    )

    async with sourcing_app.router.lifespan_context(
        sourcing_app
    ):
        async with AsyncClient(
            transport=ASGITransport(app=sourcing_app),
            base_url="http://test",
        ) as client:
            comparison = await client.post(
                "/sourcing/compare",
                json=compare_body(),
            )

            plan_id = comparison.json()["plan_id"]

            confirm_body = {
                "plan_id": plan_id,
                "option_id": "custom",
            }

            headers = {
                "Idempotency-Key": "parallel-key-1",
            }

            first, second = await asyncio.gather(
                client.post(
                    "/orders",
                    json=confirm_body,
                    headers=headers,
                ),
                client.post(
                    "/orders",
                    json=confirm_body,
                    headers=headers,
                ),
            )

            assert first.status_code == 202
            assert second.status_code == 202
            assert (
                first.json()["order_id"]
                == second.json()["order_id"]
            )


def test_incomplete_hard_option_without_deadline_is_allowed():
    preferred = datetime.now(timezone.utc) + timedelta(days=5)

    option = SourcingOption(
        option_id="incomplete",
        policy="fastest_by_deadline",
        complete=False,
        currency=None,
        parts_subtotal_cents=None,
        all_parts_eta=None,
        lines=[
            SourcingOptionLine(
                client_line_id="line-1",
                part_id="PART-0002",
                quantity=1,
                preferred_by=preferred,
                hard_deadline=None,
                policy="fastest_by_deadline",
                seller_id=None,
                unit_price_cents=None,
                currency=None,
                estimated_delivery_at=None,
                reason_code="HARD_DEADLINE_REQUIRED",
            )
        ],
    )

    assert option.complete is False
    assert option.lines[0].hard_deadline is None


async def test_default_compare_omits_empty_line_policies():
    captured = {}

    def handler(request: httpx.Request):
        captured["body"] = json.loads(
            request.content.decode("utf-8")
        )

        return httpx.Response(
            200,
            json=comparison_response().model_dump(
                mode="json"
            ),
        )

    request = SourcingCompareRequest(
        lines=[
            {
                "client_line_id": "line-1",
                "part_id": "PART-0002",
                "quantity": 1,
                "preferred_by": (
                    datetime.now(timezone.utc)
                    + timedelta(days=5)
                ),
                "hard_deadline": None,
            }
        ]
    )

    settings = Settings(
        _env_file=None,
        coordinator_base_url="http://coordinator:8000",
    )

    transport = httpx.MockTransport(handler)

    async with httpx.AsyncClient(
        transport=transport
    ) as client:
        await gateway_compare(
            client,
            settings,
            request,
        )

    assert "line_policies" not in captured["body"]