import asyncio
from datetime import timedelta

import httpx
import pytest
from pydantic import ValidationError

from app.config import Settings
from app.main import create_app
from app.schemas import Quote
from app.sourcing import CompareRequest, SourcingError, SourcingOption, SourcingService


class Offers:
    def __init__(self, now):
        self.now, self.calls, self.active, self.peak = now, [], 0, 0
        self.values = {"fast": (12000, 1, 4), "on-time": (8500, 3, 3), "cheap": (6000, 8, 6)}
        self.fail = set()
        self.overrides = {}

    async def quote(self, seller, line):
        self.calls.append((seller, line.part_id))
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            await asyncio.sleep(0)
            if seller in self.fail:
                await asyncio.Event().wait()
            price, days, stock = self.values[seller]
            values = dict(seller_id=seller, part_id=line.part_id, available_quantity=stock,
                          estimated_delivery_at=self.now + timedelta(days=days),
                          unit_price_cents=price, currency="USD", quoted_at=self.now)
            values.update(self.overrides.get(seller, {}))
            return Quote(**values)
        finally:
            self.active -= 1


def request(now, **changes):
    line = dict(client_line_id="urgent", part_id="bumper", quantity=1,
                preferred_by=now + timedelta(days=4), hard_deadline=now + timedelta(days=4))
    line.update(changes)
    return CompareRequest(lines=[line])


def service(now, client=None, **kw):
    client = client or Offers(now)
    return SourcingService(client, list(client.values), clock=lambda: now, timeout_seconds=.02, **kw)


async def test_worked_example_and_custom_totals_are_from_live_data(now):
    client = Offers(now)
    sourcing = service(now, client, concurrency=2)
    data = request(now).model_dump()
    data["lines"].append({**data["lines"][0], "client_line_id": "clips", "quantity": 2})
    data["line_policies"] = {"urgent": "fastest_by_deadline", "clips": "cheapest_flexible"}
    result = await sourcing.compare(CompareRequest(**data))
    assert not result["comparison_incomplete"]
    assert [o["lines"][0]["seller_id"] for o in result["options"]] == ["fast", "on-time", "cheap", "fast"]
    custom = result["options"][3]
    assert custom["parts_subtotal_cents"] == 24000
    assert custom["all_parts_eta"] == (now + timedelta(days=8)).isoformat().replace("+00:00", "Z")
    assert client.peak <= 2 and len(client.calls) == 6
    client.values["on-time"] = (5000, 3, 3)
    changed = await sourcing.compare(request(now))
    assert changed["options"][2]["lines"][0]["seller_id"] == "on-time"


async def test_ties_use_cost_then_seller_id_and_do_not_depend_on_response_order(now):
    client = Offers(now)
    client.values = {"z": (100, 1, 10), "a": (100, 1, 10), "b": (200, 1, 10)}
    result = await service(now, client).compare(request(now))
    assert all(o["lines"][0]["seller_id"] == "a" for o in result["options"])


async def test_missing_hard_deadline_does_not_restrict_flexible(now):
    result = await service(now).compare(request(now, hard_deadline=None, preferred_by=now + timedelta(hours=1)))
    assert [o["complete"] for o in result["options"]] == [False, False, True]
    assert result["options"][0]["lines"][0]["reason_code"] == "HARD_DEADLINE_REQUIRED"
    assert result["options"][2]["lines"][0]["seller_id"] == "cheap"


async def test_deadline_miss_and_stock_are_incomplete_without_fake_basket_totals(now):
    result = await service(now).compare(request(now, hard_deadline=now + timedelta(hours=1)))
    hard = result["options"][0]
    assert not hard["complete"] and hard["parts_subtotal_cents"] is None and hard["all_parts_eta"] is None
    assert hard["lines"][0]["reason_code"] == "NO_OFFER_BEFORE_DEADLINE"
    result = await service(now).compare(request(now, quantity=7))
    assert all(not o["complete"] for o in result["options"])
    assert all(o["lines"][0]["reason_code"] == "INSUFFICIENT_STOCK" for o in result["options"])


@pytest.mark.parametrize("override,code", [
    ({"unit_price_cents": None}, "INVALID_PRICE"), ({"unit_price_cents": 0}, "INVALID_PRICE"),
    ({"unit_price_cents": True}, "INVALID_QUOTE"), ({"currency": "EUR"}, "UNSUPPORTED_CURRENCY"),
    ({"part_id": "wrong"}, "INVALID_QUOTE_IDENTITY"), ({"quoted_at": None}, "INVALID_QUOTE_TIME"),
    ({"estimated_delivery_at": "2030-01-02T00:00:00"}, "INVALID_QUOTE"),
    ({"available_quantity": 0}, "OUT_OF_STOCK"),
])
async def test_invalid_offers_have_stable_exclusions(now, override, code):
    client = Offers(now); client.overrides["fast"] = override
    result = await service(now, client).compare(request(now))
    assert {"seller_id": "fast", "code": code} in result["exclusions"]["urgent"]
    assert result["options"][0]["lines"][0]["seller_id"] != "fast"


async def test_timeout_is_bounded_and_marks_remaining_options_provisional(now):
    client = Offers(now); client.fail.add("fast")
    result = await asyncio.wait_for(service(now, client).compare(request(now)), .2)
    assert result["comparison_incomplete"] and result["options"][0]["complete"]
    assert {"seller_id": "fast", "code": "SELLER_UNAVAILABLE"} in result["exclusions"]["urgent"]


async def test_validate_accepts_cheaper_earlier_and_does_not_rerank(now):
    client = Offers(now); sourcing = service(now, client)
    selected = SourcingOption(**(await sourcing.compare(request(now)))["options"][1])
    client.values["on-time"] = (8000, 2, 10)
    client.values["cheap"] = (1, 1, 100)
    client.calls.clear()
    result = await sourcing.validate(selected)
    assert result["parts_subtotal_cents"] == 8000
    assert result["lines"][0]["seller_id"] == "on-time" and client.calls == [("on-time", "bumper")]


@pytest.mark.parametrize("changed", [(8501, 3, 10), (8500, 4, 10), (8500, 3, 0)])
async def test_validate_requires_review_on_changed_price_eta_or_stock(now, changed):
    client = Offers(now); sourcing = service(now, client)
    selected = SourcingOption(**(await sourcing.compare(request(now)))["options"][1])
    client.values["on-time"] = changed
    with pytest.raises(SourcingError) as error: await sourcing.validate(selected)
    assert (error.value.status, error.value.code) == (409, "PLAN_CHANGED")


async def test_validate_unavailable_is_503_instead_of_false_plan_change(now):
    client = Offers(now); sourcing = service(now, client)
    selected = SourcingOption(**(await sourcing.compare(request(now)))["options"][1])
    client.fail.add("on-time")
    with pytest.raises(SourcingError) as error: await sourcing.validate(selected)
    assert error.value.status == 503


@pytest.mark.parametrize("change", ["duplicate", "too_many", "bad_quantity", "naive_date", "bad_policies"])
def test_input_boundaries(now, change):
    data = request(now).model_dump()
    if change == "duplicate": data["lines"] *= 2
    if change == "too_many": data["lines"] *= 21
    if change == "bad_quantity": data["lines"][0]["quantity"] = True
    if change == "naive_date": data["lines"][0]["preferred_by"] = "2030-01-01T00:00:00"
    if change == "bad_policies": data["line_policies"] = {"unknown": "cheapest_flexible"}
    with pytest.raises(ValidationError): CompareRequest(**data)


async def test_http_compare_validate_contract_has_no_reservation_or_database_writes(now):
    app = create_app(Settings(_env_file=None, database_url="sqlite+aiosqlite:///:memory:"))
    async with app.router.lifespan_context(app):
        app.state.sourcing = service(now)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://internal") as http:
            result = await http.post("/sourcing/compare", json=request(now).model_dump(mode="json"))
            assert result.status_code == 200
            selected = result.json()["options"][0]
            assert (await http.post("/sourcing/validate", json=selected)).status_code == 200
            app.state.sourcing.client.fail.add("fast")
            result = await http.post("/sourcing/validate", json=selected)
            assert result.status_code == 503 and result.json()["code"] == "SELLER_UNAVAILABLE"
            assert (await http.post("/sourcing/compare", json={"lines": []})).status_code == 422


async def test_fanout_timeout_includes_queue_and_is_shared_across_lines(now):
    client = Offers(now)
    client.fail.update(client.values)
    sourcing = SourcingService(client, list(client.values), concurrency=1, timeout_seconds=.02,
                               request_timeout_seconds=.03, clock=lambda: now)
    data = request(now).model_dump()
    data['lines'] *= 20
    data['lines'] = [{**line, 'client_line_id': f'line-{i}'} for i, line in enumerate(data['lines'])]
    result = await asyncio.wait_for(sourcing.compare(CompareRequest(**data)), .2)
    assert result['comparison_incomplete'] and client.peak == 1
    assert all(not o['complete'] for o in result['options'])


async def test_http_rejects_oversized_body_and_sanitizes_validation_errors(now):
    app = create_app(Settings(_env_file=None, database_url='sqlite+aiosqlite:///:memory:', sourcing_max_request_bytes=1024))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://internal') as http:
            result = await http.post('/sourcing/compare', content='x' * 1025)
            assert result.status_code == 413 and result.json()['code'] == 'REQUEST_TOO_LARGE'
            result = await http.post('/sourcing/compare', json={'secret': 'do-not-reflect'})
            assert result.status_code == 422 and result.json()['code'] == 'INVALID_REQUEST'
            assert 'do-not-reflect' not in result.text
