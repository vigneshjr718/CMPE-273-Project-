from datetime import timedelta
from uuid import uuid4

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import select

from app.clients.reservations import ReservationReply, reservation_body
from app.consumers.order_created import accept_order
from app.models import AttemptRequest, LineAttempt, OutboxEvent, Workflow, WorkflowJob
from app.pollers.delivery_poller import DeliveryPoller
from app.clients.delivery import DeliveryReply
from app.saga.orchestrator import Coordinator
from app.saga.reconciliation import Reconciler
from app.saga.replacement import ReplacementCoordinator
from app.schemas import OrderCreatedEvent
from test_orchestrator import sessions, LocalTestLocks


def approved_event(now, *, flexible=False, count=1):
    policy = "cheapest_flexible" if flexible else "cheapest_by_deadline"
    lines = []
    for i in range(count):
        lines.append(dict(line_id=f"line-{i}", part_id=f"part-{i}", quantity=2,
            needed_by=now + timedelta(days=1), policy=policy,
            timing_mode="FLEXIBLE" if flexible else "HARD", preferred_by=now + timedelta(days=1),
            hard_deadline=None if flexible else now + timedelta(days=4), approved_seller_id="s2",
            max_unit_price_cents=8500, currency="USD", latest_acceptable_delivery_at=now + timedelta(days=3)))
    return OrderCreatedEvent.model_validate(dict(event_id=str(uuid4()), event_type="order.created",
        schema_version=2, producer="order", occurred_at=now,
        payload=dict(order_id="ord-approved", lines=lines)))


class ApprovedSeller:
    def __init__(self, now, sessions):
        self.now, self.sessions, self.calls, self.records = now, sessions, [], {}
        self.lose_reply = False
        self.reject_parts = set()
        self.lookup_missing = False
        self.price = 8000

    async def quote(self, *args):
        raise AssertionError("v2 fulfillment must not re-rank or request an unapproved supplier")

    async def reserve_request(self, seller, body, key):
        async with self.sessions() as session:
            attempt = (await session.scalars(select(LineAttempt).where(LineAttempt.operation_key == key))).one()
            saved = await session.get(AttemptRequest, attempt.attempt_id)
            assert saved.payload == body  # Exact request is visible BEFORE seller IO.
        self.calls.append((seller, dict(body), key))
        if key not in self.records:
            rejected = body["part_id"] in self.reject_parts
            self.records[key] = ReservationReply(seller_id=seller, operation_key=key,
                part_id=body["part_id"], quantity=body["quantity"], status="REJECTED" if rejected else "RESERVED",
                reason="PRICE_CHANGED" if rejected else None,
                reservation_id=None if rejected else "reservation-" + body["line_id"],
                estimated_delivery_at=None if rejected else self.now + timedelta(days=3),
                unit_price_cents=None if rejected else self.price, currency=None if rejected else "USD")
        if self.lose_reply: raise httpx.ReadError("reply lost after seller committed")
        return self.records[key]

    async def lookup(self, seller, key):
        return None if self.lookup_missing else self.records.get(key)

    async def cancel(self, *args):
        raise AssertionError("approved reservations must not be cancelled for automatic replacement")

    async def delivery(self, seller, reservation):
        original = next(r for r in self.records.values() if r.reservation_id == reservation)
        return DeliveryReply(seller_id=seller, operation_key=original.operation_key,
            reservation_id=reservation, part_id=original.part_id, quantity=original.quantity,
            status="IN_TRANSIT", status_version=1, estimated_delivery_at=self.now + timedelta(days=8))


def coordinator(sessions, seller, clock):
    return Coordinator(sessions, seller, ["s1", "s2", "s3"], lock=LocalTestLocks(),
                       workflow_topic="workflow.events", timeout_seconds=.1, clock=clock)


async def start(sessions, now, **kwargs):
    event = approved_event(now, **kwargs)
    await accept_order(event, sessions, workflow_topic="workflow.events")
    seller = ApprovedSeller(now, sessions)
    c = coordinator(sessions, seller, lambda: now)
    return c, seller, event


async def test_approved_seller_terms_are_durable_and_actual_price_is_separate(sessions, now):
    c, seller, event = await start(sessions, now)
    result = await c.run_order("ord-approved")
    assert result["status"] == "RESERVED" and result["lines"][0]["seller_id"] == "s2"
    assert result["lines"][0]["unit_price_cents"] == 8000
    assert result["lines"][0]["max_unit_price_cents"] == 8500
    body = seller.calls[0][1]
    assert body["max_unit_price_cents"] == 8500 and body["currency"] == "USD"
    assert body["needed_by"] == (now + timedelta(days=4)).isoformat()
    restarted = coordinator(sessions, seller, lambda: now)
    assert (await restarted.run_order("ord-approved"))["status"] == "RESERVED"
    assert len(seller.calls) == 1
    async with sessions() as session:
        workflow = await session.get(Workflow, "ord-approved")
        assert workflow.payload["lines"][0]["approved_seller_id"] == "s2"
        events = list(await session.scalars(select(OutboxEvent).order_by(OutboxEvent.state_version)))
        assert all(e.payload["schema_version"] == 2 for e in events)
        assert events[-1].payload["payload"]["unit_price_cents"] == 8000
        assert events[-1].payload["payload"]["max_unit_price_cents"] == 8500


async def test_definitive_changed_offer_preserves_other_reserved_lines(sessions, now):
    c, seller, _ = await start(sessions, now, count=2)
    seller.reject_parts.add("part-1")
    result = await c.run_order("ord-approved")
    assert result["status"] == "PLAN_CHANGED"
    assert [l["status"] for l in result["lines"]] == ["RESERVED", "PLAN_CHANGED"]
    assert result["lines"][1]["reason"] == "PRICE_CHANGED"
    await c.run_order("ord-approved")
    assert len(seller.calls) == 2 and {s for s, _, _ in seller.calls} == {"s2"}


@pytest.mark.parametrize("missing", [False, True])
async def test_lost_reply_restart_reconciles_original_key_and_identical_body(sessions, now, missing):
    c, seller, event = await start(sessions, now, flexible=True)
    seller.lose_reply = True
    assert (await c.run_order("ord-approved"))["lines"][0]["status"] == "UNKNOWN"
    seller.lose_reply = False; seller.lookup_missing = missing
    # Preferred date has passed; flexible reconciliation is still permitted.
    restarted = coordinator(sessions, seller, lambda: now + timedelta(days=2))
    result = await Reconciler(restarted).run_order("ord-approved")
    assert result["status"] == "RESERVED"
    assert all(call == seller.calls[0] for call in seller.calls)
    assert seller.calls[0][1]["needed_by"] is None
    assert len(seller.records) == 1
    async with sessions() as session:
        assert len(list(await session.scalars(select(LineAttempt)))) == 1


async def test_reconciled_rejection_never_returns_approved_line_to_selection(sessions, now):
    c, seller, _ = await start(sessions, now)
    seller.reject_parts.add("part-0"); seller.lose_reply = True
    await c.run_order("ord-approved")
    seller.lose_reply = False
    result = await Reconciler(c).run_order("ord-approved")
    assert result["status"] == "PLAN_CHANGED"
    await c.run_order("ord-approved")
    assert len(seller.calls) == 1


async def test_success_outside_approval_remains_uncertain_instead_of_zero_stock_rejection(sessions, now):
    c, seller, _ = await start(sessions, now)
    seller.price = 8501
    result = await c.run_order("ord-approved")
    assert result["lines"][0]["status"] == "UNKNOWN"
    assert len(seller.records) == 1 and len(seller.calls) == 1


@pytest.mark.parametrize("flexible", [True, False])
async def test_delivery_uses_hard_deadline_only_and_never_auto_replaces_v2(sessions, now, flexible):
    c, seller, _ = await start(sessions, now, flexible=flexible)
    await c.run_order("ord-approved")
    c.clock = lambda: now + timedelta(days=5)
    result = await DeliveryPoller(c, seller).run_order("ord-approved")
    assert result["lines"][0]["status"] == "RESERVED"
    assert result["lines"][0]["reason"] == (None if flexible else "DELIVERY_AFTER_DEADLINE")
    async with sessions() as session:
        latest = (await session.scalars(select(OutboxEvent).order_by(OutboxEvent.state_version.desc()))).first()
        assert latest.payload['payload']['unit_price_cents'] == 8000
        assert latest.payload['payload']['max_unit_price_cents'] == 8500
    await ReplacementCoordinator(c, seller).run_order("ord-approved")
    assert len(seller.calls) == 1


@pytest.mark.parametrize("mutation", ["missing_terms", "wrong_timing", "flexible_deadline", "bad_currency", "too_many", "v1_approval"])
def test_v2_cannot_lose_approval_or_change_timing_semantics(now, mutation):
    event = approved_event(now).model_dump(mode="json")
    line = event["payload"]["lines"][0]
    if mutation == "missing_terms": line.pop("approved_seller_id")
    if mutation == "wrong_timing": line["timing_mode"] = "FLEXIBLE"
    if mutation == "flexible_deadline": line.update(policy="cheapest_flexible", timing_mode="FLEXIBLE")
    if mutation == "bad_currency": line["currency"] = "EUR"
    if mutation == "too_many": event["payload"]["lines"] *= 21
    if mutation == "v1_approval": event["schema_version"] = 1
    with pytest.raises(ValidationError): OrderCreatedEvent(**event)


async def test_scheduler_parks_changed_plan_but_preserves_other_reservations(sessions, now):
    from app.workers.workflows import WorkflowScheduler
    c, seller, _ = await start(sessions, now)
    seller.reject_parts.add('part-0')
    await c.run_order('ord-approved')
    scheduler = WorkflowScheduler(c, None)
    assert await scheduler._finish('ord-approved') == 'parked'
    async with sessions() as session:
        job = await session.get(WorkflowJob, 'ord-approved')
        assert job.next_run_at is None and job.last_error == 'MANUAL_REVIEW_REQUIRED'


@pytest.mark.parametrize("flexible", [False, True])
@pytest.mark.parametrize("changed", [False, True])
async def test_real_approved_events_match_contract_and_publish(sessions, now, flexible, changed):
    import json
    from pathlib import Path
    from jsonschema import Draft202012Validator, FormatChecker
    from app.outbox.publisher import OutboxRelay
    from test_outbox import no_lock, RecordingPublisher

    c, seller, _ = await start(sessions, now, flexible=flexible)
    if changed:
        seller.reject_parts.add("part-0")
    await c.run_order("ord-approved")
    schema = json.loads((Path(__file__).resolve().parents[3] /
                         "contracts/events/workflow.events.schema.json").read_text())
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    async with sessions() as session:
        events = list(await session.scalars(select(OutboxEvent).order_by(OutboxEvent.state_version)))
    saved = [event.payload for event in events]
    for event in saved:
        validator.validate(event)
    assert not validator.is_valid({**saved[0], "schema_version": 3})
    assert not validator.is_valid({**saved[0], "schema_version": 1})
    from copy import deepcopy
    malformed = deepcopy(saved[0])
    malformed["payload"]["lines"][0].pop("approved_seller_id")
    assert not validator.is_valid(malformed)
    assert saved[-1]["event_type"] == ("line.plan_changed" if changed else "line.reserved")
    publisher = RecordingPublisher()
    assert await OutboxRelay(sessions, publisher, lock=no_lock).run_once() == len(saved)
    assert [json.loads(record.value) for record in publisher.records] == saved
    async with sessions() as session:
        assert all(event.published_at is not None for event in await session.scalars(select(OutboxEvent)))
