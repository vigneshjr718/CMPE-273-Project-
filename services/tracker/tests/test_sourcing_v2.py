"""Customer sourcing (D-01): order.created v2 and approved-plan workflow events.

Covers v1-only replay, v2 replay, mixed v1+v2 streams, duplicates, out-of-order delivery,
PLAN_CHANGED, FLEXIBLE timing and the split between approved terms and actual reservation
facts. Runs on SQLite by default and on PostgreSQL with TRACKER_TEST_DATABASE_URL (see
tests/conftest.py). Also keeps services/tracker/examples/ in step with the real output.
"""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml
from sqlalchemy import select

from app.events import InvalidEvent
from app.models import TERM_COLUMNS, LineStatus
from app.projection import Outcome, Projector
from app.views import load_order_view
from tests import mock_events as ev
from tests.conftest import apply_all, snapshot
from tests.test_api import CONTRACT, validate

FIXTURES = Path(__file__).parent / "fixtures" / "sourcing"
EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
LONG_AFTER_EVERY_DATE = datetime(2027, 6, 1, tzinfo=timezone.utc)

URGENT_TERMS = {
    "policy": "fastest_by_deadline", "timing_mode": "HARD",
    "preferred_by": "2026-11-27T17:00:00Z", "hard_deadline": "2026-11-27T17:00:00Z",
    "approved_seller_id": "seller-1", "max_unit_price_cents": 12000, "currency": "USD",
    "latest_acceptable_delivery_at": "2026-11-24T18:00:00Z"}
CLIPS_TERMS = {
    "policy": "cheapest_flexible", "timing_mode": "FLEXIBLE",
    "preferred_by": "2026-11-26T17:00:00Z", "hard_deadline": None,
    "approved_seller_id": "seller-3", "max_unit_price_cents": 600, "currency": "USD",
    "latest_acceptable_delivery_at": "2026-12-01T18:00:00Z"}


@pytest.fixture(scope="module")
def contract():
    return yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))


async def view(sessions, order_id) -> dict:
    """The Status API body (same model the HTTP endpoint serializes)."""
    async with sessions() as session:
        result = await load_order_view(session, order_id)
    return result.model_dump(mode="json")


def line_of(body, line_id) -> dict:
    return next(line for line in body["lines"] if line["line_id"] == line_id)


def raw_event(raw: bytes, **changes) -> bytes:
    data = json.loads(raw)
    for key, value in changes.items():
        data[key] = value
    return json.dumps(data).encode()


def projector_at(sessions, now) -> Projector:
    return Projector(sessions, order_topic=ev.ORDER_TOPIC, workflow_topic=ev.WORKFLOW_TOPIC,
                     clock=lambda: now)


# ---------------------------------------------------------------- v1 unchanged
async def test_v1_only_replay_has_no_terms_and_is_deterministic(sessions, projector,
                                                                reference_sessions):
    stream = ev.in_progress("ord-v1-a")[0] + ev.fulfilled("ord-v1-b") + ev.replaced("ord-v1-c")
    assert set(await apply_all(projector, stream)) == {Outcome.APPLIED}
    async with sessions() as session:
        rows = list(await session.scalars(select(LineStatus)))
    assert rows and all(getattr(r, c) is None for r in rows for c in TERM_COLUMNS)
    assert all(r.reserved_unit_price_cents is None and r.reserved_currency is None for r in rows)

    body = await view(sessions, "ord-v1-b")
    assert body["status"] == "FULFILLED" and body["flags"]["terminal"]
    assert not body["flags"]["action_required"] and not body["flags"]["late"]
    for line in body["lines"]:
        assert line["approved_terms"] is None
        assert line["actual_reservation"]["unit_price_cents"] is None  # v1: no price reported

    # Same stream into an empty database gives the same read model (a full replay).
    from tests.conftest import make_projector
    await apply_all(make_projector(reference_sessions), stream)
    assert await snapshot(reference_sessions) == await snapshot(sessions)


async def test_v1_event_with_v2_fields_keeps_v1_meaning(sessions, projector):
    """schema_version decides: v2 fields on a v1 event are ignored, not half-applied."""
    lines = [dict(ev.V2_LINES[0], line_id="line-1")]
    await apply_all(projector, [ev.order_created("ord-v1-extra", lines)])
    body = await view(sessions, "ord-v1-extra")
    assert line_of(body, "line-1")["approved_terms"] is None


# ---------------------------------------------------------------- v2
async def test_v2_replay_projects_approved_terms_and_actual_facts(sessions, projector,
                                                                 reference_sessions, contract):
    events, _ = ev.v2_reserved()
    assert set(await apply_all(projector, events)) == {Outcome.APPLIED}
    body = await view(sessions, "ord-v2-reserved")
    validate(contract, "OrderStatus", body)
    assert body["status"] == "RESERVED"
    urgent, clips = line_of(body, "urgent"), line_of(body, "clips")
    assert urgent["approved_terms"] == URGENT_TERMS
    assert clips["approved_terms"] == CLIPS_TERMS
    # Actual seller facts, separate from what was approved (seller charged less: 11500 < 12000).
    assert urgent["actual_reservation"] == {
        "seller_id": "seller-1", "attempt_id": ev.attempt_uuid("att-u1"),
        "unit_price_cents": 11500, "currency": "USD",
        "estimated_delivery_at": "2026-11-24T17:00:00Z"}
    assert clips["actual_reservation"]["unit_price_cents"] == 550
    assert urgent["approved_terms"]["max_unit_price_cents"] == 12000  # not overwritten
    # needed_by stays exactly as received (for a FLEXIBLE line it is only the preferred date).
    assert clips["needed_by"] == "2026-11-26T17:00:00Z"

    from tests.conftest import make_projector
    await apply_all(make_projector(reference_sessions), events)
    assert await snapshot(reference_sessions) == await snapshot(sessions)


# ---------------------------------------------------------------- flat fields (v0.2.1)
# The customer UI (services/order/web/app.js) reads the approved terms at the line level and
# the reserved price on selected_seller. The tracker exposes them flat as well as nested.
FLAT_TERM_FIELDS = ("policy", "timing_mode", "preferred_by", "hard_deadline",
                    "max_unit_price_cents", "latest_acceptable_delivery_at")


def assert_flat_terms(line):
    terms = line["approved_terms"]
    for name in FLAT_TERM_FIELDS:
        assert name in line, name
        assert line[name] == (terms[name] if terms else None), name


async def test_v2_line_exposes_terms_and_reserved_price_flat(sessions, projector, contract):
    events, _ = ev.v2_reserved()
    await apply_all(projector, events)
    body = await view(sessions, "ord-v2-reserved")
    validate(contract, "OrderStatus", body)
    urgent, clips = line_of(body, "urgent"), line_of(body, "clips")
    for line in (urgent, clips):
        assert_flat_terms(line)
        assert (line["selected_seller"]["unit_price_cents"]
                == line["actual_reservation"]["unit_price_cents"])
    assert urgent["policy"] == "fastest_by_deadline" and urgent["timing_mode"] == "HARD"
    assert urgent["hard_deadline"] == "2026-11-27T17:00:00Z"
    assert urgent["max_unit_price_cents"] == 12000
    assert urgent["latest_acceptable_delivery_at"] == "2026-11-24T18:00:00Z"
    assert urgent["selected_seller"]["unit_price_cents"] == 11500
    # A FLEXIBLE line has no hard deadline, so the UI labels it by its preferred date.
    assert clips["timing_mode"] == "FLEXIBLE" and clips["hard_deadline"] is None
    assert clips["preferred_by"] == "2026-11-26T17:00:00Z"
    assert clips["selected_seller"]["unit_price_cents"] == 550


async def test_v1_line_flat_fields_are_null(sessions, projector, contract):
    await apply_all(projector, ev.fulfilled("ord-v1-flat"))
    body = await view(sessions, "ord-v1-flat")
    validate(contract, "OrderStatus", body)
    for line in body["lines"]:
        assert line["approved_terms"] is None
        assert all(line[name] is None for name in FLAT_TERM_FIELDS)
        assert line["selected_seller"]["unit_price_cents"] is None  # v1: no price reported


async def test_flat_price_is_null_until_the_seller_confirms(sessions, projector, contract):
    wf = ev.Workflow("ord-v2-flat", schema_version=2)
    await apply_all(projector, [
        ev.order_created_v2("ord-v2-flat"), wf.accepted(), wf.started(),
        wf.reserving("clips", "att-c1", "seller-3")])
    body = await view(sessions, "ord-v2-flat")
    validate(contract, "OrderStatus", body)
    clips = line_of(body, "clips")
    assert clips["selected_seller"]["seller_id"] == "seller-3"   # RESERVING
    assert clips["selected_seller"]["unit_price_cents"] is None  # not confirmed yet
    assert clips["actual_reservation"] is None
    assert_flat_terms(clips)
    assert clips["max_unit_price_cents"] == 600                  # approved limit is known

    await apply_all(projector, [
        wf.line("line.reserved", "clips", "RESERVED", "RESERVED", attempt_id="att-c1",
                seller_id="seller-3", unit_price_cents=590, currency="USD")])
    clips = line_of(await view(sessions, "ord-v2-flat"), "clips")
    assert clips["selected_seller"]["unit_price_cents"] == 590


async def test_mixed_v1_and_v2_stream(sessions, projector, reference_sessions):
    v1, _ = ev.in_progress("ord-mixed-v1")
    v2, _ = ev.v2_reserved("ord-mixed-v2")
    interleaved = [e for pair in zip(v1, v2) for e in pair] + v1[len(v2):] + v2[len(v1):]
    assert set(await apply_all(projector, interleaved)) == {Outcome.APPLIED}

    from tests.conftest import make_projector
    separate = make_projector(reference_sessions)
    await apply_all(separate, v1)
    await apply_all(separate, v2)
    for order_id in ("ord-mixed-v1", "ord-mixed-v2"):
        assert await view(sessions, order_id) == await view(reference_sessions, order_id)
    assert all(l["approved_terms"] is None
               for l in (await view(sessions, "ord-mixed-v1"))["lines"])
    assert line_of(await view(sessions, "ord-mixed-v2"), "urgent")["approved_terms"] == URGENT_TERMS


async def test_v2_duplicates_have_no_second_effect(sessions, projector):
    events, _ = ev.v2_reserved("ord-v2-dup")
    await apply_all(projector, events)
    before = await snapshot(sessions)
    assert set(await apply_all(projector, events)) == {Outcome.DUPLICATE}
    assert await snapshot(sessions) == before

    # A second creation (new event_id) with different terms must not rewrite the approval.
    changed = [dict(l, max_unit_price_cents=99999) for l in ev.V2_LINES]
    topic, raw = ev.order_created_v2("ord-v2-dup", changed)
    assert await projector.handle(topic, 0, 99, raw) == Outcome.DUPLICATE_CREATION
    body = await view(sessions, "ord-v2-dup")
    assert line_of(body, "urgent")["approved_terms"]["max_unit_price_cents"] == 12000


async def test_v2_out_of_order_creation_and_stale_events(sessions, projector,
                                                         reference_sessions):
    events, _ = ev.v2_reserved("ord-v2-ooo")
    creation, workflow = events[0], events[1:]
    # Workflow first: terms come from B's copy until A's creation arrives.
    await apply_all(projector, workflow[:1])
    async with sessions() as session:
        row = await session.get(LineStatus, ("ord-v2-ooo", "clips"))
        assert row.creation_source == "coordinator" and row.timing_mode == "FLEXIBLE"
    await apply_all(projector, workflow[1:] + [creation])

    from tests.conftest import make_projector
    await apply_all(make_projector(reference_sessions), events)  # in order
    assert await view(sessions, "ord-v2-ooo") == await view(reference_sessions, "ord-v2-ooo")
    async with sessions() as session:
        row = await session.get(LineStatus, ("ord-v2-ooo", "clips"))
        assert row.creation_source == "order"

    # A stale (older state_version) event cannot undo the reservation or its price.
    stale = workflow[3]  # urgent line.reserving, version 4 < current
    assert await projector.handle(ev.WORKFLOW_TOPIC, 0, 500,
                                  raw_event(stale[1], event_id="stale-copy")) == Outcome.STALE
    urgent = line_of(await view(sessions, "ord-v2-ooo"), "urgent")
    assert urgent["status"] == "RESERVED" and urgent["actual_reservation"]["unit_price_cents"] == 11500


async def test_reserved_before_reserving_keeps_actual_price(sessions, projector):
    """Kafka cannot reorder one partition, but a version gap can: reserved applies, the
    older reserving is stale, and the actual price stays."""
    events, _ = ev.v2_reserved("ord-v2-gap")
    reserving, reserved = events[4], events[5]
    assert await apply_all(projector, events[:4] + [reserved, reserving]) ==         [Outcome.APPLIED] * 5 + [Outcome.STALE]
    urgent = line_of(await view(sessions, "ord-v2-gap"), "urgent")
    assert urgent["status"] == "RESERVED"
    assert urgent["actual_reservation"]["unit_price_cents"] == 11500


# ---------------------------------------------------------------- PLAN_CHANGED
async def test_plan_changed_is_action_required_not_success(sessions, projector, contract):
    events, _ = ev.v2_plan_changed()
    await apply_all(projector, events)
    body = await view(sessions, "ord-v2-changed")
    validate(contract, "OrderStatus", body)
    assert body["status"] == "PLAN_CHANGED"
    assert body["flags"] == {"pending": True, "reconciliation_required": False,
                             "replaced": False, "terminal": False,
                             "action_required": True, "late": False}
    clips = line_of(body, "clips")
    assert clips["status"] == "PLAN_CHANGED" and clips["reason"] == "PRICE_CHANGED"
    assert clips["flags"]["action_required"] and not clips["flags"]["terminal"]
    assert clips["selected_seller"] is None and clips["actual_reservation"] is None
    assert clips["attempts"][-1]["outcome"] == "REJECTED"  # no stock taken by that attempt
    assert clips["approved_terms"] == CLIPS_TERMS          # what to show for review
    assert_flat_terms(clips)                               # the UI reads these flat
    urgent = line_of(body, "urgent")  # the real partial state is kept
    assert urgent["status"] == "RESERVED" and not urgent["flags"]["action_required"]
    assert urgent["actual_reservation"]["unit_price_cents"] == 12000


async def test_plan_changed_without_attempt(sessions, projector):
    """B parks a line before any reservation (e.g. APPROVED_SELLER_UNAVAILABLE)."""
    wf = ev.Workflow("ord-v2-park", schema_version=2)
    await apply_all(projector, [
        ev.order_created_v2("ord-v2-park"), wf.accepted(), wf.started(),
        wf.line("line.plan_changed", "urgent", "PLAN_CHANGED", "PLAN_CHANGED",
                reason="APPROVED_SELLER_UNAVAILABLE")])
    body = await view(sessions, "ord-v2-park")
    urgent = line_of(body, "urgent")
    assert urgent["flags"]["action_required"] and urgent["attempt_count"] == 0
    assert body["flags"]["action_required"] and not body["flags"]["terminal"]


# ---------------------------------------------------------------- FLEXIBLE timing
async def test_flexible_line_is_never_late_from_its_preferred_date(sessions):
    """The tracker clock is long past every preferred date; only B's reasons matter, and a
    deadline reason does not make a FLEXIBLE line late."""
    projector = projector_at(sessions, LONG_AFTER_EVERY_DATE)
    events, wf = ev.v2_reserved("ord-v2-flex")
    events += [
        # Delivered after preferred_by (2026-11-26) with no reason: on time by definition.
        wf.line("line.delivered", "clips", "DELIVERED", "RESERVED", attempt_id="att-c1",
                seller_id="seller-3", delivery_status="DELIVERED",
                delivered_at="2026-11-30T15:00:00+00:00", unit_price_cents=550, currency="USD"),
        # Contrast: B's deadline reason on the HARD line makes that line late.
        wf.line("line.delivery_delayed", "urgent", "RESERVED", "RECONCILIATION_REQUIRED",
                attempt_id="att-u1", seller_id="seller-1", reason="DELIVERY_AFTER_DEADLINE",
                delivery_status="IN_TRANSIT", unit_price_cents=11500, currency="USD"),
    ]
    await apply_all(projector, events)
    body = await view(sessions, "ord-v2-flex")
    clips, urgent = line_of(body, "clips"), line_of(body, "urgent")
    assert clips["status"] == "DELIVERED" and not clips["flags"]["late"]
    assert not clips["flags"]["reconciliation_required"]
    # The HARD line with B's deadline reason IS late (contrast).
    assert urgent["flags"]["late"] and urgent["flags"]["reconciliation_required"]
    assert body["flags"]["late"]


async def test_deadline_reason_on_flexible_line_is_not_late(sessions, projector):
    wf = ev.Workflow("ord-v2-flex2", schema_version=2)
    await apply_all(projector, [
        ev.order_created_v2("ord-v2-flex2"), wf.accepted(), wf.started(),
        wf.reserving("clips", "att-c1", "seller-3"),
        wf.line("line.reserved", "clips", "RESERVED", "RESERVED", attempt_id="att-c1",
                seller_id="seller-3", unit_price_cents=550, currency="USD",
                estimated_delivery_at="2026-11-30T17:00:00+00:00"),
        wf.line("line.delivery_delayed", "clips", "RESERVED", "RESERVED", attempt_id="att-c1",
                seller_id="seller-3", reason="DELIVERY_AFTER_DEADLINE")])
    clips = line_of(await view(sessions, "ord-v2-flex2"), "clips")
    assert not clips["flags"]["late"] and not clips["flags"]["reconciliation_required"]


async def test_v1_deadline_reason_still_counts_as_late(sessions, projector):
    """v1 needed_by is a hard deadline: unchanged reconciliation semantics, now also late."""
    await apply_all(projector, ev.replaced("ord-v1-late")[:7])  # up to line.delivery_delayed
    line = line_of(await view(sessions, "ord-v1-late"), "line-1")
    assert line["reason"] == "DELIVERY_AFTER_DEADLINE"
    assert line["flags"]["late"] and line["flags"]["reconciliation_required"]


# ---------------------------------------------------------------- approved vs actual
async def test_approved_currency_is_not_an_actual_price(sessions, projector):
    """B repeats the approved `currency` on every line event; without unit_price_cents it
    is not a seller fact, and a new attempt clears the previous attempt's price."""
    wf = ev.Workflow("ord-v2-split", schema_version=2)
    await apply_all(projector, [
        ev.order_created_v2("ord-v2-split"), wf.accepted(), wf.started(),
        wf.reserving("clips", "att-c1", "seller-3")])
    async with sessions() as session:
        row = await session.get(LineStatus, ("ord-v2-split", "clips"))
        assert row.currency == "USD" and row.reserved_currency is None
        assert row.reserved_unit_price_cents is None
    clips = line_of(await view(sessions, "ord-v2-split"), "clips")
    assert clips["actual_reservation"] is None  # RESERVING: not confirmed yet

    await apply_all(projector, [
        wf.line("line.reserved", "clips", "RESERVED", "RESERVED", attempt_id="att-c1",
                seller_id="seller-3", unit_price_cents=590, currency="USD"),
        wf.line("line.cancelled", "clips", "REPLACING", "PROCESSING", attempt_id="att-c1",
                seller_id="seller-3", reason="CUSTOMER_REVIEW"),
        wf.reserving("clips", "att-c2", "seller-3", replaces="att-c1")])
    async with sessions() as session:
        row = await session.get(LineStatus, ("ord-v2-split", "clips"))
        assert row.reserved_unit_price_cents is None  # belonged to the cancelled attempt
        assert row.max_unit_price_cents == 600


# ---------------------------------------------------------------- invalid v2
@pytest.mark.parametrize("change", [
    {"timing_mode": "SOMETIME"},
    {"hard_deadline": None},                    # HARD needs a hard deadline
    {"max_unit_price_cents": 0},
    {"currency": "usd"},
    {"preferred_by": "2026-11-27T17:00:00"},    # no timezone
    {"approved_seller_id": ""},
])
async def test_malformed_v2_creation_is_rejected_unapplied(sessions, projector, change):
    lines = [dict(ev.V2_LINES[0], **change), ev.V2_LINES[1]]
    topic, raw = ev.order_created_v2("ord-v2-bad", lines)
    with pytest.raises(InvalidEvent):
        await projector.handle(topic, 0, 0, raw)
    assert (await snapshot(sessions))["orders"] == []


async def test_unknown_order_created_version_is_rejected(sessions, projector):
    topic, raw = ev.order_created("ord-v3", ev.V2_LINES, schema_version=3)
    with pytest.raises(InvalidEvent, match="schema_version"):
        await projector.handle(topic, 0, 0, raw)


async def test_unreadable_terms_on_b_copy_do_not_block_progress(sessions, projector):
    """B's copy is only a fallback: a bad field there is dropped, the event still applies."""
    wf = ev.Workflow("ord-v2-lenient", schema_version=2,
                     lines=[dict(ev.V2_LINES[0], max_unit_price_cents="lots")])
    assert await apply_all(projector, [wf.accepted()]) == [Outcome.APPLIED]
    async with sessions() as session:
        row = await session.get(LineStatus, ("ord-v2-lenient", "urgent"))
        assert row.policy == "fastest_by_deadline" and row.max_unit_price_cents is None


# ---------------------------------------------------------------- B's published examples
async def test_bs_published_examples_project(sessions, projector, contract):
    creation = (FIXTURES / "order-created-v2.json").read_bytes()
    assert await projector.handle(ev.ORDER_TOPIC, 0, 0, creation) == Outcome.APPLIED
    example = json.loads((FIXTURES / "order-created-v2.json").read_text(encoding="utf-8"))
    body = await view(sessions, example["payload"]["order_id"])
    validate(contract, "OrderStatus", body)
    for sent in example["payload"]["lines"]:
        terms = line_of(body, sent["line_id"])["approved_terms"]
        assert terms["approved_seller_id"] == sent["approved_seller_id"]
        assert terms["timing_mode"] == sent["timing_mode"]
        assert terms["hard_deadline"] == sent["hard_deadline"]

    workflow = json.loads((FIXTURES / "workflow-events-v2.json").read_text(encoding="utf-8"))
    raws = [(ev.WORKFLOW_TOPIC, json.dumps(e).encode()) for e in workflow["events"]]
    assert set(await apply_all(projector, raws)) == {Outcome.APPLIED}
    expected = workflow["snapshot"]
    body = await view(sessions, expected["order_id"])
    validate(contract, "OrderStatus", body)
    assert body["status"] == expected["status"] == "PLAN_CHANGED"
    assert body["state_version"] == expected["state_version"]
    assert body["flags"]["action_required"] and not body["order_created_seen"]
    for want in expected["lines"]:
        got = line_of(body, want["line_id"])
        assert (got["status"], got["reason"]) == (want["status"], want["reason"])
        assert got["approved_terms"]["max_unit_price_cents"] == want["max_unit_price_cents"]
        actual = got["actual_reservation"]
        assert (actual["unit_price_cents"] if actual else None) == want["unit_price_cents"]


# ---------------------------------------------------------------- examples/
EXAMPLE_SCENARIOS = {
    "v1-legacy-fulfilled.json": (lambda: ev.fulfilled("ord-7f3c9a"), "ord-7f3c9a"),
    "v2-reserved.json": (lambda: ev.v2_reserved("ord-5c21e0")[0], "ord-5c21e0"),
    "v2-plan-changed.json": (lambda: ev.v2_plan_changed("ord-9a4b11")[0], "ord-9a4b11"),
}


@pytest.mark.parametrize("name", sorted(EXAMPLE_SCENARIOS))
async def test_examples_match_real_output(sessions, projector, contract, name):
    """services/tracker/examples/*.json are real Status API bodies. Regenerate with
    TRACKER_WRITE_EXAMPLES=1 after an intended change."""
    build, order_id = EXAMPLE_SCENARIOS[name]
    await apply_all(projector, build())
    body = await view(sessions, order_id)
    validate(contract, "OrderStatus", body)
    path = EXAMPLES / name
    if os.environ.get("TRACKER_WRITE_EXAMPLES") == "1":
        path.parent.mkdir(exist_ok=True)
        path.write_text(json.dumps(body, indent=2) + "\n", encoding="utf-8")
    assert json.loads(path.read_text(encoding="utf-8")) == body
