"""Every synthetic event used in the tests must match B's published event schemas, so the
fixtures cannot drift from the real producer (contracts/events/*.schema.json)."""
import json
from pathlib import Path

import jsonschema
import pytest

from tests import mock_events as ev
from tests.test_projection import _cancelled_original

CONTRACTS = Path(__file__).resolve().parents[3] / "contracts" / "events"


def _validator(name):
    path = CONTRACTS / name
    if not path.exists():
        pytest.skip(f"{path} not found")
    schema = json.loads(path.read_text(encoding="utf-8"))
    return jsonschema.Draft202012Validator(schema, format_checker=jsonschema.FormatChecker())


def _all_events():
    yield from ev.just_accepted()
    yield from ev.in_progress()[0]
    yield from ev.fulfilled()
    yield from ev.replaced()
    yield from ev.unfulfilled()
    yield from ev.reconciliation_required()
    yield from _cancelled_original("ord-fixture")[0]


def test_fixtures_match_published_schemas():
    validators = {ev.ORDER_TOPIC: _validator("order.created.schema.json"),
                  ev.WORKFLOW_TOPIC: _validator("workflow.events.schema.json")}
    checked = 0
    for topic, raw in _all_events():
        validators[topic].validate(json.loads(raw))
        checked += 1
    assert checked > 40


def test_top_level_order_id_variant_is_deliberately_outside_bs_schema():
    """The tracker tolerates A's proposed top-level order_id; B's intake does not (yet)."""
    _, raw = ev.order_created("ord-x", top_level_order_id=True)
    with pytest.raises(jsonschema.ValidationError):
        _validator("order.created.schema.json").validate(json.loads(raw))
