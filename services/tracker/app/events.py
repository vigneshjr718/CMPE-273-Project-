"""Decoding of incoming Kafka events.

PROVISIONAL: neither contracts/envelope.schema.json, contracts/events/order.created.json (A)
nor contracts/events/workflow.*.json (B) exist yet. This parser accepts:
  - B's workflow envelope as implemented on B's coordinator branch (top-level order_id +
    state_version), and
  - A's order.created as in B's draft example (order_id only inside payload) OR with a
    top-level order_id (proposed in contracts/events/topics.md).
Tighten this once the contracts land.
"""
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

# Same identifier rule as B (contracts/events/*.schema.json): ^[A-Za-z0-9_.:-]+$, max 128.
ORDER_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}")


class InvalidEvent(ValueError):
    """The message cannot be interpreted. It is never applied."""


@dataclass(frozen=True)
class Event:
    event_id: str
    event_type: str
    producer: str
    schema_version: int
    occurred_at: datetime
    order_id: str
    state_version: int | None
    payload: dict[str, Any]


TIMING_MODES = {"HARD", "FLEXIBLE"}
CURRENCY = re.compile(r"[A-Z]{3}")
# order.created versions this tracker understands. v2 (customer sourcing, PartStream final
# design agreement section 6) keeps every v1 line field and adds the approved terms below.
ORDER_CREATED_VERSIONS = {1, 2}


@dataclass(frozen=True)
class ApprovedTerms:
    """What the customer approved for one line (an estimate, not a seller fact)."""
    policy: str | None = None
    timing_mode: str | None = None
    preferred_by: datetime | None = None
    hard_deadline: datetime | None = None
    approved_seller_id: str | None = None
    max_unit_price_cents: int | None = None
    currency: str | None = None
    latest_acceptable_delivery_at: datetime | None = None

    def is_empty(self) -> bool:
        return all(getattr(self, name) is None for name in self.__dataclass_fields__)


NO_TERMS = ApprovedTerms()


@dataclass(frozen=True)
class CreationLine:
    line_id: str
    part_id: str
    quantity: int
    needed_by: datetime
    terms: ApprovedTerms = NO_TERMS


def as_utc(value: datetime | None) -> datetime | None:
    """SQLite returns naive datetimes; everything the tracker stores is UTC."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def parse_datetime(value: Any) -> datetime:
    if not isinstance(value, str):
        raise InvalidEvent("timestamp must be an ISO-8601 string")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise InvalidEvent("invalid ISO-8601 timestamp") from error
    if parsed.tzinfo is None:
        raise InvalidEvent("timestamp must include a timezone offset")
    return parsed.astimezone(timezone.utc)


def _text(data: dict, key: str, max_length: int) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value.strip() or len(value) > max_length:
        raise InvalidEvent(f"{key} must be a non-empty string of at most {max_length} characters")
    return value


def _int(value: Any, key: str, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise InvalidEvent(f"{key} must be an integer >= {minimum}")
    return value


def decode(raw: bytes | None) -> Event:
    if raw is None:
        raise InvalidEvent("empty (tombstone) message")
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InvalidEvent("message is not UTF-8 JSON") from error
    if not isinstance(data, dict):
        raise InvalidEvent("envelope must be a JSON object")
    payload = data.get("payload")
    if not isinstance(payload, dict):
        raise InvalidEvent("payload must be a JSON object")

    top, inner = data.get("order_id"), payload.get("order_id")
    if top is not None and inner is not None and top != inner:
        raise InvalidEvent("envelope and payload order_id disagree")
    order_id = top if top is not None else inner
    if not isinstance(order_id, str) or not ORDER_ID.fullmatch(order_id):
        raise InvalidEvent("missing or malformed order_id")

    state_version = data.get("state_version")
    if state_version is not None:
        state_version = _int(state_version, "state_version", 0)

    return Event(
        event_id=_text(data, "event_id", 128),
        event_type=_text(data, "event_type", 80),
        producer=_text(data, "producer", 40),
        schema_version=_int(data.get("schema_version"), "schema_version", 1),
        occurred_at=parse_datetime(data.get("occurred_at")),
        order_id=order_id,
        state_version=state_version,
        payload=payload,
    )


def strict_terms(item: dict[str, Any]) -> ApprovedTerms:
    """Approved terms of an order.created v2 line. A's event is the authoritative record of
    what the customer approved, so a malformed one is rejected (dead-lettered), not guessed."""
    timing_mode = item.get("timing_mode")
    if timing_mode not in TIMING_MODES:
        raise InvalidEvent("timing_mode must be HARD or FLEXIBLE")
    hard_deadline = item.get("hard_deadline")
    if timing_mode == "HARD" and hard_deadline is None:
        raise InvalidEvent("a HARD line needs hard_deadline")
    currency = item.get("currency")
    if not isinstance(currency, str) or not CURRENCY.fullmatch(currency):
        raise InvalidEvent("currency must be a 3-letter code")
    return ApprovedTerms(
        policy=_text(item, "policy", 40),
        timing_mode=timing_mode,
        preferred_by=parse_datetime(item.get("preferred_by")),
        hard_deadline=None if hard_deadline is None else parse_datetime(hard_deadline),
        approved_seller_id=_text(item, "approved_seller_id", 128),
        max_unit_price_cents=_int(item.get("max_unit_price_cents"), "max_unit_price_cents", 1),
        currency=currency,
        latest_acceptable_delivery_at=parse_datetime(item.get("latest_acceptable_delivery_at")),
    )


def _lenient_datetime(value: Any) -> datetime | None:
    try:
        return None if value is None else parse_datetime(value)
    except InvalidEvent:
        return None


def lenient_terms(item: dict[str, Any]) -> ApprovedTerms:
    """Approved terms copied on B's events. Only a fallback until A's order.created arrives,
    so unreadable fields are dropped instead of failing the whole event."""
    def text(key, max_length):
        value = item.get(key)
        return value if isinstance(value, str) and value and len(value) <= max_length else None

    timing_mode = item.get("timing_mode")
    currency = item.get("currency")
    price = item.get("max_unit_price_cents")
    return ApprovedTerms(
        policy=text("policy", 40),
        timing_mode=timing_mode if timing_mode in TIMING_MODES else None,
        preferred_by=_lenient_datetime(item.get("preferred_by")),
        hard_deadline=_lenient_datetime(item.get("hard_deadline")),
        approved_seller_id=text("approved_seller_id", 128),
        max_unit_price_cents=price if isinstance(price, int) and not isinstance(price, bool)
        and price > 0 else None,
        currency=currency if isinstance(currency, str) and CURRENCY.fullmatch(currency) else None,
        latest_acceptable_delivery_at=_lenient_datetime(item.get("latest_acceptable_delivery_at")),
    )


def creation_lines(payload: dict[str, Any], schema_version: int = 1, *,
                   strict: bool = True) -> list[CreationLine]:
    """Lines of an order.created (strict) or of B's workflow.accepted copy (strict=False for
    the approved terms). v1 lines never carry terms; v1 parsing is unchanged."""
    if strict and schema_version not in ORDER_CREATED_VERSIONS:
        raise InvalidEvent(f"unsupported order.created schema_version {schema_version}")
    lines = payload.get("lines")
    if not isinstance(lines, list) or not lines:
        raise InvalidEvent("lines must be a non-empty list")
    result, seen = [], set()
    for item in lines:
        if not isinstance(item, dict):
            raise InvalidEvent("each line must be an object")
        terms = NO_TERMS
        if schema_version >= 2:
            terms = strict_terms(item) if strict else lenient_terms(item)
        line = CreationLine(
            line_id=_text(item, "line_id", 128),
            part_id=_text(item, "part_id", 128),
            quantity=_int(item.get("quantity"), "quantity", 1),
            needed_by=parse_datetime(item.get("needed_by")),
            terms=terms,
        )
        if line.line_id in seen:
            raise InvalidEvent("duplicate line_id")
        seen.add(line.line_id)
        result.append(line)
    return result
