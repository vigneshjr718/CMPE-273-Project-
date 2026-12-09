"""Catalog, quotes, reservations and stock.

Every stock change is ONE transaction calling ONE DB function
(migrations/002_functions.sql, upgraded in 003). Reserve = idempotency claim +
conditional decrement (stock AND any approved price/currency/ETA terms) +
reservation insert, atomically.

ETAs come from the DB function seller_eta() (migration 003): now + lead time,
rounded up to the next whole UTC hour. Quotes and reserves use the same rule, so
an unchanged offer quoted a few seconds before confirmation reserves with the
same ETA unless an hour boundary is crossed.
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.engine import Connection, Engine

from app.config import Settings
from app.models import idempotency_records, inventory, reservations
from app.services.idempotency import request_hash, reserve_fingerprint_payload


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def estimated_delivery(settings: Settings, at: datetime | None = None) -> datetime:
    """Python mirror of the DB's seller_eta() for the seller-default lead time
    (used only where no DB call is made). Rounds UP to the next whole UTC hour."""
    t = (at or utc_now()).astimezone(timezone.utc) + timedelta(hours=settings.delivery_hours)
    floor = t.replace(minute=0, second=0, microsecond=0)
    return floor if t == floor else floor + timedelta(hours=1)


def compute_is_late(status: str, eta: datetime, needed_by: datetime | None) -> bool:
    """Late = an active (not delivered/cancelled) reservation whose ETA is after needed_by."""
    return status == "RESERVED" and needed_by is not None and eta > needed_by


def _as_uuid(value: uuid.UUID | str) -> uuid.UUID:
    return value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))


# ---- read helpers ---------------------------------------------------------------
_JOINED = (
    select(reservations, idempotency_records.c.status_version, idempotency_records.c.cancellation_receipt)
    .join(idempotency_records, idempotency_records.c.operation_key == reservations.c.operation_key)
)


def get_reservation_row(conn: Connection, reservation_id: uuid.UUID | str):
    """Reservation joined with its operation record (status_version, receipt)."""
    try:
        rid = _as_uuid(reservation_id)
    except ValueError:
        return None
    return conn.execute(_JOINED.where(reservations.c.reservation_id == rid)).mappings().first()


def reservation_view(row: Any, seller_id: str) -> dict[str, Any]:
    """Full internal view (GET /reservations/{id}; debugging and demos)."""
    return {
        "reservation_id": str(row["reservation_id"]),
        "seller_id": seller_id,
        "operation_key": row["operation_key"],
        "order_id": row["order_id"],
        "line_id": row["line_id"],
        "part_id": row["part_id"],
        "quantity": row["quantity"],
        "unit_price_cents": row["unit_price_cents"],
        "currency": row["currency"],
        "max_unit_price_cents": row["max_unit_price_cents"],
        "latest_acceptable_delivery_at": row["latest_acceptable_delivery_at"],
        "status": row["status"],
        "delivery_status": row["delivery_status"],
        "needed_by": row["needed_by"],
        "estimated_delivery_at": row["estimated_delivery_at"],
        "is_late": compute_is_late(row["status"], row["estimated_delivery_at"], row["needed_by"]),
        "status_version": row["status_version"],
        "cancellation_receipt": str(row["cancellation_receipt"]) if row["cancellation_receipt"] else None,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "cancelled_at": row["cancelled_at"],
        "delivered_at": row["delivered_at"],
    }


def reserved_reply(row: Any, seller_id: str) -> dict[str, Any]:
    """ReservationReply for a key that holds a (live or delivered) reservation.

    Operations reserved WITH approved terms also report the actual reserved unit
    price and currency (sprint contract). Legacy operations keep the legacy shape,
    so a pre-sprint coordinator (extra="forbid") still parses every reply it can get.
    """
    reply = {
        "seller_id": seller_id,
        "operation_key": row["operation_key"],
        "part_id": row["part_id"],
        "quantity": row["quantity"],
        "status": "RESERVED",
        "reservation_id": str(row["reservation_id"]),
        "estimated_delivery_at": row["estimated_delivery_at"],
        "reason": None,
    }
    if row.get("max_unit_price_cents") is not None:
        reply["unit_price_cents"] = row["unit_price_cents"]
        reply["currency"] = row["currency"]
    return reply


def rejected_reply(seller_id: str, key: str, part_id: str, quantity: int, reason: str) -> dict[str, Any]:
    return {
        "seller_id": seller_id,
        "operation_key": key,
        "part_id": part_id,
        "quantity": quantity,
        "status": "REJECTED",
        "reservation_id": None,
        "estimated_delivery_at": None,
        "reason": reason,
    }


# ---- catalog ------------------------------------------------------------------------
def _escape_like(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def catalog_page(engine: Engine, search: str | None, category: str | None,
                 limit: int, offset: int) -> dict[str, Any]:
    """Listed parts this seller carries: stored metadata only, never stock or price.
    Deterministic order (part_id) so the order service can page and merge."""
    where = ["i.listed"]
    params: dict[str, Any] = {"limit": limit + 1, "offset": offset}
    if search:
        params["pat"] = f"%{_escape_like(search)}%"
        where.append(
            "(i.part_id ILIKE :pat ESCAPE '\\' OR COALESCE(i.name, i.description) ILIKE :pat ESCAPE '\\'"
            " OR i.description ILIKE :pat ESCAPE '\\' OR COALESCE(i.category, '') ILIKE :pat ESCAPE '\\')"
        )
    if category:
        params["category"] = category
        where.append("lower(COALESCE(i.category, 'Uncategorized')) = lower(:category)")
    sql = text(
        "SELECT i.part_id, COALESCE(i.name, i.description) AS name, i.description,"
        " COALESCE(i.category, 'Uncategorized') AS category"
        f" FROM inventory i WHERE {' AND '.join(where)}"
        " ORDER BY i.part_id LIMIT :limit OFFSET :offset"
    )
    with engine.connect() as conn:
        rows = [dict(r) for r in conn.execute(sql, params).mappings().all()]
    return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}


# ---- quotes -----------------------------------------------------------------------
_QUOTE_SQL = text(
    "SELECT i.available_quantity, i.unit_price_cents, i.currency,"
    " seller_eta(now(), COALESCE(i.lead_time_hours, CAST(:lead AS numeric))) AS eta, now() AS quoted_at"
    " FROM inventory i WHERE i.part_id = :part_id"
)
_DEFAULT_ETA_SQL = text("SELECT seller_eta(now(), CAST(:lead AS numeric)) AS eta, now() AS quoted_at")


def quote(engine: Engine, settings: Settings, part_id: str) -> dict[str, Any]:
    """Advisory and read-only: holds nothing.

    Unknown part -> available_quantity 0 and (when price fields are on) a null
    price; the coordinator excludes it. The ETA uses the same seller_eta() rule
    as reserve, from the part's stored lead time or the seller default.
    """
    with engine.connect() as conn:
        row = conn.execute(_QUOTE_SQL, {"part_id": part_id, "lead": settings.delivery_hours}).mappings().first()
        if row is None:
            row = conn.execute(_DEFAULT_ETA_SQL, {"lead": settings.delivery_hours}).mappings().one()
            available, price = 0, None
        else:
            available, price = row["available_quantity"], row["unit_price_cents"]
    reply: dict[str, Any] = {
        "seller_id": settings.seller_id,
        "part_id": part_id,
        "available_quantity": available,
        "estimated_delivery_at": row["eta"],
    }
    if settings.quote_price_fields:
        reply.update({"unit_price_cents": price, "currency": "USD", "quoted_at": row["quoted_at"]})
    return reply


# ---- reserve ----------------------------------------------------------------------
@dataclass
class ReserveOutcome:
    result: str          # RESERVED | REPLAYED | REJECTED | KEY_REUSED | OPERATION_CANCELLED
    http_status: int
    error_code: str | None
    row: Any | None      # joined reservation row when one exists

    @property
    def committed_change(self) -> bool:
        """True only when THIS call changed durable state (matters for 'lost reply' faults)."""
        return self.result == "RESERVED"


_RESERVE_SQL = text(
    "SELECT result, http_status, error_code, reservation_id FROM seller_reserve("
    " :key, :hash, CAST(:body AS jsonb), :order_id, :line_id, :part_id, :qty,"
    " :needed_by, NULL, CAST(:new_id AS uuid),"
    " :max_price, :currency, CAST(:latest AS timestamptz), CAST(:lead AS numeric))"
)


def reserve(engine: Engine, settings: Settings, key: str, payload: dict[str, Any]) -> ReserveOutcome:
    """payload = ReservationRequest.model_dump(mode='json').

    With approved terms (max_unit_price_cents, currency, latest_acceptable_delivery_at)
    the DB function takes stock only if price <= max, currency matches and the
    freshly computed ETA <= latest; otherwise a definitive PRICE_CHANGED /
    ETA_CHANGED rejection is recorded for the key. Without terms: legacy behaviour.
    """
    fp = reserve_fingerprint_payload(payload)       # legacy requests hash exactly as before
    needed_by = datetime.fromisoformat(payload["needed_by"]) if payload.get("needed_by") else None
    latest = payload.get("latest_acceptable_delivery_at")
    with engine.begin() as conn:
        row = conn.execute(_RESERVE_SQL, {
            "key": key,
            "hash": request_hash(fp),
            "body": json.dumps(fp, sort_keys=True),
            "order_id": payload["order_id"],
            "line_id": payload["line_id"],
            "part_id": payload["part_id"],
            "qty": payload["quantity"],
            "needed_by": needed_by,
            "new_id": str(uuid.uuid4()),
            "max_price": payload.get("max_unit_price_cents"),
            "currency": payload.get("currency"),
            "latest": datetime.fromisoformat(latest) if latest else None,
            "lead": settings.delivery_hours,
        }).mappings().one()
        res = get_reservation_row(conn, row["reservation_id"]) if row["reservation_id"] else None
    return ReserveOutcome(row["result"], row["http_status"], row["error_code"], res)


# ---- inventory admin ----------------------------------------------------------------
_INVENTORY_COLUMNS = ("part_id", "name", "description", "category", "listed", "total_quantity",
                      "available_quantity", "reserved_quantity", "delivered_quantity",
                      "unit_price_cents", "currency", "lead_time_hours")


def _inventory_item(r: Any) -> dict[str, Any]:
    item = {k: r[k] for k in _INVENTORY_COLUMNS}
    item["name"] = r["name"] or r["description"]
    item["category"] = r["category"] or "Uncategorized"
    item["lead_time_hours"] = float(r["lead_time_hours"]) if r["lead_time_hours"] is not None else None
    return item


def list_inventory(engine: Engine, part_id: str | None = None) -> list[dict[str, Any]]:
    q = select(inventory).order_by(inventory.c.part_id)
    if part_id:
        q = q.where(inventory.c.part_id == part_id)
    with engine.connect() as conn:
        return [_inventory_item(r) for r in conn.execute(q).mappings().all()]


_UPSERT_SQL = text(
    "INSERT INTO inventory (part_id, description, name, category, unit_price_cents,"
    "                       total_quantity, available_quantity, lead_time_hours, listed)"
    " VALUES (:part_id, :description, :name, :category, :price, :qty, :qty,"
    "         CAST(:new_lead AS numeric), :listed)"
    " ON CONFLICT (part_id) DO UPDATE SET"
    "   total_quantity     = inventory.total_quantity     + EXCLUDED.total_quantity,"
    "   available_quantity = inventory.available_quantity + EXCLUDED.available_quantity,"
    "   description        = COALESCE(:new_description, inventory.description),"
    "   name               = COALESCE(:new_name, inventory.name),"
    "   category           = COALESCE(:new_category, inventory.category),"
    "   unit_price_cents   = COALESCE(:new_price, inventory.unit_price_cents),"
    "   lead_time_hours    = CASE WHEN :reset_lead THEN NULL"
    "                             ELSE COALESCE(CAST(:new_lead AS numeric), inventory.lead_time_hours) END,"
    "   listed             = COALESCE(:new_listed, inventory.listed),"
    "   updated_at         = now()"
)


def restock(engine: Engine, part_id: str, add_quantity: int, description: str | None,
            unit_price_cents: int | None, *, name: str | None = None, category: str | None = None,
            lead_time_hours: float | None = None, reset_lead_time: bool = False,
            listed: bool | None = None) -> dict[str, Any]:
    """Add units, create a part, or change stored offer data (price, lead time, metadata).

    Used by tests, benchmarks and demos: change a price or lead time here and the
    next quote/comparison changes with no code change. Stock is only ever ADDED;
    reservations are never touched.
    """
    with engine.begin() as conn:
        conn.execute(_UPSERT_SQL, {
            "part_id": part_id,
            "description": description or f"Demo part {part_id}",
            "name": name or description or f"Demo part {part_id}",
            "category": category,
            "price": unit_price_cents or 1000,
            "qty": add_quantity,
            "listed": bool(listed),
            "new_description": description,
            "new_name": name,
            "new_category": category,
            "new_price": unit_price_cents,
            "new_lead": lead_time_hours,
            "reset_lead": reset_lead_time,
            "new_listed": listed,
        })
    return list_inventory(engine, part_id)[0]
