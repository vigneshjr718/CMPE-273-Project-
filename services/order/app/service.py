import hashlib
import json
from datetime import timezone
from uuid import uuid4

from fastapi import HTTPException
from sqlalchemy import select

from app.models import Order, OrderLine, OutboxEvent
from app.schemas import (
    OrderCreateRequest,
    OrderCreatedPayload,
    SourcingOption,
    StoredOrder,
    StoredOrderLine,
    utc_now,
)


def fingerprint(request: OrderCreateRequest) -> str:
    body = json.dumps(
        request.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
    )

    return hashlib.sha256(body.encode()).hexdigest()


def sourcing_fingerprint(option: SourcingOption) -> str:
    body = json.dumps(
        option.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
    )

    return hashlib.sha256(body.encode()).hexdigest()


def as_stored(
    order: Order,
    lines: list[OrderLine],
) -> StoredOrder:
    def aware(value):
        return (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value
        )

    return StoredOrder(
        order_id=order.order_id,
        status=order.status,
        created_at=order.created_at,
        lines=[
            StoredOrderLine(
                line_id=line.line_id,
                part_id=line.part_id,
                quantity=line.quantity,
                needed_by=aware(line.needed_by),
            )
            for line in lines
        ],
    )


def _validate_idempotency_key(idempotency_key: str):
    if not idempotency_key or len(idempotency_key) > 256:
        raise HTTPException(
            status_code=400,
            detail=(
                "Idempotency-Key is required and must be "
                "1-256 characters"
            ),
        )


async def accept_order(
    session,
    request: OrderCreateRequest,
    idempotency_key: str,
    topic: str,
    owner_id: str | None = None,
) -> tuple[StoredOrder, bool]:
    _validate_idempotency_key(idempotency_key)

    digest = fingerprint(request)

    existing = await session.scalar(
        select(Order).where(
            Order.idempotency_key == idempotency_key
        )
    )

    if existing:
        if existing.owner_id != owner_id:
            raise HTTPException(
                status_code=409,
                detail="Idempotency-Key is unavailable",
            )

        if existing.request_fingerprint != digest:
            raise HTTPException(
                status_code=409,
                detail=(
                    "Idempotency-Key was already used with "
                    "a different payload"
                ),
            )

        lines = list(
            (
                await session.scalars(
                    select(OrderLine).where(
                        OrderLine.order_id == existing.order_id
                    )
                )
            ).all()
        )

        return as_stored(existing, lines), True

    now = utc_now()
    order_id = f"ord-{uuid4()}"

    lines = [
        OrderLine(
            line_id=f"{order_id}-line-{index}",
            order_id=order_id,
            part_id=line.part_id,
            quantity=line.quantity,
            needed_by=line.needed_by,
        )
        for index, line in enumerate(request.lines, start=1)
    ]

    order = Order(
        order_id=order_id,
        idempotency_key=idempotency_key,
        request_fingerprint=digest,
        status="PROCESSING",
        payload=request.model_dump(mode="json"),
        created_at=now,
        owner_id=owner_id,
    )

    payload = OrderCreatedPayload(
        order_id=order_id,
        lines=[
            StoredOrderLine(
                line_id=line.line_id,
                part_id=line.part_id,
                quantity=line.quantity,
                needed_by=line.needed_by,
            )
            for line in lines
        ],
    )

    event_id = str(uuid4())

    envelope = {
        "event_id": event_id,
        "event_type": "order.created",
        "schema_version": 1,
        "producer": "order",
        "occurred_at": now.isoformat(),
        "payload": payload.model_dump(mode="json"),
    }

    event = OutboxEvent(
        event_id=event_id,
        order_id=order_id,
        topic=topic,
        event_type="order.created",
        payload=envelope,
        created_at=now,
    )

    session.add(order)
    session.add_all(lines)
    session.add(event)

    await session.flush()

    return as_stored(order, lines), False


def _validate_complete_option(option: SourcingOption):
    if not option.complete:
        raise HTTPException(
            status_code=409,
            detail="PLAN_INCOMPLETE",
        )

    for line in option.lines:
        if (
            line.seller_id is None
            or line.unit_price_cents is None
            or line.currency != "USD"
            or line.estimated_delivery_at is None
        ):
            raise HTTPException(
                status_code=409,
                detail="PLAN_INCOMPLETE",
            )


async def accept_sourcing_order(
    session,
    option: SourcingOption,
    idempotency_key: str,
    topic: str,
    owner_id: str,
) -> tuple[StoredOrder, bool]:
    _validate_idempotency_key(idempotency_key)
    _validate_complete_option(option)

    digest = sourcing_fingerprint(option)

    existing = await session.scalar(
        select(Order).where(
            Order.idempotency_key == idempotency_key
        )
    )

    if existing:
        if existing.owner_id != owner_id:
            raise HTTPException(
                status_code=409,
                detail="Idempotency-Key is unavailable",
            )

        if existing.request_fingerprint != digest:
            raise HTTPException(
                status_code=409,
                detail=(
                    "Idempotency-Key was already used with "
                    "a different payload"
                ),
            )

        lines = list(
            (
                await session.scalars(
                    select(OrderLine).where(
                        OrderLine.order_id == existing.order_id
                    )
                )
            ).all()
        )

        return as_stored(existing, lines), True

    now = utc_now()
    order_id = f"ord-{uuid4()}"

    order_lines: list[OrderLine] = []
    event_lines: list[dict] = []

    for index, selected in enumerate(option.lines, start=1):
        line_id = f"{order_id}-line-{index}"

        order_lines.append(
            OrderLine(
                line_id=line_id,
                order_id=order_id,
                part_id=selected.part_id,
                quantity=selected.quantity,
                # The legacy needed_by field maps to the preferred date.
                needed_by=selected.preferred_by,
            )
        )

        timing_mode = (
            "FLEXIBLE"
            if selected.policy == "cheapest_flexible"
            else "HARD"
        )

        event_lines.append(
            {
                "line_id": line_id,
                "part_id": selected.part_id,
                "quantity": selected.quantity,
                "needed_by": selected.preferred_by.isoformat(),
                "policy": selected.policy,
                "timing_mode": timing_mode,
                "preferred_by": selected.preferred_by.isoformat(),
                "hard_deadline": (
                    selected.hard_deadline.isoformat()
                    if selected.hard_deadline is not None
                    else None
                ),
                "approved_seller_id": selected.seller_id,
                "max_unit_price_cents": selected.unit_price_cents,
                "currency": selected.currency,
                "latest_acceptable_delivery_at": (
                    selected.estimated_delivery_at.isoformat()
                ),
            }
        )

    event_id = str(uuid4())

    event_payload = {
        "order_id": order_id,
        "lines": event_lines,
    }

    envelope = {
        "event_id": event_id,
        "event_type": "order.created",
        "schema_version": 2,
        "producer": "order",
        "occurred_at": now.isoformat(),
        "payload": event_payload,
    }

    order = Order(
        order_id=order_id,
        idempotency_key=idempotency_key,
        request_fingerprint=digest,
        status="PROCESSING",
        payload=envelope,
        created_at=now,
        owner_id=owner_id,
    )

    event = OutboxEvent(
        event_id=event_id,
        order_id=order_id,
        topic=topic,
        event_type="order.created",
        payload=envelope,
        created_at=now,
    )

    session.add(order)
    session.add_all(order_lines)
    session.add(event)

    await session.flush()

    return as_stored(order, order_lines), False