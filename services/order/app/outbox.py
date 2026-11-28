"""Best-effort Kafka relay.

The database outbox is the durable source of truth.
Kafka publishing uses at-least-once delivery.
"""

import asyncio
import json
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer
from sqlalchemy import select

from app.models import OutboxEvent


async def publish_pending(
    session_factory,
    bootstrap_servers: str,
    enabled: bool,
) -> int:
    if not enabled:
        return 0

    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        enable_idempotence=True,
    )

    await producer.start()

    published_count = 0

    try:
        async with session_factory.begin() as session:
            result = await session.scalars(
                select(OutboxEvent)
                .where(OutboxEvent.published_at.is_(None))
                .order_by(OutboxEvent.created_at)
                .limit(100)
            )

            rows = list(result.all())

            for row in rows:
                await producer.send_and_wait(
                    row.topic,
                    json_bytes(row.payload),
                    key=row.order_id.encode("utf-8"),
                )

                row.published_at = datetime.now(timezone.utc)
                published_count += 1

    finally:
        await producer.stop()

    return published_count


def json_bytes(payload: dict) -> bytes:
    return json.dumps(
        payload,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")