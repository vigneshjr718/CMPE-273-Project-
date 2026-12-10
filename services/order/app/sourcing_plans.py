from datetime import datetime, timedelta, timezone
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import SourcingPlan
from app.schemas import (
    SourcingCompareRequest,
    SourcingCompareResponse,
)


PLAN_TTL_SECONDS = 300


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)

    return value.astimezone(timezone.utc)


async def save_comparison_plan(
    session: AsyncSession,
    owner_id: str,
    request: SourcingCompareRequest,
    comparison: SourcingCompareResponse,
) -> SourcingPlan:
    now = utc_now()

    plan = SourcingPlan(
        plan_id=f"plan-{uuid4()}",
        owner_id=owner_id,
        request_fingerprint="",
        cart=request.model_dump(mode="json"),
        options=comparison.model_dump(mode="json"),
        created_at=now,
        expires_at=now + timedelta(
            seconds=PLAN_TTL_SECONDS
        ),
    )

    session.add(plan)
    await session.flush()

    return plan


async def get_owned_plan(
    session: AsyncSession,
    owner_id: str,
    plan_id: str,
) -> SourcingPlan | None:
    result = await session.execute(
        select(SourcingPlan).where(
            SourcingPlan.plan_id == plan_id,
            SourcingPlan.owner_id == owner_id,
        )
    )

    plan = result.scalar_one_or_none()

    if plan is None:
        return None

    if as_utc(plan.expires_at) <= utc_now():
        return None

    return plan