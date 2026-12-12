import asyncio
import re
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.auth import (
    require_customer,
    router as auth_router,
    scoped_key,
)
from app.catalog import CatalogUnavailable, aggregate_catalog
from app.config import Settings
from app.db import make_engine, make_sessions
from app.models import Order, OrderLine
from app.schemas import (
    CatalogResponse,
    OrderCreateRequest,
    SourcingCompareRequest,
    SourcingCompareResponse,
    SourcingConfirmRequest,
    SourcingPlanResponse,
    SourcingValidateRequest,
    StoredOrder,
)
from app.service import (
    accept_order,
    accept_sourcing_order,
    as_stored,
    confirmation_fingerprint,
    replay_existing_order,
)
from app.sourcing_gateway import (
    SourcingGatewayError,
    compare as coordinator_compare,
    validate as coordinator_validate,
)
from app.sourcing_plans import (
    get_owned_plan,
    save_comparison_plan,
)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()

    engine = make_engine(
        settings.database_url.get_secret_value()
    )
    sessions = make_sessions(engine)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.sessions = sessions
        app.state.settings = settings
        app.state.auth_http = httpx.AsyncClient(
            timeout=10,
            follow_redirects=False,
        )

        relay_task = None

        if settings.kafka_enabled:

            async def relay_loop():
                while True:
                    try:
                        from app.outbox import publish_pending

                        await publish_pending(
                            sessions,
                            settings.kafka_bootstrap_servers,
                            True,
                        )
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        pass

                    await asyncio.sleep(2)

            relay_task = asyncio.create_task(relay_loop())

        yield

        if relay_task:
            relay_task.cancel()

            try:
                await relay_task
            except asyncio.CancelledError:
                pass

        await engine.dispose()
        await app.state.auth_http.aclose()

    app = FastAPI(
        title="PartStream Order Service",
        version="1.0.0",
        lifespan=lifespan,
    )

    app.include_router(auth_router)

    @app.middleware("http")
    async def private_customer_responses(
        request: Request,
        call_next,
    ):
        response = await call_next(request)

        if request.url.path.startswith(
            ("/auth/", "/orders", "/status/", "/sourcing/")
        ):
            response.headers["Cache-Control"] = "no-store"
            response.headers["Referrer-Policy"] = "no-referrer"

        return response

    app.mount(
        "/assets",
        StaticFiles(
            directory=Path(__file__).parents[1] / "web"
        ),
        name="customer-assets",
    )

    @app.get("/health")
    async def health():
        return {
            "service": "order",
            "status": "alive",
        }

    @app.get("/ready")
    async def ready():
        try:
            async with sessions() as session:
                await session.execute(
                    select(Order).limit(1)
                )

            return {
                "service": "order",
                "status": "ready",
            }

        except Exception:
            return JSONResponse(
                status_code=503,
                content={
                    "service": "order",
                    "status": "not_ready",
                },
            )

    @app.get("/")
    async def landing():
        return FileResponse(
            Path(__file__).parents[1] / "web" / "index.html"
        )

    @app.get(
        "/catalog",
        response_model=CatalogResponse,
    )
    async def catalog(
        search: str = Query(
            default="",
            max_length=100,
        ),
        category: str = Query(
            default="",
            max_length=60,
        ),
        limit: int = Query(
            default=20,
            ge=1,
            le=100,
        ),
        offset: int = Query(
            default=0,
            ge=0,
            le=100000,
        ),
    ):
        try:
            items, has_more, incomplete = await aggregate_catalog(
                settings=settings,
                search=search,
                category=category,
                limit=limit,
                offset=offset,
            )

        except CatalogUnavailable:
            return JSONResponse(
                status_code=503,
                content={
                    "code": "SELLER_UNAVAILABLE",
                    "message": (
                        "Seller catalog services are unavailable"
                    ),
                },
            )

        return CatalogResponse(
            items=items,
            limit=limit,
            offset=offset,
            has_more=has_more,
            incomplete=incomplete,
        )

    @app.post(
        "/sourcing/compare",
        response_model=SourcingPlanResponse,
    )
    async def compare_sourcing(
        body: SourcingCompareRequest,
        http_request: Request,
    ):
        customer = await require_customer(
            http_request,
            mutation=True,
        )

        if customer is None:
            return JSONResponse(
                status_code=401,
                content={
                    "code": "AUTH_REQUIRED",
                    "message": (
                        "Sign-in is required for sourcing comparison"
                    ),
                },
            )

        try:
            comparison = await coordinator_compare(
                http_request.app.state.auth_http,
                settings,
                body,
            )

        except SourcingGatewayError as exc:
            return JSONResponse(
                status_code=exc.status_code,
                content={
                    "code": exc.code,
                    "message": exc.message,
                },
            )

        async with sessions.begin() as session:
            plan = await save_comparison_plan(
                session=session,
                owner_id=customer.user_id,
                request=body,
                comparison=comparison,
            )

        return SourcingPlanResponse(
            plan_id=plan.plan_id,
            expires_at=plan.expires_at,
            **comparison.model_dump(),
        )

    @app.post(
        "/orders",
        response_model=StoredOrder,
        status_code=202,
    )
    async def create_order(
        body: OrderCreateRequest | SourcingConfirmRequest,
        http_request: Request,
        idempotency_key: str | None = Header(
            default=None,
            alias="Idempotency-Key",
        ),
    ):
        if isinstance(body, SourcingConfirmRequest):
            customer = await require_customer(
                http_request,
                mutation=True,
            )

            if customer is None:
                return JSONResponse(
                    status_code=401,
                    content={
                        "code": "AUTH_REQUIRED",
                        "message": (
                            "Sign-in is required to confirm an order"
                        ),
                    },
                )

            owner_id = customer.user_id
            key = scoped_key(
                idempotency_key or "",
                owner_id,
            )
            request_digest = confirmation_fingerprint(body)

            # Check idempotency before plan lookup or validation.
            async with sessions() as session:
                replay = await replay_existing_order(
                    session=session,
                    idempotency_key=key,
                    owner_id=owner_id,
                    request_digest=request_digest,
                )

            if replay is not None:
                return replay[0]

            async with sessions() as session:
                plan = await get_owned_plan(
                    session=session,
                    owner_id=owner_id,
                    plan_id=body.plan_id,
                )

            if plan is None:
                return JSONResponse(
                    status_code=404,
                    content={
                        "code": "PLAN_NOT_FOUND",
                        "message": (
                            "The sourcing plan was not found "
                            "or has expired"
                        ),
                    },
                )

            try:
                comparison = SourcingCompareResponse.model_validate(
                    plan.options
                )

                selected_option = next(
                    (
                        option
                        for option in comparison.options
                        if option.option_id == body.option_id
                    ),
                    None,
                )

                if selected_option is None:
                    return JSONResponse(
                        status_code=409,
                        content={
                            "code": "OPTION_NOT_FOUND",
                            "message": (
                                "The selected sourcing option "
                                "is invalid"
                            ),
                        },
                    )

                if not selected_option.complete:
                    return JSONResponse(
                        status_code=409,
                        content={
                            "code": "PLAN_INCOMPLETE",
                            "message": (
                                "The selected sourcing option "
                                "is incomplete"
                            ),
                        },
                    )

                validated = await coordinator_validate(
                    http_request.app.state.auth_http,
                    settings,
                    SourcingValidateRequest.model_validate(
                        selected_option.model_dump()
                    ),
                )

            except SourcingGatewayError as exc:
                return JSONResponse(
                    status_code=exc.status_code,
                    content={
                        "code": exc.code,
                        "message": exc.message,
                    },
                )

            try:
                async with sessions.begin() as session:
                    result, _ = await accept_sourcing_order(
                        session=session,
                        option=validated,
                        idempotency_key=key,
                        topic=settings.created_topic,
                        owner_id=owner_id,
                        request_digest=request_digest,
                    )

                return result

            except IntegrityError:
                async with sessions() as session:
                    replay = await replay_existing_order(
                        session=session,
                        idempotency_key=key,
                        owner_id=owner_id,
                        request_digest=request_digest,
                    )

                if replay is not None:
                    return replay[0]

                raise

        customer = await require_customer(
            http_request,
            mutation=True,
        )

        owner_id = customer.user_id if customer else None
        key = scoped_key(
            idempotency_key or "",
            owner_id,
        )

        for attempt in range(2):
            try:
                async with sessions.begin() as session:
                    result, _ = await accept_order(
                        session,
                        body,
                        key,
                        settings.created_topic,
                        owner_id,
                    )

                return result

            except IntegrityError:
                if attempt == 1:
                    raise

    @app.get(
        "/orders/{order_id}",
        response_model=StoredOrder,
    )
    async def get_order(
        order_id: str,
        request: Request,
    ):
        customer = await require_customer(request)

        async with sessions() as session:
            order = await session.get(Order, order_id)

            if not order or order.owner_id != (
                customer.user_id if customer else None
            ):
                raise HTTPException(
                    status_code=404,
                    detail="order not found",
                )

            lines = list(
                (
                    await session.scalars(
                        select(OrderLine).where(
                            OrderLine.order_id == order_id
                        )
                    )
                ).all()
            )

            return as_stored(order, lines)

    @app.get("/status/orders/{order_id}")
    async def get_status(
        order_id: str,
        request: Request,
    ):
        customer = await require_customer(request)

        if not re.fullmatch(
            r"[A-Za-z0-9_.:-]{1,128}",
            order_id,
        ):
            return JSONResponse(
                status_code=400,
                content={
                    "code": "INVALID_ORDER_ID",
                    "message": (
                        "order_id must be 1-128 characters of "
                        "A-Z, a-z, 0-9, '_', '.', ':' or '-'."
                    ),
                },
            )

        async with sessions() as session:
            order = await session.get(Order, order_id)

            if settings.auth_enabled:
                if not order or order.owner_id != customer.user_id:
                    raise HTTPException(
                        status_code=404,
                        detail="order not found",
                    )

            elif order and order.owner_id is not None:
                raise HTTPException(
                    status_code=404,
                    detail="order not found",
                )

        try:
            upstream = await request.app.state.auth_http.get(
                settings.tracker_base_url.rstrip("/")
                + "/status/orders/"
                + order_id
            )

            if upstream.status_code not in {
                200,
                400,
                404,
                503,
            }:
                raise HTTPException(
                    status_code=503,
                    detail="Tracking is temporarily unavailable",
                )

            headers = {}

            if "Retry-After" in upstream.headers:
                headers["Retry-After"] = (
                    upstream.headers["Retry-After"]
                )

            return JSONResponse(
                content=upstream.json(),
                status_code=upstream.status_code,
                headers=headers,
            )

        except (httpx.HTTPError, ValueError):
            raise HTTPException(
                status_code=503,
                detail="Tracking is temporarily unavailable",
            ) from None

    return app


app = create_app()