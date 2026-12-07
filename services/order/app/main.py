import asyncio
import re
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.config import Settings
from app.db import make_engine, make_sessions
from app.models import Order, OrderLine
from app.schemas import OrderCreateRequest, StoredOrder
from app.service import accept_order, as_stored
from app.auth import router as auth_router, require_customer, scoped_key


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
        app.state.auth_http = httpx.AsyncClient(timeout=10, follow_redirects=False)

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
                        # Keep the API available during Kafka outages.
                        # Pending outbox rows remain in the database.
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
    async def private_customer_responses(request: Request, call_next):
        response = await call_next(request)
        if request.url.path.startswith(("/auth/", "/orders", "/status/")):
            response.headers["Cache-Control"] = "no-store"
            response.headers["Referrer-Policy"] = "no-referrer"
        return response

    # Public catalog and UI assets.
    app.mount(
        "/assets",
        StaticFiles(directory=Path(__file__).parents[1] / "web"),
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

    @app.post(
        "/orders",
        response_model=StoredOrder,
        status_code=202,
    )
    async def create_order(
        request: OrderCreateRequest,
        http_request: Request,
        idempotency_key: str | None = Header(
            default=None,
            alias="Idempotency-Key",
        ),
    ):
        customer = await require_customer(http_request, mutation=True)
        owner_id = customer.user_id if customer else None
        key = scoped_key(idempotency_key or "", owner_id)
        for attempt in range(2):
            try:
                async with sessions.begin() as session:
                    result, _ = await accept_order(
                        session,
                        request,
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
    async def get_order(order_id: str, request: Request):
        customer = await require_customer(request)
        async with sessions() as session:
            order = await session.get(Order, order_id)

            if not order or order.owner_id != (customer.user_id if customer else None):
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
    async def get_status(order_id: str, request: Request):
        customer = await require_customer(request)
        # Same identifier rule and error body as D's status API. Validate before
        # the ownership lookup so malformed input isn't mistaken for missing data.
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", order_id):
            return JSONResponse(status_code=400, content={
                "code": "INVALID_ORDER_ID",
                "message": "order_id must be 1-128 characters of A-Z, a-z, 0-9, '_', '.', ':' or '-'.",
            })
        async with sessions() as session:
            order = await session.get(Order, order_id)
            if settings.auth_enabled:
                if not order or order.owner_id != customer.user_id:
                    raise HTTPException(404, "order not found")
            elif order and order.owner_id is not None:
                raise HTTPException(404, "order not found")
        try:
            upstream = await request.app.state.auth_http.get(
                settings.tracker_base_url.rstrip("/") + "/status/orders/" + order_id)
            if upstream.status_code not in {200, 400, 404, 503}:
                raise HTTPException(503, "Tracking is temporarily unavailable")
            headers = {}
            if "Retry-After" in upstream.headers:
                headers["Retry-After"] = upstream.headers["Retry-After"]
            return JSONResponse(upstream.json(), status_code=upstream.status_code, headers=headers)
        except (httpx.HTTPError, ValueError):
            raise HTTPException(503, "Tracking is temporarily unavailable") from None

    return app


app = create_app()
