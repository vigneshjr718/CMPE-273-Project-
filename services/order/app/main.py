import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.config import Settings
from app.db import make_engine, make_sessions
from app.models import Order, OrderLine
from app.schemas import OrderCreateRequest, StoredOrder
from app.service import accept_order, as_stored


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

    app = FastAPI(
        title="PartStream Order Service",
        version="1.0.0",
        lifespan=lifespan,
    )
    # Public catalog and UI assets only; APIs keep their existing routes/contracts.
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
        idempotency_key: str | None = Header(
            default=None,
            alias="Idempotency-Key",
        ),
    ):
        for attempt in range(2):
            try:
                async with sessions.begin() as session:
                    result, _ = await accept_order(
                        session,
                        request,
                        idempotency_key or "",
                        settings.created_topic,
                    )

                return result

            except IntegrityError:
                if attempt == 1:
                    raise

    @app.get(
        "/orders/{order_id}",
        response_model=StoredOrder,
    )
    async def get_order(order_id: str):
        async with sessions() as session:
            order = await session.get(Order, order_id)

            if not order:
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

    return app


app = create_app()
