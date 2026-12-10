import logging
import re
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
import httpx

from app.api.health import router
from app.api.sourcing import router as sourcing_router, sourcing_error
from app.clients.seller_client import HttpQuoteClient
from app.sourcing import SourcingService, SourcingError
from app.config import Settings
from app.db import check_database, make_engine, make_sessions
from app.logging_config import configure_logging

REQUEST_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
logger = logging.getLogger("coordinator.http")


def create_app(settings: Settings | None = None, database_probe=None) -> FastAPI:
    settings = settings or Settings()
    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        engine = make_engine(settings.database_url.get_secret_value())
        app.state.sessions = make_sessions(engine)

        async def probe():
            await check_database(engine)

        app.state.database_probe = database_probe or probe
        http = httpx.AsyncClient(timeout=settings.seller_timeout_seconds, trust_env=False)
        app.state.sourcing = SourcingService(
            HttpQuoteClient(http, settings.seller_urls), list(settings.seller_urls),
            timeout_seconds=settings.seller_timeout_seconds, concurrency=settings.max_seller_concurrency,
            request_timeout_seconds=settings.sourcing_request_timeout_seconds,
        )
        try:
            yield
        finally:
            await http.aclose()
            await engine.dispose()

    app = FastAPI(title="PartStream Coordinator", version="0.2.0",
                  lifespan=lifespan)
    app.state.settings = settings

    @app.middleware("http")
    async def request_logging(request: Request, call_next):
        supplied = request.headers.get("X-Request-ID", "")
        request_id = supplied if REQUEST_ID.fullmatch(supplied) else str(uuid4())
        if request.url.path.startswith("/sourcing/"):
            chunks, size = [], 0
            async for chunk in request.stream():
                size += len(chunk)
                if size > settings.sourcing_max_request_bytes:
                    return JSONResponse(status_code=413, content={"code": "REQUEST_TOO_LARGE", "message": "Sourcing request is too large."})
                chunks.append(chunk)
            request._body = b"".join(chunks)
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        logger.info("http_request_completed", extra={
            "request_id": request_id, "status_code": response.status_code,
        })
        return response

    app.include_router(router)
    app.include_router(sourcing_router)
    app.add_exception_handler(SourcingError, sourcing_error)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request, error):
        return JSONResponse(status_code=422, content={"code": "INVALID_REQUEST", "message": "Check identifiers, quantities, dates and policies."})
    return app


app = create_app()
