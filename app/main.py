"""FastAPI application factory for the RunCloud Progress Service.

Run with: uvicorn --factory app.main:create_app
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import datetime

import httpx
from fastapi import FastAPI

from app.api.routes import auth, health, root
from app.api.schemas import ErrorResponse
from app.core.config import SERVICE_TITLE, SERVICE_VERSION, Settings, get_settings
from app.core.errors import register_exception_handlers
from app.core.logging import configure_logging
from app.core.middleware import RequestIdMiddleware
from app.core.security import create_token_validator
from app.db.session import create_db_engine, create_session_factory
from app.graphql.schema import build_router


def create_app(
    settings: Settings | None = None,
    *,
    auth_transport: httpx.BaseTransport | None = None,
    now: Callable[[], datetime] | None = None,
) -> FastAPI:
    """`auth_transport` lets tests serve OIDC metadata/JWKS without network access; `now` pins
    the clock for analytics that depend on today's date."""
    settings = settings or get_settings()
    configure_logging(settings.log_level)
    auth_http = httpx.Client(timeout=settings.auth_http_timeout_seconds, transport=auth_transport)

    engine = create_db_engine(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            engine.dispose()
            auth_http.close()

    app = FastAPI(
        title=f"RunCloud {SERVICE_TITLE}",
        version=SERVICE_VERSION,
        description=(
            "Aggregated running statistics, distance and pace trends, running frequency, "
            "training adherence and planned-versus-completed analytics. The analytics API is "
            "GraphQL at /graphql (POST, bearer token); REST serves health and operations."
        ),
        lifespan=lifespan,
        responses={500: {"model": ErrorResponse}},
    )
    app.state.settings = settings
    app.state.token_validator = create_token_validator(settings, auth_http)
    app.state.engine = engine
    app.state.session_factory = create_session_factory(engine)

    app.add_middleware(RequestIdMiddleware)
    register_exception_handlers(app)
    app.include_router(root.router)
    app.include_router(health.router)
    app.include_router(auth.router)
    app.include_router(build_router(settings, now=now) if now else build_router(settings))
    return app
