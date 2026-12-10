"""Shared fixtures for tests against a real PostgreSQL (TEST_DATABASE_URL)."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from alembic.config import Config
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from alembic import command
from app.db.session import create_session_factory
from app.services import projector

PROJECT_ROOT = Path(__file__).resolve().parents[2]
TABLES = (
    "activity_projections, workout_projections, plan_projections, weekly_progress, "
    "monthly_progress, processed_events, parked_plan_events, dead_letter_events, "
    "consumer_offsets, worker_heartbeats, user_sync, rebuild_runs"
)


@pytest.fixture(scope="session")
def pg_url() -> str:
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is not set")
    return url


@pytest.fixture(scope="session")
def pg_engine(pg_url: str) -> Iterator[Engine]:
    config = Config(str(PROJECT_ROOT / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", pg_url.replace("%", "%%"))
    command.upgrade(config, "head")
    engine = create_engine(pg_url)
    yield engine
    engine.dispose()


@pytest.fixture
def sessions(pg_engine: Engine) -> Iterator[sessionmaker[Session]]:
    with pg_engine.begin() as connection:
        connection.execute(text(f"TRUNCATE {TABLES}"))
    yield create_session_factory(pg_engine)


@pytest.fixture
def apply(sessions: sessionmaker[Session]):
    """Process one event dict (as consumed from `topic`) and return the outcome."""

    def _apply(event: dict[str, Any], topic: str | None = None) -> str:
        from tests.events import ACTIVITIES, PLANS

        topic = topic or (ACTIVITIES if event["event_type"].startswith("activity.") else PLANS)
        with sessions() as session:
            return projector.process(session, event, topic)

    return _apply
