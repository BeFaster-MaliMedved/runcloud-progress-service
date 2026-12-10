"""progress_db: analytics projections derived from other services' events (Milestone 6).

The Progress Service is a derived read model, never a source of truth:
- activity_projections mirror the Activity Service's normalized runs (runcloud.activities, or
  re-fetched over gRPC),
- plan_projections / workout_projections mirror the Training Plan Service's plans, workouts,
  completion and matching state (runcloud.training-plans + runcloud.workouts, or re-fetched
  through its internal API),
- weekly_progress / monthly_progress are volume aggregates recomputed for the affected periods
  whenever a projection changes,
- processed_events, parked_plan_events, dead_letter_events, consumer_offsets and rebuild_runs are
  the bookkeeping that makes consumption idempotent, ordered, observable and recoverable.
Only the fields analytics need are kept (no names, no raw payloads except dead letters).
"""

from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    Float,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class SchemaInfo(Base):
    """Created by migration 0001 (Milestone 1)."""

    __tablename__ = "schema_info"

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    service_name: Mapped[str] = mapped_column(String(64), nullable=False)
    initialized_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


def _created() -> Mapped[datetime]:
    return mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


def _updated() -> Mapped[datetime]:
    return mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


# ------------------------------------------------------------------------------- projections
class ActivityProjection(Base):
    """One normalized run (source: Activity Service). Deleted runs stay as tombstones so a late,
    older event cannot resurrect them."""

    __tablename__ = "activity_projections"
    __table_args__ = (
        UniqueConstraint("activity_id", name="uq_activity_projections_activity"),
        Index("ix_activity_projections_user_date", "user_key", "local_date"),
        CheckConstraint("distance_m >= 0", name="distance_not_negative"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    user_key: Mapped[str] = mapped_column(String(160), nullable=False)
    activity_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    activity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    local_date: Mapped[date] = mapped_column(Date, nullable=False)
    start_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    distance_m: Mapped[float] = mapped_column(Float, nullable=False)
    moving_duration_s: Mapped[float | None] = mapped_column(Float)
    elapsed_duration_s: Mapped[float | None] = mapped_column(Float)
    average_heart_rate: Mapped[int | None] = mapped_column(Integer)
    deleted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # Version of the source state this row reflects: the event's occurred_at, or the activity's
    # updated_at when re-fetched over gRPC. Older updates never overwrite newer state.
    source_updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = _created()
    updated_at: Mapped[datetime] = _updated()


class PlanProjection(Base):
    __tablename__ = "plan_projections"
    __table_args__ = (Index("ix_plan_projections_user", "user_key"),)

    plan_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    user_key: Mapped[str] = mapped_column(String(160), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    time_zone: Mapped[str] = mapped_column(String(64), nullable=False)
    start_date: Mapped[date] = mapped_column(Date, nullable=False)
    end_date: Mapped[date] = mapped_column(Date, nullable=False)
    activated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Highest plan version applied: events are applied strictly in version order.
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    updated_at: Mapped[datetime] = _updated()


class WorkoutProjection(Base):
    """One scheduled workout (source: Training Plan Service). Removed workouts are tombstones
    (`removed`), excluded from every metric, so they never count as missed."""

    __tablename__ = "workout_projections"
    __table_args__ = (
        UniqueConstraint("plan_id", "workout_id", name="uq_workout_projections_workout"),
        Index("ix_workout_projections_user_date", "user_key", "scheduled_date"),
        Index("ix_workout_projections_activity", "matched_activity_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    user_key: Mapped[str] = mapped_column(String(160), nullable=False)
    plan_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    workout_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    scheduled_date: Mapped[date] = mapped_column(Date, nullable=False)
    workout_type: Mapped[str] = mapped_column(String(16), nullable=False)
    planned_distance_m: Mapped[float | None] = mapped_column(Float)
    planned_duration_s: Mapped[int | None] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(16), nullable=False)  # planned / completed
    completion_source: Mapped[str | None] = mapped_column(String(16))  # manual / activity
    matched_activity_id: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    removed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    source_plan_version: Mapped[int] = mapped_column(Integer, nullable=False)
    updated_at: Mapped[datetime] = _updated()


# -------------------------------------------------------------------------------- aggregates
class WeeklyProgress(Base):
    """Running volume of one ISO week (Monday start, activity local dates). Pace inputs only
    count runs that have both a distance and a moving duration (moving pace)."""

    __tablename__ = "weekly_progress"

    user_key: Mapped[str] = mapped_column(String(160), primary_key=True)
    week_start: Mapped[date] = mapped_column(Date, primary_key=True)
    run_count: Mapped[int] = mapped_column(Integer, nullable=False)
    active_days: Mapped[int] = mapped_column(Integer, nullable=False)
    distance_m: Mapped[float] = mapped_column(Float, nullable=False)
    moving_duration_s: Mapped[float] = mapped_column(Float, nullable=False)
    elapsed_duration_s: Mapped[float] = mapped_column(Float, nullable=False)
    pace_distance_m: Mapped[float] = mapped_column(Float, nullable=False)
    pace_time_s: Mapped[float] = mapped_column(Float, nullable=False)
    # Runs whose pace time is their recorded (elapsed) duration: no moving time recorded.
    pace_elapsed_runs: Mapped[int] = mapped_column(Integer, nullable=False)
    planned_workouts: Mapped[int] = mapped_column(Integer, nullable=False)
    planned_distance_m: Mapped[float] = mapped_column(Float, nullable=False)
    completed_workouts: Mapped[int] = mapped_column(Integer, nullable=False)
    updated_at: Mapped[datetime] = _updated()


class MonthlyProgress(Base):
    __tablename__ = "monthly_progress"

    user_key: Mapped[str] = mapped_column(String(160), primary_key=True)
    year: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    month: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    run_count: Mapped[int] = mapped_column(Integer, nullable=False)
    active_days: Mapped[int] = mapped_column(Integer, nullable=False)
    distance_m: Mapped[float] = mapped_column(Float, nullable=False)
    moving_duration_s: Mapped[float] = mapped_column(Float, nullable=False)
    elapsed_duration_s: Mapped[float] = mapped_column(Float, nullable=False)
    pace_distance_m: Mapped[float] = mapped_column(Float, nullable=False)
    pace_time_s: Mapped[float] = mapped_column(Float, nullable=False)
    # Runs whose pace time is their recorded (elapsed) duration: no moving time recorded.
    pace_elapsed_runs: Mapped[int] = mapped_column(Integer, nullable=False)
    updated_at: Mapped[datetime] = _updated()


# ------------------------------------------------------------------------------ bookkeeping
class ProcessedEvent(Base):
    """Every consumed event id, written in the same transaction as its effect."""

    __tablename__ = "processed_events"

    event_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    topic: Mapped[str] = mapped_column(String(100), nullable=False)
    schema_version: Mapped[int] = mapped_column(Integer, nullable=False)
    user_key: Mapped[str] = mapped_column(String(160), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    outcome: Mapped[str] = mapped_column(String(32), nullable=False)
    processed_at: Mapped[datetime] = _created()

    __table_args__ = (Index("ix_processed_events_user_processed", "user_key", "processed_at"),)


class ParkedPlanEvent(Base):
    """A plan/workout event that arrived before an earlier version of its plan (the two topics
    are not ordered relative to each other). Applied as soon as the gap is filled."""

    __tablename__ = "parked_plan_events"
    __table_args__ = (
        UniqueConstraint("plan_id", "plan_version", name="uq_parked_plan_version"),
        Index("ix_parked_plan_events_user", "user_key"),
    )

    event_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    plan_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    plan_version: Mapped[int] = mapped_column(Integer, nullable=False)
    user_key: Mapped[str] = mapped_column(String(160), nullable=False)
    topic: Mapped[str] = mapped_column(String(100), nullable=False)
    envelope: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    parked_at: Mapped[datetime] = _created()


class DeadLetterEvent(Base):
    """A message that can never be processed (invalid envelope/payload, unknown schema version,
    or still failing after the retry budget). Skipped, kept here for inspection and replay."""

    __tablename__ = "dead_letter_events"
    __table_args__ = (Index("ix_dead_letter_events_user", "user_key"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    topic: Mapped[str] = mapped_column(String(100), nullable=False)
    partition: Mapped[int] = mapped_column(Integer, nullable=False)
    offset: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_id: Mapped[str | None] = mapped_column(String(64))
    event_type: Mapped[str | None] = mapped_column(String(100))
    user_key: Mapped[str | None] = mapped_column(String(160))
    reason: Mapped[str] = mapped_column(String(32), nullable=False)  # invalid / failed
    error: Mapped[str] = mapped_column(String(1000), nullable=False)
    raw: Mapped[str] = mapped_column(Text, nullable=False)  # truncated, operators only
    created_at: Mapped[datetime] = _created()


class ConsumerOffset(Base):
    """Consumer position and lag per partition, recorded by the worker (freshness)."""

    __tablename__ = "consumer_offsets"

    topic: Mapped[str] = mapped_column(String(100), primary_key=True)
    partition: Mapped[int] = mapped_column(Integer, primary_key=True)
    committed_offset: Mapped[int] = mapped_column(BigInteger, nullable=False)  # next to read
    high_watermark: Mapped[int] = mapped_column(BigInteger, nullable=False)
    last_event_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = _updated()


class WorkerHeartbeat(Base):
    __tablename__ = "worker_heartbeats"

    name: Mapped[str] = mapped_column(String(64), primary_key=True)
    beat_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class UserSync(Base):
    """Per-user freshness: when this user's projections last changed and from what."""

    __tablename__ = "user_sync"

    user_key: Mapped[str] = mapped_column(String(160), primary_key=True)
    last_event_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_rebuilt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class RebuildRun(Base):
    __tablename__ = "rebuild_runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('running', 'completed', 'completed_with_errors', 'failed')",
            name="rebuild_status",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    source: Mapped[str] = mapped_column(String(16), nullable=False)  # services / kafka
    scope: Mapped[str] = mapped_column(String(200), nullable=False)  # "all" or a user key
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    users_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    users_done: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    users_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    activities: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    workouts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    mismatches: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    details: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    started_at: Mapped[datetime] = _created()
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
