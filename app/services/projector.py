"""Applies consumed events to the projections, idempotently and in order.

One message = one database transaction containing: a per-user advisory lock (serializes with
rebuilds of the same user), the processed_events claim (duplicates are skipped), the projection
changes, the recomputed weekly/monthly aggregates of every affected period, and the user's
freshness record. The Kafka offset is committed only after that transaction (consumer.py).

Ordering:
- Activities: one topic keyed by user, so in order; additionally every projection row remembers
  the version of the source state it holds (`source_updated_at`), and an older event never
  overwrites newer state (redelivery, replays after a rebuild). Deleted runs stay as tombstones.
- Plans/workouts: two topics (runcloud.training-plans, runcloud.workouts) that are NOT ordered
  relative to each other. Every event carries its plan_version, so events are applied strictly
  in version order: an already-applied version is skipped, a version that arrives early is
  parked and applied as soon as the gap is filled.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import delete, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from app.db.models import (
    ActivityProjection,
    ParkedPlanEvent,
    PlanProjection,
    ProcessedEvent,
    UserSync,
    WorkoutProjection,
)
from app.domain import events as ev
from app.services import aggregates

logger = logging.getLogger(__name__)


@dataclass
class Affected:
    activity_dates: set[date] = field(default_factory=set)
    workout_dates: set[date] = field(default_factory=set)


def lock_user(session: Session, user_key: str) -> None:
    """Transaction-scoped lock per user (consumer vs. rebuild of the same user)."""
    session.execute(text("SELECT pg_advisory_xact_lock(hashtext(:k))"), {"k": user_key})


def process(session: Session, value: bytes | dict[str, Any] | None, topic: str) -> str:
    """Handle one message in one transaction. Returns the outcome (logs, tests)."""
    envelope = ev.parse_envelope(value)
    if envelope.event_type not in ev.HANDLED_TYPES:
        return "ignored"
    payload = ev.parse_payload(envelope)
    user_key = envelope.user_id

    lock_user(session, user_key)
    affected = Affected()
    if envelope.event_type in ev.ACTIVITY_TYPES:
        outcome = _claim(session, envelope, topic)
        if outcome is None:
            outcome = _apply_activity(session, envelope, payload, affected)
    else:
        outcome = _handle_plan_event(session, envelope, payload, topic, affected)
    if outcome == "duplicate":
        session.rollback()
        return outcome
    aggregates.recompute(
        session,
        user_key,
        activity_dates=affected.activity_dates,
        workout_dates=affected.workout_dates,
    )
    _touch_user(session, user_key, envelope.occurred_at)
    session.commit()
    return outcome


def _claim(
    session: Session, envelope: ev.Envelope, topic: str, outcome: str = "applied"
) -> str | None:
    claimed = session.execute(
        insert(ProcessedEvent)
        .values(
            event_id=envelope.event_id,
            event_type=envelope.event_type,
            topic=topic,
            schema_version=envelope.schema_version,
            user_key=envelope.user_id,
            occurred_at=envelope.occurred_at,
            outcome=outcome,
        )
        .on_conflict_do_nothing()
        .returning(ProcessedEvent.event_id)
    ).first()
    return None if claimed is not None else "duplicate"


def _touch_user(session: Session, user_key: str, occurred_at: datetime) -> None:
    now = datetime.now(UTC)
    statement = insert(UserSync).values(
        user_key=user_key, last_event_at=occurred_at, last_processed_at=now
    )
    session.execute(
        statement.on_conflict_do_update(
            index_elements=["user_key"],
            set_={
                "last_event_at": text("GREATEST(user_sync.last_event_at, excluded.last_event_at)"),
                "last_processed_at": now,
            },
        )
    )


# ------------------------------------------------------------------------------ activities
def _apply_activity(
    session: Session, envelope: ev.Envelope, payload: Any, affected: Affected
) -> str:
    user_key = envelope.user_id
    if isinstance(payload, ev.ActivityDeleted):
        row = _activity_row(session, payload.activity_id, user_key)
        if row is None:
            return "unknown_activity"  # never imported here: nothing to remove
        if row.source_updated_at > envelope.occurred_at:
            return "stale"
        if not row.deleted:
            affected.activity_dates.add(row.local_date)
        row.deleted = True
        row.source_updated_at = envelope.occurred_at
        return "applied"

    data: ev.ActivityData = payload.activity
    row = _activity_row(session, data.activity_id, user_key)
    if row is not None and (row.deleted or row.source_updated_at > envelope.occurred_at):
        return "stale"  # newer state (or a deletion) is already here
    upsert_activity(
        session,
        user_key,
        activity_id=data.activity_id,
        source=data.source,
        activity_type=data.activity_type,
        local_date=data.local_date,
        start_time=data.start_time,
        distance_m=data.distance_m or 0.0,
        moving_duration_s=data.moving_duration_s,
        elapsed_duration_s=data.elapsed_duration_s,
        average_heart_rate=data.average_heart_rate,
        source_updated_at=envelope.occurred_at,
        existing=row,
        affected=affected,
    )
    return "applied"


def _activity_row(
    session: Session, activity_id: uuid.UUID, user_key: str
) -> ActivityProjection | None:
    row = session.scalars(
        select(ActivityProjection)
        .where(ActivityProjection.activity_id == activity_id)
        .with_for_update()
    ).first()
    if row is not None and row.user_key != user_key:
        raise ev.InvalidEvent("The activity belongs to another user.")
    return row


def upsert_activity(
    session: Session,
    user_key: str,
    *,
    activity_id: uuid.UUID,
    source: str,
    activity_type: str,
    local_date: date,
    start_time: datetime,
    distance_m: float,
    moving_duration_s: float | None,
    elapsed_duration_s: float | None,
    average_heart_rate: int | None,
    source_updated_at: datetime,
    existing: ActivityProjection | None,
    affected: Affected,
    deleted: bool = False,
) -> None:
    if existing is None:
        existing = ActivityProjection(activity_id=activity_id, user_key=user_key)
        session.add(existing)
    elif not existing.deleted:
        affected.activity_dates.add(existing.local_date)  # the old period changes too
    existing.source = source
    existing.activity_type = activity_type
    existing.local_date = local_date
    existing.start_time = start_time
    existing.distance_m = distance_m
    existing.moving_duration_s = moving_duration_s
    existing.elapsed_duration_s = elapsed_duration_s
    existing.average_heart_rate = average_heart_rate
    existing.deleted = deleted
    existing.source_updated_at = source_updated_at
    if not deleted:
        affected.activity_dates.add(local_date)
    session.flush()


# ------------------------------------------------------------------------------ plans
def _handle_plan_event(
    session: Session, envelope: ev.Envelope, payload: Any, topic: str, affected: Affected
) -> str:
    plan = session.get(PlanProjection, payload.plan_id, with_for_update=True)
    if plan is not None and plan.user_key != envelope.user_id:
        raise ev.InvalidEvent("The plan belongs to another user.")
    current = plan.version if plan is not None else 0
    if payload.plan_version <= current:
        return _claim(session, envelope, topic, "stale") or "stale"  # already reflected
    if payload.plan_version > current + 1:
        # An earlier version (other topic) has not arrived yet: park until the gap is filled.
        if _claim(session, envelope, topic, "parked") is not None:
            return "duplicate"
        session.execute(
            insert(ParkedPlanEvent)
            .values(
                event_id=envelope.event_id,
                plan_id=payload.plan_id,
                plan_version=payload.plan_version,
                user_key=envelope.user_id,
                topic=topic,
                envelope=envelope.model_dump(mode="json"),
            )
            .on_conflict_do_nothing()
        )
        return "parked"
    if _claim(session, envelope, topic) is not None:
        return "duplicate"
    _apply_plan_event(session, envelope, payload, affected)
    _drain_parked(session, payload.plan_id, affected)
    return "applied"


def _drain_parked(session: Session, plan_id: uuid.UUID, affected: Affected) -> None:
    while True:
        plan = session.get(PlanProjection, plan_id)
        if plan is None:
            return
        parked = session.scalars(
            select(ParkedPlanEvent).where(
                ParkedPlanEvent.plan_id == plan_id,
                ParkedPlanEvent.plan_version == plan.version + 1,
            )
        ).first()
        if parked is None:
            return
        envelope = ev.parse_envelope(parked.envelope)
        _apply_plan_event(session, envelope, ev.parse_payload(envelope), affected)
        session.execute(
            text("UPDATE processed_events SET outcome = 'applied' WHERE event_id = :id"),
            {"id": parked.event_id},
        )
        session.delete(parked)
        session.flush()


def _apply_plan_event(
    session: Session, envelope: ev.Envelope, payload: Any, affected: Affected
) -> None:
    user_key = envelope.user_id
    kind = envelope.event_type
    if kind == "plan.created":
        content = payload.content
        plan = PlanProjection(
            plan_id=payload.plan_id,
            user_key=user_key,
            status="draft",
            time_zone=content.time_zone,
            start_date=content.start_date,
            end_date=content.end_date,
            version=payload.plan_version,
        )
        session.add(plan)
        session.flush()
        for workout in content.workouts:
            _upsert_workout(session, plan, workout, affected)
        return

    plan = session.get(PlanProjection, payload.plan_id)
    assert plan is not None  # version order guarantees plan.created came first
    plan.version = payload.plan_version
    if kind == "plan.activated":
        plan.status, plan.activated_at = "active", envelope.occurred_at
        affected.workout_dates.update(_plan_dates(session, plan.plan_id))
    elif kind in ("plan.archived", "plan.completed"):
        plan.status = "archived" if kind == "plan.archived" else "completed"
        plan.ended_at = envelope.occurred_at
        affected.workout_dates.update(_plan_dates(session, plan.plan_id))
    elif kind == "plan.restored":
        # The payload is the complete resulting schedule: everything else is removed.
        keep = {w.id for w in payload.workouts}
        for row in _workouts(session, plan.plan_id):
            if row.workout_id not in keep and not row.removed:
                row.removed = True
                row.source_plan_version = plan.version
                affected.workout_dates.add(row.scheduled_date)
        for workout in payload.workouts:
            _upsert_workout(session, plan, workout, affected)
    elif kind == "plan.proposal_applied":
        for workout_id in payload.removed_workout_ids:
            _remove_workout(session, plan, workout_id, affected)
        for workout in payload.upserted:
            _upsert_workout(session, plan, workout, affected)
    elif kind in ("workout.added", "workout.updated"):
        _upsert_workout(session, plan, payload.workout, affected)
    elif kind == "workout.rescheduled":
        row = _workout(session, plan, payload.workout_id)
        affected.workout_dates.update({row.scheduled_date, payload.to_date})
        row.scheduled_date = payload.to_date
        row.source_plan_version = plan.version
    elif kind == "workout.removed":
        _remove_workout(session, plan, payload.workout_id, affected)
    elif kind in ("workout.completed", "workout.activity_matched"):
        row = _workout(session, plan, payload.workout_id)
        row.status = "completed"
        row.completion_source = payload.completion.source
        row.matched_activity_id = (
            payload.activity_id if kind == "workout.activity_matched" else None
        )
        row.source_plan_version = plan.version
        affected.workout_dates.add(row.scheduled_date)
    elif kind == "workout.activity_unmatched":
        row = _workout(session, plan, payload.workout_id)
        row.status, row.completion_source, row.matched_activity_id = "planned", None, None
        row.source_plan_version = plan.version
        affected.workout_dates.add(row.scheduled_date)
    session.flush()


def _workouts(session: Session, plan_id: uuid.UUID) -> list[WorkoutProjection]:
    return list(
        session.scalars(select(WorkoutProjection).where(WorkoutProjection.plan_id == plan_id))
    )


def _plan_dates(session: Session, plan_id: uuid.UUID) -> set[date]:
    return {row.scheduled_date for row in _workouts(session, plan_id)}


def _workout(session: Session, plan: PlanProjection, workout_id: uuid.UUID) -> WorkoutProjection:
    row = session.scalars(
        select(WorkoutProjection).where(
            WorkoutProjection.plan_id == plan.plan_id, WorkoutProjection.workout_id == workout_id
        )
    ).first()
    if row is None:
        # Impossible when events are applied in version order; treat as a broken stream.
        raise ev.InvalidEvent(f"Unknown workout {workout_id} in plan {plan.plan_id}")
    return row


def _remove_workout(
    session: Session, plan: PlanProjection, workout_id: uuid.UUID, affected: Affected
) -> None:
    row = _workout(session, plan, workout_id)
    row.removed = True
    row.source_plan_version = plan.version
    affected.workout_dates.add(row.scheduled_date)


def _upsert_workout(
    session: Session, plan: PlanProjection, workout: ev.WorkoutData, affected: Affected
) -> None:
    row = session.scalars(
        select(WorkoutProjection).where(
            WorkoutProjection.plan_id == plan.plan_id, WorkoutProjection.workout_id == workout.id
        )
    ).first()
    if row is None:
        row = WorkoutProjection(user_key=plan.user_key, plan_id=plan.plan_id, workout_id=workout.id)
        session.add(row)
    else:
        affected.workout_dates.add(row.scheduled_date)
    completion = workout.completion if workout.status == "completed" else None
    row.scheduled_date = workout.date
    row.workout_type = workout.type
    row.planned_distance_m = workout.distance_m
    row.planned_duration_s = workout.duration_s
    row.status = workout.status
    row.completion_source = completion.source if completion else None
    row.matched_activity_id = (
        completion.activity_id if completion and completion.source == "activity" else None
    )
    row.removed = False
    row.source_plan_version = plan.version
    affected.workout_dates.add(workout.date)


def clear_parked(session: Session, plan_id: uuid.UUID, upto_version: int) -> None:
    session.execute(
        delete(ParkedPlanEvent).where(
            ParkedPlanEvent.plan_id == plan_id, ParkedPlanEvent.plan_version <= upto_version
        )
    )
