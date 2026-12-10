"""Historical backfill and projection rebuild (docs/development/analytics-rebuild.md).

Source "services" (default; works whatever Kafka still retains):
- activity projections <- Activity Service over gRPC (ListActivities, purpose backfill),
- plan/workout projections <- Training Plan Service GET /internal/v1/progress/plans (replayed
  from its event store),
- aggregates <- recomputed from the projections,
- verification <- GetActivitySummary (gRPC) totals vs. the rebuilt projections.

Each user is rebuilt in ONE transaction under the same per-user lock the consumer uses, so a
user is never half-rebuilt and never mixed with a concurrent event. The merge is version-aware:
a row the consumer updated from a newer event than the fetched snapshot is kept (activities:
source_updated_at, plans: version), so a rebuild never moves analytics backwards. Users are
processed in bounded batches; a failing user is recorded and the run continues; rerunning is
idempotent. Progress and results are stored in rebuild_runs.

Source "kafka": replays the retained topics from the beginning into emptied projections. Only
safe when Kafka still holds the complete history (the earliest offset of every partition is 0);
otherwise it refuses, because Kafka retention is limited.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session, sessionmaker

from app.clients.activity_grpc import ActivityGrpcClient, SourceActivity
from app.clients.training import TrainingClient
from app.db.models import (
    ActivityProjection,
    PlanProjection,
    RebuildRun,
    UserSync,
    WorkoutProjection,
)
from app.domain.events import WorkoutData
from app.services import aggregates, projector

logger = logging.getLogger(__name__)
WINDOW_DAYS = 3 * 366 - 1  # the Activity Service's gRPC range limit
DISTANCE_EPSILON_M = 0.5


@dataclass
class UserResult:
    user_key: str
    activities: int = 0  # source activities fetched (and verified)
    workouts: int = 0
    kept_newer: int = 0
    mismatches: list[str] = field(default_factory=list)


def _windows(today: date, years: int) -> list[tuple[date, date]]:
    end, earliest = today + timedelta(days=1), today - timedelta(days=366 * years)
    windows = []
    while end >= earliest:
        start = max(earliest, end - timedelta(days=WINDOW_DAYS))
        windows.append((start, end))
        end = start - timedelta(days=1)
    return windows


def fetch_activities(
    client: ActivityGrpcClient, user_key: str, windows: list[tuple[date, date]], request_id: str
) -> dict[uuid.UUID, SourceActivity]:
    found: dict[uuid.UUID, SourceActivity] = {}
    for start, end in windows:
        for activity in client.list_activities(user_key, start, end, request_id=request_id):
            found[activity.activity_id] = activity
    return found


def rebuild_user(
    session_factory: sessionmaker[Session],
    activity_client: ActivityGrpcClient,
    training_client: TrainingClient,
    user_key: str,
    *,
    history_years: int,
    now: datetime | None = None,
) -> UserResult:
    now = now or datetime.now(UTC)
    request_id = f"rebuild-{uuid.uuid4()}"
    windows = _windows(now.date(), history_years)
    fetched_at = now
    # Fetch outside the transaction (network), apply inside it (short, locked).
    source_activities = fetch_activities(activity_client, user_key, windows, request_id)
    plans = training_client.user_plans(user_key)
    result = UserResult(user_key)

    with session_factory() as session:
        projector.lock_user(session, user_key)
        affected = projector.Affected()
        existing = {
            row.activity_id: row
            for row in session.scalars(
                select(ActivityProjection).where(ActivityProjection.user_key == user_key)
            )
        }
        result.activities = len(source_activities)
        for activity_id, source in source_activities.items():
            row = existing.get(activity_id)
            if row is not None and row.source_updated_at > source.updated_at:
                result.kept_newer += 1  # an event newer than the snapshot is already applied
                continue
            projector.upsert_activity(
                session,
                user_key,
                activity_id=activity_id,
                source=source.source,
                activity_type=source.activity_type,
                local_date=source.local_date,
                start_time=source.start_time,
                distance_m=source.distance_m,
                moving_duration_s=source.moving_duration_s,
                elapsed_duration_s=source.elapsed_duration_s,
                average_heart_rate=source.average_heart_rate,
                source_updated_at=source.updated_at,
                existing=row,
                affected=affected,
            )
        for activity_id, row in existing.items():
            # Gone at the source (and not re-created by a newer event since the fetch).
            if (
                activity_id not in source_activities
                and not row.deleted
                and row.source_updated_at <= fetched_at
            ):
                row.deleted = True
                row.source_updated_at = fetched_at

        for plan in plans:
            result.workouts += _apply_plan_snapshot(session, user_key, plan, result)

        session.flush()
        aggregates.recompute_all(session, user_key)
        session.merge(
            UserSync(
                user_key=user_key,
                last_rebuilt_at=now,
                last_processed_at=now,
                last_event_at=_last_event(session, user_key),
            )
        )
        session.commit()

    result.mismatches = verify_user(session_factory, activity_client, user_key, windows)
    return result


def _last_event(session: Session, user_key: str) -> datetime | None:
    row = session.get(UserSync, user_key)
    return row.last_event_at if row else None


def _apply_plan_snapshot(
    session: Session, user_key: str, snapshot: dict[str, Any], result: UserResult
) -> int:
    plan_id = uuid.UUID(snapshot["plan_id"])
    plan = session.get(PlanProjection, plan_id, with_for_update=True)
    if plan is not None and plan.user_key != user_key:
        raise ValueError("A plan snapshot belongs to another user.")
    if plan is not None and plan.version > snapshot["version"]:
        result.kept_newer += 1
        return 0
    if plan is None:
        plan = PlanProjection(plan_id=plan_id, user_key=user_key)
        session.add(plan)
    plan.status = snapshot["status"]
    plan.time_zone = snapshot["time_zone"]
    plan.start_date = date.fromisoformat(snapshot["start_date"])
    plan.end_date = date.fromisoformat(snapshot["end_date"])
    plan.activated_at = _ts(snapshot["activated_at"])
    plan.ended_at = _ts(snapshot["ended_at"])
    plan.version = snapshot["version"]
    session.flush()
    keep = set()
    affected = projector.Affected()
    for item in snapshot["workouts"]:
        completion = item["completion"]
        workout = WorkoutData(
            id=uuid.UUID(item["workout_id"]),
            date=date.fromisoformat(item["date"]),
            type=item["type"],
            distance_m=item["distance_m"],
            duration_s=item["duration_s"],
            status=item["status"],
            completion=(
                {"source": completion["source"], "activity_id": completion["activity_id"]}
                if completion
                else None
            ),
        )
        keep.add(workout.id)
        projector._upsert_workout(session, plan, workout, affected)
    for row in session.scalars(
        select(WorkoutProjection).where(WorkoutProjection.plan_id == plan_id)
    ):
        if row.workout_id not in keep:
            row.removed = True
            row.source_plan_version = plan.version
    # Out-of-order events this snapshot already contains are obsolete; later ones still apply.
    projector.clear_parked(session, plan_id, plan.version)
    projector._drain_parked(session, plan_id, affected)
    return len(keep)


def _ts(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def verify_user(
    session_factory: sessionmaker[Session],
    activity_client: ActivityGrpcClient,
    user_key: str,
    windows: list[tuple[date, date]],
) -> list[str]:
    """Compare the projection with the Activity Service's own totals (count and distance)."""
    count, distance = 0, 0.0
    for start, end in windows:
        summary = activity_client.summary(user_key, start, end)
        count += summary.activity_count
        distance += summary.total_distance_m
    earliest, latest = windows[-1][0], windows[0][1]
    with session_factory() as session:
        row = session.execute(
            select(func.count(), func.coalesce(func.sum(ActivityProjection.distance_m), 0.0)).where(
                ActivityProjection.user_key == user_key,
                ActivityProjection.deleted.is_(False),
                ActivityProjection.local_date >= earliest,
                ActivityProjection.local_date <= latest,
            )
        ).one()
    problems = []
    if row[0] != count:
        problems.append(f"activity count: projection {row[0]}, source {count}")
    if abs(row[1] - distance) > DISTANCE_EPSILON_M:
        problems.append(f"distance: projection {row[1]:.1f} m, source {distance:.1f} m")
    return problems


def rebuild(
    session_factory: sessionmaker[Session],
    activity_client: ActivityGrpcClient,
    training_client: TrainingClient,
    *,
    users: Iterable[str] | None,
    history_years: int,
    batch_size: int,
    on_progress: Callable[[RebuildRun], None] | None = None,
) -> RebuildRun:
    """Rebuild the given users, or everyone known to the source services (users=None)."""
    scope = "all" if users is None else ",".join(users)[:200]
    if users is None:
        keys = sorted(set(activity_client.user_keys()) | set(training_client.user_keys()))
    else:
        keys = sorted(set(users))
    with session_factory() as session:
        run = RebuildRun(
            source="services", scope=scope, status="running", users_total=len(keys), details={}
        )
        session.add(run)
        session.commit()
        run_id = run.id
    failures: dict[str, str] = {}
    mismatches: dict[str, list[str]] = {}
    totals = {"activities": 0, "workouts": 0, "kept_newer": 0, "done": 0}
    for offset in range(0, len(keys), batch_size):
        for user_key in keys[offset : offset + batch_size]:
            try:
                result = rebuild_user(
                    session_factory,
                    activity_client,
                    training_client,
                    user_key,
                    history_years=history_years,
                )
                totals["activities"] += result.activities
                totals["workouts"] += result.workouts
                totals["kept_newer"] += result.kept_newer
                if result.mismatches:
                    mismatches[user_key] = result.mismatches
            except Exception as exc:  # recorded; the run continues with the next user
                logger.exception("Rebuild of one user failed")
                failures[user_key] = f"{type(exc).__name__}: {str(exc)[:200]}"
            totals["done"] += 1
        with session_factory() as session:  # progress after every batch
            run = session.get(RebuildRun, run_id)
            assert run is not None
            run.users_done = totals["done"]
            run.users_failed = len(failures)
            run.activities = totals["activities"]
            run.workouts = totals["workouts"]
            run.mismatches = len(mismatches)
            session.commit()
            if on_progress:
                on_progress(run)
    with session_factory() as session:
        run = session.get(RebuildRun, run_id)
        assert run is not None
        run.status = "completed" if not failures and not mismatches else "completed_with_errors"
        # kept_newer: rows the consumer had already updated from events newer than the snapshot.
        run.details = {
            "failed_users": failures,
            "mismatches": mismatches,
            "kept_newer": totals["kept_newer"],
        }
        run.finished_at = datetime.now(UTC)
        session.commit()
        return run


# ----------------------------------------------------------------------------- Kafka replay
PROJECTION_TABLES = (
    "activity_projections, workout_projections, plan_projections, weekly_progress, "
    "monthly_progress, processed_events, parked_plan_events, user_sync"
)


class IncompleteHistory(Exception):
    pass


def check_complete_history(low_watermarks: dict[tuple[str, int], int]) -> None:
    truncated = {k: v for k, v in low_watermarks.items() if v > 0}
    if truncated:
        names = ", ".join(f"{t}[{p}] starts at {o}" for (t, p), o in sorted(truncated.items()))
        raise IncompleteHistory(
            "Kafka no longer holds the complete history (" + names + "). Rebuild from the "
            "services instead: python -m app.cli rebuild --all"
        )


def reset_projections(session: Session) -> None:
    session.execute(text(f"TRUNCATE {PROJECTION_TABLES}"))
    session.commit()
