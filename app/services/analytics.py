"""Read-side analytics: every query is scoped to one user and a bounded date range, and runs a
fixed number of SQL statements (no per-row queries). Formulas: docs/architecture/
analytics-projections.md. Units: metres, seconds, seconds per km; null = not available.

"Today" matters for adherence (future workouts are not yet due) and is the date in the time zone
of the plan a workout belongs to; `now` is a parameter so results are reproducible in tests.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import select, text, tuple_
from sqlalchemy.orm import Session

from app.db.models import (
    ConsumerOffset,
    DeadLetterEvent,
    MonthlyProgress,
    ParkedPlanEvent,
    PlanProjection,
    UserSync,
    WeeklyProgress,
    WorkerHeartbeat,
)
from app.services.aggregates import COUNTED_WORKOUT_SQL, week_start

# A run counts "as planned" when its distance is within this share of the planned distance.
DISTANCE_TOLERANCE = 0.10


def pace(moving_s: float, distance_m: float) -> float | None:
    """Seconds per km from totals (distance-weighted); None without distance."""
    if distance_m <= 0 or moving_s <= 0:
        return None
    return moving_s / (distance_m / 1000)


def pct(part: float, whole: float) -> float | None:
    return None if whole <= 0 else round(part / whole * 100, 1)


def user_zone(session: Session, user_key: str) -> ZoneInfo:
    """The time zone of the user's active (else most recent) plan; UTC without a plan."""
    name = session.scalars(
        select(PlanProjection.time_zone)
        .where(PlanProjection.user_key == user_key)
        .order_by((PlanProjection.status == "active").desc(), PlanProjection.updated_at.desc())
        .limit(1)
    ).first()
    try:
        return ZoneInfo(name) if name else ZoneInfo("UTC")
    except ZoneInfoNotFoundError:
        return ZoneInfo("UTC")


def local_today(session: Session, user_key: str, now: datetime) -> date:
    return now.astimezone(user_zone(session, user_key)).date()


# ---------------------------------------------------------------------------- volume
@dataclass
class Volume:
    start: date
    run_count: int
    active_days: int
    distance_m: float
    moving_duration_s: float
    elapsed_duration_s: float
    average_pace_s_per_km: float | None
    average_distance_m: float | None
    pace_elapsed_runs: int = 0
    planned_workouts: int = 0
    planned_distance_m: float = 0.0
    completed_workouts: int = 0


def _volume(start: date, row) -> Volume:
    run_count = row.run_count if row else 0
    distance = row.distance_m if row else 0.0
    return Volume(
        start=start,
        run_count=run_count,
        active_days=row.active_days if row else 0,
        distance_m=distance,
        moving_duration_s=row.moving_duration_s if row else 0.0,
        elapsed_duration_s=row.elapsed_duration_s if row else 0.0,
        average_pace_s_per_km=pace(row.pace_time_s, row.pace_distance_m) if row else None,
        average_distance_m=distance / run_count if run_count else None,
        pace_elapsed_runs=row.pace_elapsed_runs if row else 0,
        planned_workouts=getattr(row, "planned_workouts", 0) if row else 0,
        planned_distance_m=getattr(row, "planned_distance_m", 0.0) if row else 0.0,
        completed_workouts=getattr(row, "completed_workouts", 0) if row else 0,
    )


def weekly(session: Session, user_key: str, start: date, end: date) -> list[Volume]:
    """Every ISO week overlapping [start, end], oldest first; weeks without runs are zeros."""
    first, last = week_start(start), week_start(end)
    rows = {
        r.week_start: r
        for r in session.scalars(
            select(WeeklyProgress).where(
                WeeklyProgress.user_key == user_key,
                WeeklyProgress.week_start >= first,
                WeeklyProgress.week_start <= last,
            )
        )
    }
    weeks = []
    monday = first
    while monday <= last:
        weeks.append(_volume(monday, rows.get(monday)))
        monday += timedelta(days=7)
    return weeks


def _months(start: date, end: date) -> list[tuple[int, int]]:
    months, (year, month) = [], (start.year, start.month)
    while (year, month) <= (end.year, end.month):
        months.append((year, month))
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return months


@dataclass
class MonthVolume(Volume):
    year: int = 0
    month: int = 0
    distance_change_m: float | None = None
    distance_change_pct: float | None = None


def monthly(session: Session, user_key: str, start: date, end: date) -> list[MonthVolume]:
    """Every calendar month overlapping [start, end] with the change versus the month before."""
    months = _months(start, end)
    before = (months[0][0] - 1, 12) if months[0][1] == 1 else (months[0][0], months[0][1] - 1)
    wanted = [before, *months]
    rows = {
        (r.year, r.month): r
        for r in session.scalars(
            select(MonthlyProgress).where(
                MonthlyProgress.user_key == user_key,
                tuple_(MonthlyProgress.year, MonthlyProgress.month) >= before,
                tuple_(MonthlyProgress.year, MonthlyProgress.month) <= months[-1],
            )
        )
    }
    result: list[MonthVolume] = []
    previous = _volume(date(*before, 1), rows.get(before))
    for year, month in wanted[1:]:
        volume = _volume(date(year, month, 1), rows.get((year, month)))
        change = volume.distance_m - previous.distance_m
        result.append(
            MonthVolume(
                **volume.__dict__,
                year=year,
                month=month,
                distance_change_m=change,
                distance_change_pct=pct(change, previous.distance_m),
            )
        )
        previous = volume
    return result


# ---------------------------------------------------------------------------- activities
@dataclass
class ActivityPoint:
    activity_id: str
    local_date: date
    activity_type: str
    distance_m: float
    moving_duration_s: float | None
    elapsed_duration_s: float | None
    pace_s_per_km: float | None
    pace_basis: str | None  # "moving" | "elapsed" (no moving time recorded) | None
    average_heart_rate: int | None
    matched_workout_type: str | None


def activities(
    session: Session,
    user_key: str,
    start: date,
    end: date,
    *,
    limit: int,
    offset: int = 0,
    min_distance_m: float | None = None,
    max_distance_m: float | None = None,
    newest_first: bool = True,
) -> tuple[list[ActivityPoint], int]:
    """The underlying runs (for inspection and pace history), with the planned workout they
    were matched to by the Training Plan Service, if any."""
    rows = session.execute(
        text(
            f"""
            SELECT a.activity_id, a.local_date, a.activity_type, a.distance_m,
                   a.moving_duration_s, a.elapsed_duration_s, a.average_heart_rate,
                   (SELECT w.workout_type FROM workout_projections w
                     WHERE w.matched_activity_id = a.activity_id AND w.removed = false
                       AND w.user_key = a.user_key
                     LIMIT 1) AS matched_workout_type,
                   count(*) OVER () AS total
            FROM activity_projections a
            WHERE a.user_key = :user AND a.deleted = false
              AND a.local_date >= :start AND a.local_date <= :end
              AND (CAST(:min_d AS double precision) IS NULL OR a.distance_m >= :min_d)
              AND (CAST(:max_d AS double precision) IS NULL OR a.distance_m <= :max_d)
            ORDER BY a.local_date {"DESC" if newest_first else "ASC"},
                     a.start_time {"DESC" if newest_first else "ASC"}
            LIMIT :limit OFFSET :offset
            """
        ),
        {
            "user": user_key,
            "start": start,
            "end": end,
            "min_d": min_distance_m,
            "max_d": max_distance_m,
            "limit": limit,
            "offset": offset,
        },
    ).all()
    total = rows[0].total if rows else 0
    return [
        ActivityPoint(
            activity_id=str(r.activity_id),
            local_date=r.local_date,
            activity_type=r.activity_type,
            distance_m=r.distance_m,
            moving_duration_s=r.moving_duration_s,
            elapsed_duration_s=r.elapsed_duration_s,
            pace_s_per_km=pace(_pace_time(r) or 0, r.distance_m),
            pace_basis=_pace_basis(r),
            average_heart_rate=r.average_heart_rate,
            matched_workout_type=r.matched_workout_type,
        )
        for r in rows
    ], total


def _pace_time(row) -> float | None:
    return row.moving_duration_s if row.moving_duration_s is not None else row.elapsed_duration_s


def _pace_basis(row) -> str | None:
    if row.distance_m <= 0 or not _pace_time(row):
        return None
    return "moving" if row.moving_duration_s is not None else "elapsed"


# ---------------------------------------------------------------------------- frequency
@dataclass
class Frequency:
    weeks: int
    runs: int
    active_days: int
    average_runs_per_week: float
    weeks_with_runs: int
    current_streak_weeks: int


def frequency(session: Session, user_key: str, start: date, end: date, today: date) -> Frequency:
    weeks = weekly(session, user_key, start, end)
    runs = sum(w.run_count for w in weeks)
    # Consecutive weeks with at least one run, ending with the current week (or the previous
    # one while the current week has no run yet). Looks back at most two years.
    streak_rows = set(
        session.scalars(
            select(WeeklyProgress.week_start).where(
                WeeklyProgress.user_key == user_key,
                WeeklyProgress.run_count > 0,
                WeeklyProgress.week_start >= week_start(today) - timedelta(weeks=104),
            )
        )
    )
    monday = week_start(today)
    if monday not in streak_rows:
        monday -= timedelta(days=7)
    streak = 0
    while monday in streak_rows:
        streak += 1
        monday -= timedelta(days=7)
    return Frequency(
        weeks=len(weeks),
        runs=runs,
        active_days=sum(w.active_days for w in weeks),
        average_runs_per_week=round(runs / len(weeks), 2) if weeks else 0.0,
        weeks_with_runs=sum(1 for w in weeks if w.run_count > 0),
        current_streak_weeks=streak,
    )


# ---------------------------------------------------------------------------- adherence
WORKOUTS_SQL = f"""
    SELECT w.workout_id, w.scheduled_date, w.status, w.completion_source,
           w.planned_distance_m, w.matched_activity_id,
           (w.status = 'completed'
            OR w.scheduled_date < (CAST(:now AS timestamptz) AT TIME ZONE p.time_zone)::date
           ) AS eligible,
           a.distance_m AS actual_distance_m
    FROM workout_projections w
    JOIN plan_projections p ON p.plan_id = w.plan_id
    LEFT JOIN activity_projections a
      ON a.activity_id = w.matched_activity_id AND a.deleted = false AND a.user_key = w.user_key
    WHERE w.user_key = :user AND w.scheduled_date >= :start AND w.scheduled_date <= :end
      AND {COUNTED_WORKOUT_SQL}
"""


@dataclass
class Adherence:
    eligible_workouts: int
    completed_workouts: int
    missed_workouts: int
    manually_completed: int
    completed_with_activity: int
    adherence_pct: float | None
    planned_distance_m: float
    completed_distance_m: float
    upcoming_workouts: int


def _workout_rows(session: Session, user_key: str, start: date, end: date, now: datetime):
    return session.execute(
        text(WORKOUTS_SQL), {"user": user_key, "start": start, "end": end, "now": now}
    ).all()


def adherence(session: Session, user_key: str, start: date, end: date, now: datetime) -> Adherence:
    """Adherence = completed eligible run workouts / eligible run workouts x 100 (null when
    nothing was due). Eligible: a run workout (not rest, not removed) of a plan that was active
    on its date, scheduled before today (plan time zone) or already completed. Completed
    distance counts each matched activity once."""
    rows = _workout_rows(session, user_key, start, end, now)
    eligible = [r for r in rows if r.eligible]
    completed = [r for r in eligible if r.status == "completed"]
    matched: dict[object, float] = {}
    for r in completed:
        if r.matched_activity_id is not None and r.actual_distance_m is not None:
            matched[r.matched_activity_id] = r.actual_distance_m
    return Adherence(
        eligible_workouts=len(eligible),
        completed_workouts=len(completed),
        missed_workouts=len(eligible) - len(completed),
        manually_completed=sum(1 for r in completed if r.completion_source == "manual"),
        completed_with_activity=sum(1 for r in completed if r.completion_source == "activity"),
        adherence_pct=pct(len(completed), len(eligible)),
        planned_distance_m=sum(r.planned_distance_m or 0 for r in eligible),
        completed_distance_m=sum(matched.values()),
        upcoming_workouts=len(rows) - len(eligible),
    )


@dataclass
class WeekComparison:
    week_start: date
    planned_distance_m: float
    actual_distance_m: float
    distance_difference_m: float
    planned_workouts: int
    eligible_workouts: int
    completed_workouts: int
    completed_as_planned: int
    completed_different_distance: int
    missed_workouts: int
    unplanned_runs: int
    completion_pct: float | None


def planned_vs_actual(
    session: Session, user_key: str, start: date, end: date, now: datetime
) -> list[WeekComparison]:
    first, last = week_start(start), week_start(end) + timedelta(days=6)
    rows = _workout_rows(session, user_key, first, last, now)
    runs = session.execute(
        text(
            """
            SELECT a.local_date, a.distance_m,
                   EXISTS (SELECT 1 FROM workout_projections w
                           WHERE w.matched_activity_id = a.activity_id AND w.removed = false
                             AND w.status = 'completed' AND w.user_key = a.user_key) AS matched
            FROM activity_projections a
            WHERE a.user_key = :user AND a.deleted = false
              AND a.local_date >= :start AND a.local_date <= :end
            """
        ),
        {"user": user_key, "start": first, "end": last},
    ).all()
    result = []
    monday = first
    while monday <= last:
        sunday = monday + timedelta(days=6)
        week_rows = [r for r in rows if monday <= r.scheduled_date <= sunday]
        week_runs = [r for r in runs if monday <= r.local_date <= sunday]
        eligible = [r for r in week_rows if r.eligible]
        completed = [r for r in eligible if r.status == "completed"]
        as_planned = different = 0
        for r in completed:
            if (
                r.completion_source == "activity"
                and r.planned_distance_m
                and r.actual_distance_m is not None
                and abs(r.actual_distance_m - r.planned_distance_m)
                > DISTANCE_TOLERANCE * r.planned_distance_m
            ):
                different += 1
            else:
                as_planned += 1
        planned_distance = sum(r.planned_distance_m or 0 for r in week_rows)
        actual_distance = sum(r.distance_m for r in week_runs)
        result.append(
            WeekComparison(
                week_start=monday,
                planned_distance_m=planned_distance,
                actual_distance_m=actual_distance,
                distance_difference_m=actual_distance - planned_distance,
                planned_workouts=len(week_rows),
                eligible_workouts=len(eligible),
                completed_workouts=len(completed),
                completed_as_planned=as_planned,
                completed_different_distance=different,
                missed_workouts=len(eligible) - len(completed),
                unplanned_runs=sum(1 for r in week_runs if not r.matched),
                completion_pct=pct(len(completed), len(eligible)),
            )
        )
        monday += timedelta(days=7)
    return result


# ---------------------------------------------------------------------------- freshness
@dataclass
class SyncStatus:
    state: str  # synchronized / catching_up / incomplete / stalled / unknown
    message: str
    last_processed_at: datetime | None
    last_event_at: datetime | None
    last_rebuilt_at: datetime | None
    pending_events: int | None
    waiting_plan_events: int
    failed_events: int
    worker_last_seen_at: datetime | None


def sync_status(
    session: Session,
    user_key: str,
    now: datetime,
    *,
    worker_stale_seconds: int,
    parked_alert_seconds: int,
) -> SyncStatus:
    user = session.get(UserSync, user_key)
    beat = session.get(WorkerHeartbeat, "progress-worker")
    offsets = list(session.scalars(select(ConsumerOffset)))
    lag = sum(max(0, o.high_watermark - o.committed_offset) for o in offsets) if offsets else None
    parked = list(
        session.scalars(
            select(ParkedPlanEvent.parked_at).where(ParkedPlanEvent.user_key == user_key)
        )
    )
    failed_query = select(DeadLetterEvent.id).where(DeadLetterEvent.user_key == user_key)
    if user is not None and user.last_rebuilt_at is not None:
        failed_query = failed_query.where(DeadLetterEvent.created_at > user.last_rebuilt_at)
    failed = len(list(session.scalars(failed_query.limit(100))))
    stalled = beat is None or (now - beat.beat_at).total_seconds() > worker_stale_seconds
    old_gap = any((now - at).total_seconds() > parked_alert_seconds for at in parked)

    if stalled:
        state, message = (
            "stalled",
            "Analytics updates are paused; recent runs and plan changes may be missing.",
        )
    elif failed or old_gap:
        state, message = (
            "incomplete",
            "Some updates could not be processed; an administrator can rebuild your analytics.",
        )
    elif lag is None:
        state, message = "unknown", "Analytics are starting up."
    elif lag > 0 or parked:
        state, message = (
            "catching_up",
            "New runs and plan changes are being processed and appear within a few seconds.",
        )
    else:
        state, message = "synchronized", "Up to date with all received runs and plan changes."
    return SyncStatus(
        state=state,
        message=message,
        last_processed_at=user.last_processed_at if user else None,
        last_event_at=user.last_event_at if user else None,
        last_rebuilt_at=user.last_rebuilt_at if user else None,
        pending_events=lag,
        waiting_plan_events=len(parked),
        failed_events=failed,
        worker_last_seen_at=beat.beat_at if beat else None,
    )


def now_utc() -> datetime:
    return datetime.now(UTC)
