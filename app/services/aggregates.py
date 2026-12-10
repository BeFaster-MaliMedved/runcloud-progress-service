"""Weekly and monthly aggregates, recomputed for exactly the periods a change touched.

Definitions (docs/architecture/analytics-projections.md):
- Week: ISO week, Monday to Sunday, of the activity's LOCAL date (the date the Activity Service
  computed from the run's own UTC offset), so a run at 23:30 local time counts for that day.
- Month: calendar month of the local date.
- run_count: non-deleted activities; active_days: distinct local dates with a run.
- distance_m: sum of distances. moving_duration_s / elapsed_duration_s: separate sums, never
  mixed.
- Pace (duration convention, documented in analytics-projections.md): a run's pace time is its
  MOVING duration; a run without a recorded moving duration (manual entries: the runner types one
  run time, stored as elapsed) uses its recorded elapsed duration instead, and is counted in
  pace_elapsed_runs so the mix is visible, never silent. Runs without distance or without any
  duration are excluded. Average pace = pace_time_s / (pace_distance_m / 1000): weighted by
  distance, never an average of per-run paces; null when pace_distance_m = 0.
- planned_workouts / planned_distance_m / completed_workouts: run workouts (not rest, not
  removed) of plans while they were active (see analytics.WORKOUT_COUNTED_SQL), whole week.
  Adherence depends on "today" and is computed at query time (analytics.py).
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, timedelta

from sqlalchemy import delete, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from app.db.models import MonthlyProgress, WeeklyProgress

COUNTED_WORKOUT_SQL = """
    w.removed = false
    AND w.workout_type <> 'rest'
    AND p.activated_at IS NOT NULL
    AND (
        w.status = 'completed'
        OR (
            w.scheduled_date >= (p.activated_at AT TIME ZONE p.time_zone)::date
            AND (p.ended_at IS NULL
                 OR w.scheduled_date < (p.ended_at AT TIME ZONE p.time_zone)::date)
        )
    )
"""


def week_start(day: date) -> date:
    return day - timedelta(days=day.weekday())


def month_of(day: date) -> tuple[int, int]:
    return day.year, day.month


def _activity_totals(session: Session, user_key: str, start: date, end: date) -> dict:
    row = (
        session.execute(
            text(
                """
            SELECT count(*) AS run_count,
                   count(DISTINCT local_date) AS active_days,
                   coalesce(sum(distance_m), 0) AS distance_m,
                   coalesce(sum(moving_duration_s), 0) AS moving_duration_s,
                   coalesce(sum(elapsed_duration_s), 0) AS elapsed_duration_s,
                   coalesce(sum(distance_m) FILTER (WHERE distance_m > 0
                       AND coalesce(moving_duration_s, elapsed_duration_s) > 0), 0)
                       AS pace_distance_m,
                   coalesce(sum(coalesce(moving_duration_s, elapsed_duration_s)) FILTER (
                       WHERE distance_m > 0
                       AND coalesce(moving_duration_s, elapsed_duration_s) > 0), 0)
                       AS pace_time_s,
                   count(*) FILTER (WHERE distance_m > 0 AND moving_duration_s IS NULL
                       AND elapsed_duration_s > 0) AS pace_elapsed_runs
            FROM activity_projections
            WHERE user_key = :user AND deleted = false
              AND local_date >= :start AND local_date <= :end
            """
            ),
            {"user": user_key, "start": start, "end": end},
        )
        .mappings()
        .one()
    )
    return dict(row)


def _planned_totals(session: Session, user_key: str, start: date, end: date) -> dict:
    row = (
        session.execute(
            text(
                f"""
            SELECT count(*) AS planned_workouts,
                   coalesce(sum(w.planned_distance_m), 0) AS planned_distance_m,
                   count(*) FILTER (WHERE w.status = 'completed') AS completed_workouts
            FROM workout_projections w JOIN plan_projections p ON p.plan_id = w.plan_id
            WHERE w.user_key = :user AND w.scheduled_date >= :start AND w.scheduled_date <= :end
              AND {COUNTED_WORKOUT_SQL}
            """
            ),
            {"user": user_key, "start": start, "end": end},
        )
        .mappings()
        .one()
    )
    return dict(row)


def recompute_week(session: Session, user_key: str, monday: date) -> None:
    sunday = monday + timedelta(days=6)
    values = {
        **_activity_totals(session, user_key, monday, sunday),
        **_planned_totals(session, user_key, monday, sunday),
    }
    if values["run_count"] == 0 and values["planned_workouts"] == 0:
        session.execute(
            delete(WeeklyProgress).where(
                WeeklyProgress.user_key == user_key, WeeklyProgress.week_start == monday
            )
        )
        return
    statement = insert(WeeklyProgress).values(user_key=user_key, week_start=monday, **values)
    session.execute(
        statement.on_conflict_do_update(
            index_elements=["user_key", "week_start"],
            set_={**values, "updated_at": text("now()")},
        )
    )


def recompute_month(session: Session, user_key: str, year: int, month: int) -> None:
    first = date(year, month, 1)
    last = (date(year + (month == 12), month % 12 + 1, 1)) - timedelta(days=1)
    values = _activity_totals(session, user_key, first, last)
    if values["run_count"] == 0:
        session.execute(
            delete(MonthlyProgress).where(
                MonthlyProgress.user_key == user_key,
                MonthlyProgress.year == year,
                MonthlyProgress.month == month,
            )
        )
        return
    statement = insert(MonthlyProgress).values(user_key=user_key, year=year, month=month, **values)
    session.execute(
        statement.on_conflict_do_update(
            index_elements=["user_key", "year", "month"],
            set_={**values, "updated_at": text("now()")},
        )
    )


def recompute(
    session: Session,
    user_key: str,
    *,
    activity_dates: Iterable[date] = (),
    workout_dates: Iterable[date] = (),
) -> None:
    """Recompute the weeks of all given dates, and the months of the activity dates (monthly
    aggregates hold activity volume only)."""
    activity_dates = set(activity_dates)
    weeks = {week_start(d) for d in activity_dates | set(workout_dates)}
    for monday in sorted(weeks):
        recompute_week(session, user_key, monday)
    for year, month in sorted({month_of(d) for d in activity_dates}):
        recompute_month(session, user_key, year, month)


def recompute_all(session: Session, user_key: str) -> None:
    """Every period that has data for this user (after a rebuild)."""
    session.execute(delete(WeeklyProgress).where(WeeklyProgress.user_key == user_key))
    session.execute(delete(MonthlyProgress).where(MonthlyProgress.user_key == user_key))
    activity_dates = set(
        session.scalars(
            text(
                "SELECT DISTINCT local_date FROM activity_projections "
                "WHERE user_key = :user AND deleted = false"
            ),
            {"user": user_key},
        )
    )
    workout_dates = set(
        session.scalars(
            text(
                "SELECT DISTINCT scheduled_date FROM workout_projections "
                "WHERE user_key = :user AND removed = false"
            ),
            {"user": user_key},
        )
    )
    recompute(session, user_key, activity_dates=activity_dates, workout_dates=workout_dates)
