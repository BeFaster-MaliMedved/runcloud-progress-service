"""GraphQL API of the Progress Service (POST /graphql; through Kong /api/progress/graphql).

- Authentication happens before GraphQL runs: the router depends on the verified Entra access
  token (401/403 otherwise). The user is always the token's identity; no query takes a user id.
- Read-only: queries only, no mutations (source data belongs to other services).
- Bounded: every range is validated (from <= to, at most GRAPHQL_MAX_RANGE_DAYS), lists are
  paginated (activities: limit <= 100), and depth / aliases / tokens are limited.
- No N+1: every top-level field runs a fixed number of SQL statements; nested types are plain
  values computed by that field.
- Errors: invalid input -> extensions.code BAD_USER_INPUT; anything unexpected is masked
  ("Unexpected error.", code INTERNAL) and logged, never leaking internals.
- Introspection: on outside prod by default (GRAPHQL_INTROSPECTION overrides).
Units: metres, seconds, seconds per km; null = not available (never a fake 0 or 100 %).
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from enum import Enum
from typing import Annotated, Any

import strawberry
from fastapi import Depends, Request
from graphql import GraphQLError
from starlette.concurrency import run_in_threadpool
from strawberry.extensions import (
    DisableIntrospection,
    MaskErrors,
    MaxAliasesLimiter,
    MaxTokensLimiter,
    QueryDepthLimiter,
)
from strawberry.fastapi import GraphQLRouter
from strawberry.types import Info

from app.core.config import Settings
from app.services import analytics
from runcloud_auth import Principal
from runcloud_auth.fastapi import get_principal

logger = logging.getLogger(__name__)
ADHERENCE_DEFINITION = (
    "Completed scheduled run workouts / eligible scheduled run workouts x 100. Eligible: a run "
    "workout (not a rest day, not removed) of a plan that was active on its date, scheduled "
    "before today or already completed. Null when nothing was due."
)


From = Annotated[date, strawberry.argument(name="from")]


class UserInputError(GraphQLError):
    def __init__(self, message: str) -> None:
        super().__init__(message, extensions={"code": "BAD_USER_INPUT"})


# --------------------------------------------------------------------------------- types
@strawberry.type(description="Running volume of one ISO week (Monday start, local dates).")
class WeeklyProgress:
    week_start: date
    run_count: int
    active_days: int
    distance_m: float
    moving_duration_s: float
    elapsed_duration_s: float
    average_pace_s_per_km: float | None = strawberry.field(
        description="Total pace time / total distance (s/km). Pace time = moving duration, or "
        "the recorded duration for runs without one (see paceElapsedRuns); null without data."
    )
    average_distance_m: float | None
    pace_elapsed_runs: int = strawberry.field(
        description="Runs whose pace used their recorded (elapsed) duration because no moving "
        "time was recorded, e.g. manual entries."
    )
    planned_workouts: int
    planned_distance_m: float
    completed_workouts: int


@strawberry.type
class MonthlyProgress:
    year: int
    month: int
    run_count: int
    active_days: int
    distance_m: float
    moving_duration_s: float
    elapsed_duration_s: float
    average_pace_s_per_km: float | None
    average_distance_m: float | None
    pace_elapsed_runs: int = strawberry.field(
        description="Runs whose pace used their recorded (elapsed) duration because no moving "
        "time was recorded, e.g. manual entries."
    )
    distance_change_m: float | None = strawberry.field(description="Versus the previous month.")
    distance_change_pct: float | None = strawberry.field(
        description="Null when the previous month had no distance."
    )


@strawberry.enum
class TrendPeriod(Enum):
    WEEK = "week"
    MONTH = "month"


@strawberry.type
class PaceTrendPoint:
    period_start: date
    period: TrendPeriod
    average_pace_s_per_km: float | None
    distance_m: float
    run_count: int
    pace_elapsed_runs: int


@strawberry.type
class AdherenceSummary:
    from_date: date
    to_date: date
    eligible_workouts: int
    completed_workouts: int
    missed_workouts: int
    manually_completed: int
    completed_with_activity: int
    adherence_pct: float | None
    planned_distance_m: float
    completed_distance_m: float = strawberry.field(
        description="Distance of the activities matched to completed workouts (each once)."
    )
    upcoming_workouts: int
    definition: str


@strawberry.type
class TrainingComparison:
    week_start: date
    planned_distance_m: float
    actual_distance_m: float
    distance_difference_m: float
    planned_workouts: int
    eligible_workouts: int
    completed_workouts: int
    completed_as_planned: int
    completed_different_distance: int = strawberry.field(
        description="Matched runs more than 10 % off the planned distance."
    )
    missed_workouts: int
    unplanned_runs: int = strawberry.field(description="Runs not matched to a planned workout.")
    completion_pct: float | None


@strawberry.type
class RunningFrequency:
    weeks: int
    runs: int
    active_days: int
    average_runs_per_week: float
    weeks_with_runs: int
    current_streak_weeks: int


@strawberry.type
class ActivitySummary:
    activity_id: str
    local_date: date
    activity_type: str
    distance_m: float
    moving_duration_s: float | None
    elapsed_duration_s: float | None
    pace_s_per_km: float | None = strawberry.field(description="Null for zero-distance runs.")
    pace_basis: str | None = strawberry.field(
        description="moving | elapsed (no moving time recorded) | null when there is no pace."
    )
    average_heart_rate: int | None
    matched_workout_type: str | None


@strawberry.type
class ActivityPage:
    items: list[ActivitySummary]
    total: int
    limit: int
    offset: int


@strawberry.type
class SyncStatus:
    state: str = strawberry.field(
        description="synchronized | catching_up | incomplete | stalled | unknown"
    )
    message: str
    last_processed_at: datetime | None
    last_event_at: datetime | None
    last_rebuilt_at: datetime | None
    pending_events: int | None
    waiting_plan_events: int
    failed_events: int
    worker_last_seen_at: datetime | None


@strawberry.type
class ProgressOverview:
    today: date
    time_zone: str
    has_data: bool
    this_week: WeeklyProgress
    previous_week: WeeklyProgress
    distance_change_pct: float | None
    adherence_last_4_weeks: AdherenceSummary
    sync: SyncStatus


# ------------------------------------------------------------------------------ helpers
def _ctx(info: Info) -> dict[str, Any]:
    return info.context


def _check_range(settings: Settings, start: date, end: date) -> None:
    if end < start:
        raise UserInputError("'to' must be on or after 'from'.")
    if (end - start).days > settings.graphql_max_range_days:
        raise UserInputError(
            f"The date range can span at most {settings.graphql_max_range_days} days."
        )
    if start.year < 2000 or end.year > 2100:
        raise UserInputError("Dates must be between 2000 and 2100.")


def _weekly(v: analytics.Volume) -> WeeklyProgress:
    return WeeklyProgress(
        week_start=v.start,
        run_count=v.run_count,
        active_days=v.active_days,
        distance_m=v.distance_m,
        moving_duration_s=v.moving_duration_s,
        elapsed_duration_s=v.elapsed_duration_s,
        average_pace_s_per_km=v.average_pace_s_per_km,
        average_distance_m=v.average_distance_m,
        pace_elapsed_runs=v.pace_elapsed_runs,
        planned_workouts=v.planned_workouts,
        planned_distance_m=v.planned_distance_m,
        completed_workouts=v.completed_workouts,
    )


def _adherence(a: analytics.Adherence, start: date, end: date) -> AdherenceSummary:
    return AdherenceSummary(
        from_date=start, to_date=end, definition=ADHERENCE_DEFINITION, **a.__dict__
    )


def _sync(s: analytics.SyncStatus) -> SyncStatus:
    return SyncStatus(**s.__dict__)


async def _run(info: Info, work) -> Any:
    """Run blocking database work in the thread pool with a fresh session."""
    context = _ctx(info)

    def call() -> Any:
        with context["session_factory"]() as session:
            return work(session, context["user_key"], context["now"])

    return await run_in_threadpool(call)


# -------------------------------------------------------------------------------- query
@strawberry.type
class Query:
    @strawberry.field(description="This week, last week, recent adherence and freshness.")
    async def progress_overview(self, info: Info) -> ProgressOverview:
        settings: Settings = _ctx(info)["settings"]

        def work(session, user_key, now):
            zone = analytics.user_zone(session, user_key)
            today = now.astimezone(zone).date()
            monday = today - timedelta(days=today.weekday())
            weeks = analytics.weekly(session, user_key, monday - timedelta(days=7), today)
            previous, this = weeks[0], weeks[-1]
            start = today - timedelta(days=27)
            adherence = analytics.adherence(session, user_key, start, today, now)
            sync = analytics.sync_status(
                session,
                user_key,
                now,
                worker_stale_seconds=settings.worker_stale_seconds,
                parked_alert_seconds=settings.parked_event_alert_seconds,
            )
            has_data = (
                analytics.activities(session, user_key, date(2000, 1, 1), today, limit=1)[1] > 0
                or adherence.eligible_workouts + adherence.upcoming_workouts > 0
            )
            return ProgressOverview(
                today=today,
                time_zone=str(zone),
                has_data=has_data,
                this_week=_weekly(this),
                previous_week=_weekly(previous),
                distance_change_pct=analytics.pct(
                    this.distance_m - previous.distance_m, previous.distance_m
                ),
                adherence_last_4_weeks=_adherence(adherence, start, today),
                sync=_sync(sync),
            )

        return await _run(info, work)

    @strawberry.field(description="Every ISO week overlapping the range, oldest first.")
    async def weekly_progress(self, info: Info, from_: From, to: date) -> list[WeeklyProgress]:
        _check_range(_ctx(info)["settings"], from_, to)
        return await _run(
            info, lambda s, u, now: [_weekly(v) for v in analytics.weekly(s, u, from_, to)]
        )

    @strawberry.field(description="Every calendar month overlapping the range, oldest first.")
    async def monthly_progress(self, info: Info, from_: From, to: date) -> list[MonthlyProgress]:
        _check_range(_ctx(info)["settings"], from_, to)

        def work(session, user_key, now):
            return [
                MonthlyProgress(
                    year=m.year,
                    month=m.month,
                    run_count=m.run_count,
                    active_days=m.active_days,
                    distance_m=m.distance_m,
                    moving_duration_s=m.moving_duration_s,
                    elapsed_duration_s=m.elapsed_duration_s,
                    average_pace_s_per_km=m.average_pace_s_per_km,
                    average_distance_m=m.average_distance_m,
                    pace_elapsed_runs=m.pace_elapsed_runs,
                    distance_change_m=m.distance_change_m,
                    distance_change_pct=m.distance_change_pct,
                )
                for m in analytics.monthly(session, user_key, from_, to)
            ]

        return await _run(info, work)

    @strawberry.field(description="Average pace per week or month (distance-weighted).")
    async def pace_trend(
        self,
        info: Info,
        from_: From,
        to: date,
        period: TrendPeriod = TrendPeriod.WEEK,
    ) -> list[PaceTrendPoint]:
        _check_range(_ctx(info)["settings"], from_, to)

        def work(session, user_key, now):
            rows = (
                analytics.weekly(session, user_key, from_, to)
                if period == TrendPeriod.WEEK
                else analytics.monthly(session, user_key, from_, to)
            )
            return [
                PaceTrendPoint(
                    period_start=r.start,
                    period=period,
                    average_pace_s_per_km=r.average_pace_s_per_km,
                    distance_m=r.distance_m,
                    run_count=r.run_count,
                    pace_elapsed_runs=r.pace_elapsed_runs,
                )
                for r in rows
            ]

        return await _run(info, work)

    @strawberry.field(description=ADHERENCE_DEFINITION)
    async def training_adherence(self, info: Info, from_: From, to: date) -> AdherenceSummary:
        _check_range(_ctx(info)["settings"], from_, to)
        return await _run(
            info, lambda s, u, now: _adherence(analytics.adherence(s, u, from_, to, now), from_, to)
        )

    @strawberry.field(description="Planned versus completed training per ISO week.")
    async def planned_vs_actual(
        self, info: Info, from_: From, to: date
    ) -> list[TrainingComparison]:
        _check_range(_ctx(info)["settings"], from_, to)
        return await _run(
            info,
            lambda s, u, now: [
                TrainingComparison(**c.__dict__)
                for c in analytics.planned_vs_actual(s, u, from_, to, now)
            ],
        )

    @strawberry.field(description="Runs per week, active days and the current weekly streak.")
    async def running_frequency(self, info: Info, from_: From, to: date) -> RunningFrequency:
        _check_range(_ctx(info)["settings"], from_, to)

        def work(session, user_key, now):
            today = analytics.local_today(session, user_key, now)
            return RunningFrequency(
                **analytics.frequency(session, user_key, from_, to, today).__dict__
            )

        return await _run(info, work)

    @strawberry.field(description="The underlying runs, newest first (paginated).")
    async def activities(
        self,
        info: Info,
        from_: From,
        to: date,
        limit: int = 20,
        offset: int = 0,
        min_distance_m: float | None = None,
        max_distance_m: float | None = None,
    ) -> ActivityPage:
        _check_range(_ctx(info)["settings"], from_, to)
        if not 1 <= limit <= 100 or not 0 <= offset <= 10_000:
            raise UserInputError("limit must be 1..100 and offset 0..10000.")

        def work(session, user_key, now):
            items, total = analytics.activities(
                session,
                user_key,
                from_,
                to,
                limit=limit,
                offset=offset,
                min_distance_m=min_distance_m,
                max_distance_m=max_distance_m,
            )
            return ActivityPage(
                items=[ActivitySummary(**i.__dict__) for i in items],
                total=total,
                limit=limit,
                offset=offset,
            )

        return await _run(info, work)

    @strawberry.field(description="How fresh the analytics are.")
    async def sync_status(self, info: Info) -> SyncStatus:
        settings: Settings = _ctx(info)["settings"]
        return await _run(
            info,
            lambda s, u, now: _sync(
                analytics.sync_status(
                    s,
                    u,
                    now,
                    worker_stale_seconds=settings.worker_stale_seconds,
                    parked_alert_seconds=settings.parked_event_alert_seconds,
                )
            ),
        )


# ------------------------------------------------------------------------------- router
def _should_mask(error: GraphQLError) -> bool:
    original = error.original_error
    if original is None or isinstance(original, UserInputError):
        return False  # validation / input errors are meant for the client
    logger.error("GraphQL resolver failed: %s", type(original).__name__, exc_info=original)
    return True


class MaskUnexpected(MaskErrors):
    def anonymise_error(self, error: GraphQLError) -> GraphQLError:
        masked = super().anonymise_error(error)
        masked.extensions = {"code": "INTERNAL"}
        return masked


def build_schema(settings: Settings) -> strawberry.Schema:
    # Factories: a fresh extension instance per request.
    extensions: list[Any] = [
        lambda: QueryDepthLimiter(max_depth=settings.graphql_max_depth),
        lambda: MaxAliasesLimiter(max_alias_count=settings.graphql_max_aliases),
        lambda: MaxTokensLimiter(max_token_count=settings.graphql_max_tokens),
        lambda: MaskUnexpected(should_mask_error=_should_mask),
    ]
    if not settings.introspection_enabled:
        extensions.append(DisableIntrospection)
    return strawberry.Schema(query=Query, extensions=extensions)


def build_router(settings: Settings, now=analytics.now_utc) -> GraphQLRouter:
    async def context(
        request: Request, principal: Annotated[Principal, Depends(get_principal)]
    ) -> dict[str, Any]:
        return {
            "user_key": principal.user_key,
            "settings": settings,
            "session_factory": request.app.state.session_factory,
            "now": now(),
        }

    return GraphQLRouter(
        build_schema(settings),
        path="/graphql",
        context_getter=context,
        graphql_ide=None,
        allow_queries_via_get=False,
        multipart_uploads_enabled=False,
    )
