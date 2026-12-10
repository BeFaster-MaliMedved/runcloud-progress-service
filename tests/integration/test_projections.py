"""Projection updates and analytics formulas against a real PostgreSQL."""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import func, select

from app.db.models import (
    ActivityProjection,
    MonthlyProgress,
    ParkedPlanEvent,
    ProcessedEvent,
    WeeklyProgress,
    WorkerHeartbeat,
)
from app.domain.events import InvalidEvent
from app.services import analytics
from tests import events as ev

pytestmark = pytest.mark.integration

MON = date(2026, 11, 2)  # a Monday
NOW = datetime(2026, 11, 20, 12, tzinfo=UTC)  # Friday of the third week


def week(sessions, user, monday=MON):
    with sessions() as s:
        return s.get(WeeklyProgress, (user, monday))


# ------------------------------------------------------------------------------ activities
def test_weekly_and_monthly_aggregates_use_distance_weighted_pace(sessions, apply):
    user = ev.user_key()
    assert apply(ev.activity(user, MON, distance_m=10_000, moving_s=3000)) == "applied"
    apply(ev.activity(user, MON + timedelta(days=2), distance_m=5_000, moving_s=1800))
    # No duration at all: counts for volume, excluded from pace.
    apply(
        ev.activity(user, MON + timedelta(days=2), distance_m=3_000, moving_s=None, elapsed_s=None)
    )
    # Sunday 2026-11-08 is still the same ISO week; Monday 9th is the next one.
    apply(ev.activity(user, MON + timedelta(days=7), distance_m=8_000, moving_s=2400))

    row = week(sessions, user)
    assert (row.run_count, row.active_days, row.distance_m) == (3, 2, 18_000)
    assert row.pace_distance_m == 15_000 and row.pace_time_s == 4800
    assert row.pace_elapsed_runs == 0
    with sessions() as s:
        weeks = analytics.weekly(s, user, MON, MON + timedelta(days=13))
        months = analytics.monthly(s, user, MON, MON)
    # 4800 s / 15 km = 320 s/km (an average of the per-run paces would be 330).
    assert weeks[0].average_pace_s_per_km == pytest.approx(320.0)
    assert weeks[0].average_distance_m == pytest.approx(6000.0)
    assert weeks[1].distance_m == 8000
    assert months[0].distance_m == 26_000 and months[0].run_count == 4
    assert months[0].distance_change_pct is None  # October had no distance: no fake %


def test_empty_weeks_and_no_data_are_null_not_zero_pace(sessions):
    user = ev.user_key()
    with sessions() as s:
        weeks = analytics.weekly(s, user, MON, MON + timedelta(days=20))
        adherence = analytics.adherence(s, user, MON, MON + timedelta(days=20), NOW)
    assert len(weeks) == 3
    assert all(w.run_count == 0 and w.average_pace_s_per_km is None for w in weeks)
    assert adherence.eligible_workouts == 0 and adherence.adherence_pct is None


def test_duplicate_events_are_applied_once(sessions, apply):
    user = ev.user_key()
    event = ev.activity(user, MON)
    assert apply(event) == "applied"
    assert apply(event) == "duplicate"
    assert week(sessions, user).run_count == 1


def test_update_moves_activity_between_weeks_and_months(sessions, apply):
    user = ev.user_key()
    first = ev.activity(user, date(2026, 10, 30))
    activity_id = first["payload"]["activity"]["activity_id"]
    apply(first)
    later = ev.BASE_TIME + timedelta(hours=1)
    apply(
        ev.activity(
            user,
            MON,
            distance_m=12_000,
            activity_id=uuid.UUID(activity_id),
            event_type="activity.updated",
            occurred_at=later,
        )
    )
    with sessions() as s:
        assert s.get(WeeklyProgress, (user, date(2026, 10, 26))) is None
        assert s.get(MonthlyProgress, (user, 2026, 10)) is None
        assert s.get(MonthlyProgress, (user, 2026, 11)).distance_m == 12_000
    assert week(sessions, user).distance_m == 12_000


def test_older_update_and_update_after_delete_are_ignored(sessions, apply):
    user = ev.user_key()
    event = ev.activity(user, MON, occurred_at=ev.BASE_TIME + timedelta(hours=2))
    activity_id = uuid.UUID(event["payload"]["activity"]["activity_id"])
    apply(event)
    stale = ev.activity(
        user,
        MON,
        distance_m=1,
        activity_id=activity_id,
        event_type="activity.updated",
        occurred_at=ev.BASE_TIME,
    )
    assert apply(stale) == "stale"
    assert week(sessions, user).distance_m == 10_000

    deleted = ev.activity_deleted(user, activity_id, occurred_at=ev.BASE_TIME + timedelta(hours=3))
    assert apply(deleted) == "applied"
    assert week(sessions, user) is None  # nothing left in that week
    resurrect = ev.activity(
        user,
        MON,
        activity_id=activity_id,
        event_type="activity.updated",
        occurred_at=ev.BASE_TIME + timedelta(hours=4),
    )
    assert apply(resurrect) == "stale"
    assert apply(ev.activity_deleted(user, uuid.uuid4())) == "unknown_activity"


def test_events_of_another_user_cannot_touch_a_projection(sessions, apply):
    owner, other = ev.user_key(), ev.user_key()
    event = ev.activity(owner, MON)
    apply(event)
    activity_id = event["payload"]["activity"]["activity_id"]
    with pytest.raises(InvalidEvent):
        apply(ev.activity_deleted(other, activity_id, occurred_at=ev.BASE_TIME + timedelta(1)))
    assert week(sessions, owner).run_count == 1


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda e: e.update(schema_version=2), "Unsupported schema_version"),
        (lambda e: e["payload"]["activity"].pop("local_date"), "payload"),
        (lambda e: e.pop("event_id"), "envelope"),
    ],
)
def test_invalid_events_are_rejected(apply, mutate, message):
    event = ev.activity(ev.user_key(), MON)
    mutate(event)
    with pytest.raises(InvalidEvent, match=message):
        apply(event)


def test_unhandled_event_types_are_ignored(apply):
    event = ev.envelope("activity.sync.completed", ev.user_key(), {"x": 1})
    assert apply(event) == "ignored"


# ---------------------------------------------------------------------------------- plans
def test_plan_events_arriving_out_of_order_are_parked_then_applied(sessions, apply):
    user = ev.user_key()
    item = ev.workout(MON)
    plan = ev.Plan(user, MON, [item])
    created, activated = plan.created(), plan.activated(ev.BASE_TIME - timedelta(days=30))
    completed = plan.completed_manual(item["id"])

    # The workouts topic (v3) and the plans topic (v2) overtake plan.created (v1).
    assert apply(completed, ev.WORKOUTS) == "parked"
    assert apply(activated) == "parked"
    assert apply(activated) == "duplicate"
    with sessions() as s:
        assert s.scalar(select(func.count()).select_from(ParkedPlanEvent)) == 2
    assert apply(created) == "applied"
    assert apply(created) == "duplicate"

    with sessions() as s:
        assert s.scalar(select(func.count()).select_from(ParkedPlanEvent)) == 0
        outcomes = set(s.scalars(select(ProcessedEvent.outcome)))
        result = analytics.adherence(s, user, MON, MON + timedelta(days=6), NOW)
    assert outcomes == {"applied"}
    assert (result.eligible_workouts, result.completed_workouts) == (1, 1)
    assert week(sessions, user).completed_workouts == 1


def _training_plan(user, apply, activated_at=None):
    """Week 1: easy (completed manually), tempo (matched, 12 km vs. 10 planned),
    long (missed), rest; week 3: one workout today (not due), one tomorrow."""
    easy = ev.workout(MON, distance_m=8000)
    tempo = ev.workout(MON + timedelta(days=2), type_="tempo", distance_m=10_000)
    long_run = ev.workout(MON + timedelta(days=6), type_="long", distance_m=20_000)
    rest = ev.workout(MON + timedelta(days=4), type_="rest", distance_m=None)
    today = ev.workout(date(2026, 11, 20), distance_m=6000)
    later = ev.workout(date(2026, 11, 21), distance_m=6000)
    plan = ev.Plan(user, MON, [easy, tempo, long_run, rest, today, later])
    apply(plan.created())
    apply(plan.activated(activated_at or datetime(2026, 11, 1, 9, tzinfo=UTC)))
    run = ev.activity(user, MON + timedelta(days=2), distance_m=12_000, moving_s=3600)
    apply(run)
    run_id = run["payload"]["activity"]["activity_id"]
    apply(plan.completed_manual(easy["id"]), ev.WORKOUTS)
    apply(plan.matched(tempo["id"], run_id), ev.WORKOUTS)
    apply(ev.activity(user, MON + timedelta(days=3), distance_m=5000))  # unplanned
    return plan, {"easy": easy, "tempo": tempo, "long": long_run, "run_id": run_id}


def test_adherence_counts_only_due_run_workouts(sessions, apply):
    user = ev.user_key()
    _training_plan(user, apply)
    with sessions() as s:
        result = analytics.adherence(s, user, MON, date(2026, 11, 22), NOW)
    assert result.eligible_workouts == 3  # easy, tempo, long; not rest, today or tomorrow
    assert result.completed_workouts == 2
    assert result.missed_workouts == 1
    assert (result.manually_completed, result.completed_with_activity) == (1, 1)
    assert result.adherence_pct == pytest.approx(66.7)
    assert result.planned_distance_m == 38_000
    assert result.completed_distance_m == 12_000  # only the matched activity
    assert result.upcoming_workouts == 2


def test_adherence_today_follows_the_plan_time_zone(sessions, apply):
    user = ev.user_key()
    item = ev.workout(date(2026, 11, 20))
    plan = ev.Plan(user, MON, [item], tz="Pacific/Kiritimati")  # UTC+14
    apply(plan.created())
    apply(plan.activated(datetime(2026, 11, 1, tzinfo=UTC)))
    # 12:00 UTC on the 20th is already the 21st in Kiritimati: the workout is due.
    with sessions() as s:
        result = analytics.adherence(s, user, MON, date(2026, 11, 22), NOW)
    assert result.eligible_workouts == 1 and result.missed_workouts == 1


def test_planned_vs_actual_per_week(sessions, apply):
    user = ev.user_key()
    _training_plan(user, apply)
    with sessions() as s:
        weeks = analytics.planned_vs_actual(s, user, MON, date(2026, 11, 22), NOW)
    first = weeks[0]
    assert first.planned_workouts == 3 and first.eligible_workouts == 3
    assert first.completed_as_planned == 1  # manual completion
    assert first.completed_different_distance == 1  # 12 km vs 10 km planned (> 10 %)
    assert first.missed_workouts == 1
    assert first.unplanned_runs == 1
    assert first.planned_distance_m == 38_000 and first.actual_distance_m == 17_000
    assert first.completion_pct == pytest.approx(66.7)
    assert weeks[1].planned_workouts == 0 and weeks[1].completion_pct is None
    assert weeks[2].eligible_workouts == 0 and weeks[2].planned_workouts == 2


def test_unmatch_reschedule_and_remove_update_analytics(sessions, apply):
    user = ev.user_key()
    plan, ids = _training_plan(user, apply)
    apply(plan.unmatched(ids["tempo"]["id"], ids["run_id"]), ev.WORKOUTS)
    apply(plan.rescheduled(ids["long"]["id"], MON + timedelta(days=6), date(2026, 11, 27)))
    apply(plan.removed(ids["easy"]["id"]), ev.WORKOUTS)
    with sessions() as s:
        result = analytics.adherence(s, user, MON, date(2026, 11, 30), NOW)
        weeks = analytics.weekly(s, user, MON, date(2026, 11, 30))
    assert result.eligible_workouts == 1  # tempo only (now missed)
    assert result.completed_workouts == 0 and result.adherence_pct == 0.0
    assert weeks[0].planned_workouts == 1  # easy removed, long moved away
    assert weeks[3].planned_workouts == 1 and weeks[3].planned_distance_m == 20_000


def test_workouts_before_activation_are_not_counted(sessions, apply):
    user = ev.user_key()
    _training_plan(user, apply, activated_at=datetime(2026, 11, 10, 9, tzinfo=UTC))
    with sessions() as s:
        result = analytics.adherence(s, user, MON, date(2026, 11, 22), NOW)
    # Only completed week-1 workouts still count; the missed long run predates activation.
    assert result.eligible_workouts == 2 and result.completed_workouts == 2
    assert result.missed_workouts == 0


def test_archived_plan_stops_counting_later_workouts(sessions, apply):
    user = ev.user_key()
    plan, _ = _training_plan(user, apply)
    apply(plan.archived(datetime(2026, 11, 10, 9, tzinfo=UTC)))
    with sessions() as s:
        result = analytics.adherence(s, user, MON, date(2026, 11, 30), NOW)
    assert result.eligible_workouts == 3 and result.upcoming_workouts == 0


def test_frequency_and_streak(sessions, apply):
    user = ev.user_key()
    for day in (MON, MON + timedelta(days=1), MON + timedelta(days=8), date(2026, 11, 17)):
        apply(ev.activity(user, day))
    with sessions() as s:
        result = analytics.frequency(s, user, MON, date(2026, 11, 22), date(2026, 11, 20))
    assert (result.weeks, result.runs, result.active_days) == (3, 4, 4)
    assert result.average_runs_per_week == pytest.approx(1.33)
    assert result.current_streak_weeks == 3


def test_activities_list_with_filters_and_matching(sessions, apply):
    user = ev.user_key()
    _training_plan(user, apply)
    with sessions() as s:
        items, total = analytics.activities(s, user, MON, date(2026, 11, 22), limit=1)
        long_items, long_total = analytics.activities(
            s, user, MON, date(2026, 11, 22), limit=10, min_distance_m=10_000
        )
    assert total == 2 and len(items) == 1 and items[0].distance_m == 5000  # newest first
    assert long_total == 1 and long_items[0].matched_workout_type == "tempo"
    assert long_items[0].pace_s_per_km == pytest.approx(300.0)


# ------------------------------------------------------------------------------ freshness
def test_sync_status_states(sessions, apply):
    user = ev.user_key()
    apply(ev.activity(user, MON))
    kwargs = {"worker_stale_seconds": 120, "parked_alert_seconds": 600}
    now = datetime.now(UTC)
    with sessions() as s:
        assert analytics.sync_status(s, user, now, **kwargs).state == "stalled"
        s.add(WorkerHeartbeat(name="progress-worker", beat_at=now))
        s.commit()
        assert analytics.sync_status(s, user, now, **kwargs).state == "unknown"
        from app.db.models import ConsumerOffset, DeadLetterEvent

        s.add(ConsumerOffset(topic="t", partition=0, committed_offset=5, high_watermark=7))
        s.commit()
        status = analytics.sync_status(s, user, now, **kwargs)
        assert status.state == "catching_up" and status.pending_events == 2
        s.get(ConsumerOffset, ("t", 0)).committed_offset = 7
        s.commit()
        status = analytics.sync_status(s, user, now, **kwargs)
        assert status.state == "synchronized" and status.last_processed_at is not None
        s.add(
            DeadLetterEvent(
                topic="t",
                partition=0,
                offset=1,
                user_key=user,
                reason="invalid",
                error="x",
                raw="{}",
            )
        )
        s.commit()
        assert analytics.sync_status(s, user, now, **kwargs).state == "incomplete"
        assert analytics.sync_status(s, ev.user_key(), now, **kwargs).state == "synchronized"
    with sessions() as s:
        assert s.scalar(select(func.count()).select_from(ActivityProjection)) == 1


# ------------------------------------------------------------------- more plan transitions
def test_workout_updated_and_proposal_applied(sessions, apply):
    user = ev.user_key()
    a, b = ev.workout(MON, distance_m=8000), ev.workout(MON + timedelta(days=1), distance_m=5000)
    plan = ev.Plan(user, MON, [a, b])
    apply(plan.created())
    apply(plan.activated(datetime(2026, 11, 1, tzinfo=UTC)))
    updated = {**a, "distance_m": 12_000, "date": (MON + timedelta(days=2)).isoformat()}
    apply(
        ev.plan_event(
            plan,
            "workout.updated",
            {
                "workout": updated,
                "changed_fields": ["distance_m", "date"],
                "previous_date": MON.isoformat(),
            },
        ),
        ev.WORKOUTS,
    )
    added = ev.workout(MON + timedelta(days=9), type_="long", distance_m=18_000)
    apply(
        ev.plan_event(
            plan,
            "plan.proposal_applied",
            {
                "proposal_id": str(uuid.uuid4()),
                "upserted": [added],
                "removed_workout_ids": [b["id"]],
                "operations": [],
            },
        )
    )
    with sessions() as s:
        weeks = analytics.weekly(s, user, MON, MON + timedelta(days=13))
    assert (weeks[0].planned_workouts, weeks[0].planned_distance_m) == (1, 12_000)
    assert (weeks[1].planned_workouts, weeks[1].planned_distance_m) == (1, 18_000)


def test_plan_replaced_counts_each_plan_only_while_active(sessions, apply):
    user = ev.user_key()
    old = ev.Plan(user, MON, [ev.workout(MON), ev.workout(MON + timedelta(days=8))])
    apply(old.created())
    apply(old.activated(datetime(2026, 11, 1, tzinfo=UTC)))
    switch = datetime(2026, 11, 7, 10, tzinfo=UTC)
    new = ev.Plan(
        user, MON, [ev.workout(MON + timedelta(days=1)), ev.workout(MON + timedelta(days=9))]
    )
    apply(new.created())
    apply(new.activated(switch))
    apply(
        ev.plan_event(
            old, "plan.archived", {"reason": "replaced", "replaced_by_plan_id": new.plan_id}, switch
        )
    )
    with sessions() as s:
        result = analytics.adherence(s, user, MON, MON + timedelta(days=13), NOW)
    # Old plan: only its week-1 workout (before the switch). New plan: only week 2.
    assert result.eligible_workouts == 2


def test_plan_restored_replaces_the_schedule(sessions, apply):
    user = ev.user_key()
    keep, drop = ev.workout(MON), ev.workout(MON + timedelta(days=1))
    plan = ev.Plan(user, MON, [keep, drop])
    apply(plan.created())
    apply(plan.activated(datetime(2026, 11, 1, tzinfo=UTC)))
    back = ev.workout(MON + timedelta(days=3), distance_m=9000)
    apply(
        ev.plan_event(
            plan,
            "plan.restored",
            {
                "restored_from_version": 1,
                "workouts": [keep, back],
                "removed_workout_ids": [drop["id"]],
            },
        )
    )
    with sessions() as s:
        week_row = analytics.weekly(s, user, MON, MON)[0]
    assert (week_row.planned_workouts, week_row.planned_distance_m) == (2, 17_000)


def test_missing_optional_metrics_and_total_duration(sessions, apply):
    user = ev.user_key()
    event = ev.activity(user, MON, distance_m=0, moving_s=None, elapsed_s=None)
    event["payload"]["activity"]["average_heart_rate"] = None
    apply(event)  # e.g. a treadmill run without distance
    apply(ev.activity(user, MON, distance_m=10_000, moving_s=3000, elapsed_s=3300))
    with sessions() as s:
        row = analytics.weekly(s, user, MON, MON)[0]
        items, _ = analytics.activities(s, user, MON, MON, limit=10)
    assert row.run_count == 2 and row.distance_m == 10_000
    assert (row.moving_duration_s, row.elapsed_duration_s) == (3000, 3300)
    assert row.average_pace_s_per_km == 300.0  # the zero-distance run does not distort pace
    zero = next(i for i in items if i.distance_m == 0)
    assert zero.pace_s_per_km is None and zero.average_heart_rate is None


def test_runs_without_moving_time_use_their_recorded_duration_visibly(sessions, apply):
    user = ev.user_key()
    apply(ev.activity(user, MON, distance_m=10_000, moving_s=3000, elapsed_s=3600))
    # A manual entry: one run time, stored as elapsed duration.
    apply(ev.activity(user, MON, distance_m=5_000, moving_s=None, elapsed_s=1750))
    with sessions() as s:
        row = analytics.weekly(s, user, MON, MON)[0]
        items, _ = analytics.activities(s, user, MON, MON, limit=10)
    # Moving time of the device run (never its elapsed 3600) + the manual run's duration.
    assert row.average_pace_s_per_km == pytest.approx((3000 + 1750) / 15)
    assert row.pace_elapsed_runs == 1
    assert {i.pace_basis for i in items} == {"moving", "elapsed"}
    assert row.moving_duration_s == 3000 and row.elapsed_duration_s == 5350  # never mixed
