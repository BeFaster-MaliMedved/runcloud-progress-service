"""Rebuild / backfill from the source services, verification and Kafka-history guard."""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import func, select

from app.clients.activity_grpc import SourceActivity, SourceSummary
from app.db.models import ActivityProjection, RebuildRun, UserSync, WeeklyProgress
from app.services import analytics, rebuild
from tests import events as ev

pytestmark = pytest.mark.integration
MON = date(2026, 11, 2)
NOW = datetime(2026, 11, 20, 12, tzinfo=UTC)


def source_activity(day: date, distance: float = 10_000, updated=None, activity_id=None):
    return SourceActivity(
        activity_id=activity_id or uuid.uuid4(),
        source="garmin",
        activity_type="running",
        start_time=datetime(day.year, day.month, day.day, 7, tzinfo=UTC),
        local_date=day,
        distance_m=distance,
        moving_duration_s=distance * 0.3,
        elapsed_duration_s=distance * 0.31,
        average_heart_rate=None,
        updated_at=updated or datetime(2026, 11, 1, tzinfo=UTC),
    )


class FakeActivities:
    def __init__(self, data: dict[str, list[SourceActivity]], fail_for: set[str] = frozenset()):
        self.data = data
        self.fail_for = fail_for
        self.summary_offset = 0

    def list_activities(self, user_key, start, end, **_):
        if user_key in self.fail_for:
            raise RuntimeError("source unavailable")
        return [a for a in self.data.get(user_key, []) if start <= a.local_date <= end]

    def summary(self, user_key, start, end, **_):
        items = self.list_activities(user_key, start, end)
        return SourceSummary(
            activity_count=len(items) + self.summary_offset,
            total_distance_m=sum(a.distance_m for a in items),
            total_moving_duration_s=0,
            total_elapsed_duration_s=0,
            first_date=None,
            last_date=None,
        )

    def user_keys(self, **_):
        return list(self.data)


class FakeTraining:
    def __init__(self, plans: dict[str, list[dict]]):
        self.plans = plans

    def user_plans(self, user_key):
        return self.plans.get(user_key, [])

    def user_keys(self):
        return list(self.plans)


def plan_snapshot(workouts, version=4, status="active"):
    return {
        "plan_id": str(uuid.uuid4()),
        "version": version,
        "status": status,
        "time_zone": "UTC",
        "start_date": "2026-11-02",
        "end_date": "2027-01-24",
        "race_date": None,
        "activated_at": "2026-11-01T09:00:00+00:00",
        "ended_at": None,
        "updated_at": "2026-11-05T09:00:00+00:00",
        "workouts": workouts,
    }


def snapshot_workout(day, status="planned", completion=None, type_="easy", distance=8000):
    return {
        "workout_id": str(uuid.uuid4()),
        "date": day.isoformat(),
        "type": type_,
        "title": "x",
        "distance_m": distance,
        "duration_s": None,
        "status": status,
        "completion": completion,
    }


def run(sessions, activities, training, users=None):
    return rebuild.rebuild(
        sessions,
        activities,
        training,
        users=users,
        history_years=2,
        batch_size=1,
    )


def test_rebuild_from_services_restores_lost_projections(sessions, apply):
    user = ev.user_key()
    runs = [source_activity(MON), source_activity(MON + timedelta(days=9), 5000)]
    done = snapshot_workout(
        MON, "completed", {"source": "activity", "activity_id": str(runs[0].activity_id)}
    )
    missed = snapshot_workout(MON + timedelta(days=3))
    activities = FakeActivities({user: runs})
    training = FakeTraining({user: [plan_snapshot([done, missed])]})
    # The consumer had a stale projection of a run that was deleted at the source.
    apply(ev.activity(user, MON + timedelta(days=1), distance_m=99_000))

    result = run(sessions, activities, training)

    assert result.status == "completed"
    assert (result.users_total, result.users_done, result.activities, result.workouts) == (
        1,
        1,
        2,
        2,
    )
    with sessions() as s:
        assert s.get(WeeklyProgress, (user, MON)).distance_m == 10_000
        adherence = analytics.adherence(s, user, MON, MON + timedelta(days=20), NOW)
        assert s.get(UserSync, user).last_rebuilt_at is not None
    assert (adherence.eligible_workouts, adherence.completed_workouts) == (2, 1)
    assert adherence.completed_distance_m == 10_000

    # Rerunning is idempotent.
    again = run(sessions, activities, training, users=[user])
    assert again.status == "completed"
    with sessions() as s:
        assert s.get(WeeklyProgress, (user, MON)).run_count == 1
        assert s.scalar(select(func.count()).select_from(ActivityProjection)) == 3


def test_rebuild_keeps_state_newer_than_the_snapshot(sessions, apply):
    user = ev.user_key()
    activity_id = uuid.uuid4()
    later = datetime(2026, 11, 3, tzinfo=UTC)
    apply(ev.activity(user, MON, distance_m=11_000, activity_id=activity_id, occurred_at=later))
    snapshot = source_activity(
        MON, 10_000, updated=later - timedelta(hours=1), activity_id=activity_id
    )
    activities = FakeActivities({user: [snapshot]})
    rebuild.rebuild_user(sessions, activities, FakeTraining({}), user, history_years=2, now=NOW)
    with sessions() as s:
        assert s.get(WeeklyProgress, (user, MON)).distance_m == 11_000


def test_failures_and_mismatches_are_recorded_and_the_run_continues(sessions):
    good, bad = ev.user_key(), ev.user_key()
    activities = FakeActivities(
        {good: [source_activity(MON)], bad: [source_activity(MON)]}, fail_for={bad}
    )
    activities.summary_offset = 1  # the source reports one more activity than it listed
    result = run(sessions, activities, FakeTraining({}))

    assert result.status == "completed_with_errors"
    assert result.users_done == 2 and result.users_failed == 1
    assert bad in result.details["failed_users"]
    assert "activity count" in result.details["mismatches"][good][0]
    with sessions() as s:
        stored = s.scalars(select(RebuildRun)).one()
    assert stored.finished_at is not None and stored.mismatches == 1


def test_parked_events_newer_than_a_plan_snapshot_still_apply(sessions, apply):
    user = ev.user_key()
    item = ev.workout(MON)
    plan = ev.Plan(user, MON, [item])
    plan.created(), plan.activated()  # versions 1-2 consumed elsewhere; the snapshot has v2
    later = plan.completed_manual(item["id"])  # v3 arrives early and is parked
    assert apply(later, ev.WORKOUTS) == "parked"
    snapshot = plan_snapshot([{**snapshot_workout(MON), "workout_id": item["id"]}], version=2)
    snapshot["plan_id"] = plan.plan_id
    rebuild.rebuild_user(
        sessions,
        FakeActivities({}),
        FakeTraining({user: [snapshot]}),
        user,
        history_years=2,
        now=NOW,
    )
    with sessions() as s:
        adherence = analytics.adherence(s, user, MON, MON + timedelta(days=6), NOW)
    assert adherence.completed_workouts == 1


def test_kafka_replay_refuses_incomplete_history():
    rebuild.check_complete_history({("runcloud.activities", 0): 0})
    with pytest.raises(rebuild.IncompleteHistory, match="no longer holds"):
        rebuild.check_complete_history(
            {("runcloud.activities", 0): 0, ("runcloud.workouts", 1): 42}
        )


def test_history_windows_respect_the_grpc_range_limit():
    windows = rebuild._windows(date(2026, 12, 10), 10)
    assert windows[0][1] == date(2026, 12, 11)
    assert windows[-1][0] == date(2026, 12, 10) - timedelta(days=3660)
    for start, end in windows:
        assert (end - start).days <= rebuild.WINDOW_DAYS
    assert all(
        windows[i + 1][1] == windows[i][0] - timedelta(days=1) for i in range(len(windows) - 1)
    )
