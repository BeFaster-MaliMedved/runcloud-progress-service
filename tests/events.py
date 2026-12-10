"""Builders for envelopes exactly as the Activity and Training Plan services publish them."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, date, datetime, timedelta
from typing import Any

from runcloud_auth.testing import TEST_TENANT_ID

ACTIVITIES = "runcloud.activities"
PLANS = "runcloud.training-plans"
WORKOUTS = "runcloud.workouts"
BASE_TIME = datetime(2026, 11, 1, 8, 0, tzinfo=UTC)


def user_key(oid: str | None = None) -> str:
    return f"{TEST_TENANT_ID}:{oid or uuid.uuid4()}"


def envelope(
    event_type: str,
    user: str,
    payload: dict[str, Any],
    *,
    occurred_at: datetime | None = None,
    schema_version: int = 1,
    event_id: uuid.UUID | None = None,
) -> dict[str, Any]:
    return {
        "envelope_version": 1,
        "event_id": str(event_id or uuid.uuid4()),
        "event_type": event_type,
        "schema_version": schema_version,
        "occurred_at": (occurred_at or BASE_TIME).isoformat(),
        "producer": "activity-service" if event_type.startswith("activity.") else "training",
        "correlation_id": str(uuid.uuid4()),
        "causation_id": None,
        "user_id": user,
        "aggregate_id": None,
        "payload": payload,
    }


def raw(event: dict[str, Any]) -> bytes:
    return json.dumps(event).encode()


# ------------------------------------------------------------------------------ activities
def activity(
    user: str,
    day: date,
    *,
    distance_m: float = 10_000,
    moving_s: float | None = 3000,
    elapsed_s: float | None = 3100,
    activity_id: uuid.UUID | None = None,
    event_type: str = "activity.imported",
    occurred_at: datetime | None = None,
) -> dict[str, Any]:
    activity_id = activity_id or uuid.uuid4()
    return envelope(
        event_type,
        user,
        {
            "activity": {
                "activity_id": str(activity_id),
                "source": "manual",
                "activity_type": "running",
                "start_time": datetime(day.year, day.month, day.day, 7, tzinfo=UTC).isoformat(),
                "local_date": day.isoformat(),
                "utc_offset_minutes": 0,
                "distance_m": distance_m,
                "moving_duration_s": moving_s,
                "elapsed_duration_s": elapsed_s,
                "average_pace_s_per_km": None,
                "average_heart_rate": 150,
            }
        },
        occurred_at=occurred_at,
    )


def activity_deleted(
    user: str, activity_id: str | uuid.UUID, *, occurred_at: datetime | None = None
) -> dict[str, Any]:
    return envelope(
        "activity.deleted",
        user,
        {"activity_id": str(activity_id), "source": "manual"},
        occurred_at=occurred_at,
    )


# ---------------------------------------------------------------------------------- plans
def workout(
    day: date,
    *,
    type_: str = "easy",
    distance_m: float | None = 8000,
    workout_id: uuid.UUID | None = None,
    status: str = "planned",
    completion: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "id": str(workout_id or uuid.uuid4()),
        "date": day.isoformat(),
        "type": type_,
        "title": type_.title(),
        "distance_m": distance_m,
        "duration_s": None,
        "status": status,
        "completion": completion,
    }


class Plan:
    """Emits a plan's events with consecutive versions, like the Training Plan Service."""

    def __init__(self, user: str, start: date, workouts: list[dict[str, Any]], tz: str = "UTC"):
        self.user = user
        self.plan_id = str(uuid.uuid4())
        self.version = 0
        self.start = start
        self.workouts = workouts
        self.tz = tz

    def _next(
        self, event_type: str, body: dict[str, Any], occurred_at: datetime | None = None
    ) -> dict[str, Any]:
        self.version += 1
        return envelope(
            event_type,
            self.user,
            {"plan_id": self.plan_id, "plan_version": self.version, **body},
            occurred_at=occurred_at or BASE_TIME + timedelta(minutes=self.version),
        )

    def created(self) -> dict[str, Any]:
        return self._next(
            "plan.created",
            {
                "content": {
                    "start_date": self.start.isoformat(),
                    "end_date": (self.start + timedelta(days=83)).isoformat(),
                    "time_zone": self.tz,
                    "workouts": self.workouts,
                }
            },
        )

    def activated(self, at: datetime | None = None) -> dict[str, Any]:
        return self._next("plan.activated", {"replaced_plan_id": None}, at)

    def archived(self, at: datetime | None = None) -> dict[str, Any]:
        return self._next("plan.archived", {"reason": "user"}, at)

    def completed_manual(self, workout_id: str) -> dict[str, Any]:
        return self._next(
            "workout.completed",
            {"workout_id": workout_id, "completion": {"source": "manual", "activity_id": None}},
        )

    def matched(self, workout_id: str, activity_id: str) -> dict[str, Any]:
        return self._next(
            "workout.activity_matched",
            {
                "workout_id": workout_id,
                "activity_id": activity_id,
                "decided_by": "auto",
                "completion": {"source": "activity", "activity_id": activity_id},
                "activity": {"local_date": "2026-11-02", "distance_m": 1.0},
            },
        )

    def unmatched(self, workout_id: str, activity_id: str) -> dict[str, Any]:
        return self._next(
            "workout.activity_unmatched",
            {"workout_id": workout_id, "activity_id": activity_id, "decided_by": "user"},
        )

    def rescheduled(self, workout_id: str, from_date: date, to_date: date) -> dict[str, Any]:
        return self._next(
            "workout.rescheduled",
            {
                "workout_id": workout_id,
                "from_date": from_date.isoformat(),
                "to_date": to_date.isoformat(),
            },
        )

    def removed(self, workout_id: str) -> dict[str, Any]:
        return self._next("workout.removed", {"workout_id": workout_id})

    def added(self, item: dict[str, Any]) -> dict[str, Any]:
        return self._next("workout.added", {"workout": item})


def plan_event(
    plan: Plan, event_type: str, body: dict[str, Any], at: datetime | None = None
) -> dict[str, Any]:
    """Any further event of `plan` with the next version."""
    return plan._next(event_type, body, at)
