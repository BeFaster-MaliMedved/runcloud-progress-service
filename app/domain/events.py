"""The events the Progress Service consumes, as published by the Activity and Training Plan
services (docs/events/activity-events.md, docs/events/training-plan-events.md).

Envelope v1 and the payload of every handled type are validated; payload models ignore unknown
fields (producers may add optional fields within a schema version) but require what analytics
use. Only schema_version 1 exists; another version is rejected (dead letter) rather than guessed.
"""

from __future__ import annotations

import json
import uuid
from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

SUPPORTED_SCHEMA_VERSIONS = frozenset({1})

ACTIVITY_TYPES = frozenset({"activity.imported", "activity.updated", "activity.deleted"})
PLAN_TYPES = frozenset(
    {
        "plan.created",
        "plan.activated",
        "plan.archived",
        "plan.completed",
        "plan.restored",
        "plan.proposal_applied",
        "workout.added",
        "workout.updated",
        "workout.rescheduled",
        "workout.removed",
        "workout.completed",
        "workout.activity_matched",
        "workout.activity_unmatched",
    }
)
HANDLED_TYPES = ACTIVITY_TYPES | PLAN_TYPES


class InvalidEvent(Exception):
    """A message that can never be processed: goes to the dead-letter table."""


class _Lenient(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)


class Envelope(_Lenient):
    envelope_version: Literal[1]
    event_id: uuid.UUID
    event_type: str = Field(min_length=1, max_length=100)
    schema_version: int = Field(ge=1)
    occurred_at: datetime
    producer: str = Field(min_length=1, max_length=100)
    correlation_id: str = Field(max_length=128)
    causation_id: str | None = None
    user_id: str = Field(min_length=3, max_length=160)
    aggregate_id: str | None = None
    payload: dict[str, Any]


# ------------------------------------------------------------------------------ activities
class ActivityData(_Lenient):
    activity_id: uuid.UUID
    source: str = Field(max_length=16)
    activity_type: str = Field(max_length=64)
    start_time: datetime
    local_date: date
    distance_m: float | None = Field(default=None, ge=0)
    moving_duration_s: float | None = Field(default=None, ge=0)
    elapsed_duration_s: float | None = Field(default=None, ge=0)
    average_heart_rate: int | None = Field(default=None, ge=0, le=300)


class ActivityUpserted(_Lenient):
    activity: ActivityData


class ActivityDeleted(_Lenient):
    activity_id: uuid.UUID


# ---------------------------------------------------------------------------- training plans
class CompletionData(_Lenient):
    source: Literal["manual", "activity"]
    activity_id: uuid.UUID | None = None


class WorkoutData(_Lenient):
    id: uuid.UUID
    date: date
    type: str = Field(max_length=16)
    distance_m: float | None = Field(default=None, ge=0)
    duration_s: int | None = Field(default=None, ge=0)
    status: Literal["planned", "completed"] = "planned"
    completion: CompletionData | None = None


class _PlanPayload(_Lenient):
    plan_id: uuid.UUID
    plan_version: int = Field(ge=1)


class PlanContentData(_Lenient):
    start_date: date
    end_date: date
    time_zone: str = Field(min_length=1, max_length=64)
    workouts: tuple[WorkoutData, ...]


class PlanCreated(_PlanPayload):
    content: PlanContentData


class PlanStatusChanged(_PlanPayload):
    """plan.activated / plan.archived / plan.completed: only the transition matters here."""


class PlanRestored(_PlanPayload):
    workouts: tuple[WorkoutData, ...]


class PlanProposalApplied(_PlanPayload):
    upserted: tuple[WorkoutData, ...] = ()
    removed_workout_ids: tuple[uuid.UUID, ...] = ()


class WorkoutUpserted(_PlanPayload):
    """workout.added / workout.updated."""

    workout: WorkoutData


class WorkoutRescheduled(_PlanPayload):
    workout_id: uuid.UUID
    from_date: date
    to_date: date


class WorkoutRemoved(_PlanPayload):
    workout_id: uuid.UUID


class WorkoutCompleted(_PlanPayload):
    workout_id: uuid.UUID
    completion: CompletionData


class WorkoutMatched(_PlanPayload):
    workout_id: uuid.UUID
    activity_id: uuid.UUID
    completion: CompletionData


class WorkoutUnmatched(_PlanPayload):
    workout_id: uuid.UUID
    activity_id: uuid.UUID


PAYLOADS: dict[str, type[_Lenient]] = {
    "activity.imported": ActivityUpserted,
    "activity.updated": ActivityUpserted,
    "activity.deleted": ActivityDeleted,
    "plan.created": PlanCreated,
    "plan.activated": PlanStatusChanged,
    "plan.archived": PlanStatusChanged,
    "plan.completed": PlanStatusChanged,
    "plan.restored": PlanRestored,
    "plan.proposal_applied": PlanProposalApplied,
    "workout.added": WorkoutUpserted,
    "workout.updated": WorkoutUpserted,
    "workout.rescheduled": WorkoutRescheduled,
    "workout.removed": WorkoutRemoved,
    "workout.completed": WorkoutCompleted,
    "workout.activity_matched": WorkoutMatched,
    "workout.activity_unmatched": WorkoutUnmatched,
}
assert set(PAYLOADS) == HANDLED_TYPES


def parse_envelope(value: bytes | str | dict[str, Any] | None) -> Envelope:
    try:
        data = value if isinstance(value, dict) else json.loads(value or b"")
        return Envelope.model_validate(data)
    except (ValueError, ValidationError) as exc:
        raise InvalidEvent(f"Invalid envelope: {str(exc)[:300]}") from None


def parse_payload(envelope: Envelope) -> _Lenient:
    if envelope.schema_version not in SUPPORTED_SCHEMA_VERSIONS:
        raise InvalidEvent(
            f"Unsupported schema_version {envelope.schema_version} for {envelope.event_type}"
        )
    try:
        return PAYLOADS[envelope.event_type].model_validate(envelope.payload)
    except ValidationError as exc:
        raise InvalidEvent(f"Invalid {envelope.event_type} payload: {str(exc)[:300]}") from None
