"""gRPC client of the Activity Service (runcloud.activity.v1.ActivityService).

Used for analytics recovery only (historical backfill, reconciliation, verification), with
this service's explicit grant: metadata x-service-name / x-service-token (GRPC_SERVICE_TOKEN),
x-purpose, and x-request-id for correlation. No Activity Service database credentials exist
here. Every call has a deadline (GRPC_DEADLINE_SECONDS); UNAVAILABLE / DEADLINE_EXCEEDED /
RESOURCE_EXHAUSTED are retried a bounded number of times (GRPC_MAX_RETRIES) with backoff;
anything else fails immediately as ActivityServiceError.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, TypeVar

import grpc

from runcloud_proto import activity_service_pb2 as pb
from runcloud_proto import activity_service_pb2_grpc as pb_grpc

logger = logging.getLogger(__name__)
RETRYABLE = frozenset(
    {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
    }
)
SOURCES = {
    pb.ACTIVITY_SOURCE_GARMIN: "garmin",
    pb.ACTIVITY_SOURCE_MANUAL: "manual",
    pb.ACTIVITY_SOURCE_DEMO: "demo",
}
T = TypeVar("T")


class ActivityServiceError(Exception):
    def __init__(self, code: grpc.StatusCode, message: str) -> None:
        super().__init__(f"{code.name}: {message}")
        self.code = code
        self.retryable = code in RETRYABLE


@dataclass(frozen=True)
class SourceActivity:
    activity_id: uuid.UUID
    source: str
    activity_type: str
    start_time: datetime
    local_date: date
    distance_m: float
    moving_duration_s: float | None
    elapsed_duration_s: float
    average_heart_rate: int | None
    updated_at: datetime


@dataclass(frozen=True)
class SourceSummary:
    activity_count: int
    total_distance_m: float
    total_moving_duration_s: float
    total_elapsed_duration_s: float
    first_date: date | None
    last_date: date | None


def _local(value: pb.LocalDate) -> date:
    return date(value.year, value.month, value.day)


def _pb_date(value: date) -> pb.LocalDate:
    return pb.LocalDate(year=value.year, month=value.month, day=value.day)


def _activity(message: pb.Activity) -> SourceActivity:
    return SourceActivity(
        activity_id=uuid.UUID(message.activity_id),
        source=SOURCES.get(message.source, "unknown"),
        activity_type=message.activity_type,
        start_time=message.start_time.ToDatetime(tzinfo=UTC),
        local_date=_local(message.local_date),
        distance_m=message.distance_m,
        moving_duration_s=(
            message.moving_duration_s if message.HasField("moving_duration_s") else None
        ),
        elapsed_duration_s=message.elapsed_duration_s,
        average_heart_rate=(
            message.average_heart_rate if message.HasField("average_heart_rate") else None
        ),
        updated_at=message.updated_at.ToDatetime(tzinfo=UTC),
    )


class ActivityGrpcClient:
    def __init__(
        self,
        target: str,
        *,
        service_name: str,
        service_token: str,
        deadline_seconds: float = 5,
        max_retries: int = 2,
        page_size: int = 200,
        channel: grpc.Channel | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.channel = channel or grpc.insecure_channel(target)
        self.stub = pb_grpc.ActivityServiceStub(self.channel)
        self.service_name = service_name
        self.service_token = service_token
        self.deadline = deadline_seconds
        self.max_retries = max_retries
        self.page_size = page_size
        self.sleep = sleep

    def close(self) -> None:
        self.channel.close()

    def _metadata(self, purpose: str, request_id: str | None) -> tuple[tuple[str, str], ...]:
        return (
            ("x-service-name", self.service_name),
            ("x-service-token", self.service_token),
            ("x-purpose", purpose),
            ("x-request-id", request_id or f"progress-{uuid.uuid4()}"),
        )

    def _call(self, name: str, method: Callable[..., T], request: Any, purpose: str, rid) -> T:
        metadata = self._metadata(purpose, rid)
        for attempt in range(self.max_retries + 1):
            try:
                return method(request, metadata=metadata, timeout=self.deadline)
            except grpc.RpcError as exc:
                code = exc.code() if hasattr(exc, "code") else grpc.StatusCode.UNKNOWN
                error = ActivityServiceError(code, exc.details() if hasattr(exc, "details") else "")
                if not error.retryable or attempt == self.max_retries:
                    raise error from None
                logger.warning("gRPC %s: %s (attempt %d), retrying", name, code.name, attempt + 1)
                self.sleep(min(0.5 * 2**attempt, 5))
        raise AssertionError("unreachable")  # pragma: no cover

    def list_activities(
        self,
        user_key: str,
        start: date,
        end: date,
        *,
        purpose: str = "backfill",
        request_id: str | None = None,
    ) -> Iterator[SourceActivity]:
        """All of the user's activities in [start, end] (at most 3 years), page by page; all
        pages share one request id."""
        request_id = request_id or f"progress-{uuid.uuid4()}"
        token = ""
        while True:
            response = self._call(
                "ListActivities",
                self.stub.ListActivities,
                pb.ListActivitiesRequest(
                    user_key=user_key,
                    from_date=_pb_date(start),
                    to_date=_pb_date(end),
                    page_size=self.page_size,
                    page_token=token,
                ),
                purpose,
                request_id,
            )
            for message in response.activities:
                yield _activity(message)
            token = response.next_page_token
            if not token:
                return

    def get_activity(
        self, user_key: str, activity_id: uuid.UUID, *, purpose: str = "reconciliation"
    ) -> SourceActivity | None:
        try:
            message = self._call(
                "GetActivity",
                self.stub.GetActivity,
                pb.GetActivityRequest(user_key=user_key, activity_id=str(activity_id)),
                purpose,
                None,
            )
        except ActivityServiceError as exc:
            if exc.code == grpc.StatusCode.NOT_FOUND:
                return None
            raise
        return _activity(message)

    def summary(
        self, user_key: str, start: date, end: date, *, purpose: str = "verification"
    ) -> SourceSummary:
        message = self._call(
            "GetActivitySummary",
            self.stub.GetActivitySummary,
            pb.GetActivitySummaryRequest(
                user_key=user_key, from_date=_pb_date(start), to_date=_pb_date(end)
            ),
            purpose,
            None,
        )
        return SourceSummary(
            activity_count=message.activity_count,
            total_distance_m=message.total_distance_m,
            total_moving_duration_s=message.total_moving_duration_s,
            total_elapsed_duration_s=message.total_elapsed_duration_s,
            first_date=_local(message.first_date) if message.HasField("first_date") else None,
            last_date=_local(message.last_date) if message.HasField("last_date") else None,
        )

    def user_keys(self, *, purpose: str = "backfill") -> Iterator[str]:
        token = ""
        while True:
            response = self._call(
                "ListUserKeys",
                self.stub.ListUserKeys,
                pb.ListUserKeysRequest(page_size=500, page_token=token),
                purpose,
                None,
            )
            yield from response.user_keys
            token = response.next_page_token
            if not token:
                return
