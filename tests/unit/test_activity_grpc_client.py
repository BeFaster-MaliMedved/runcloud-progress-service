"""The Activity Service gRPC client against a real in-process gRPC server (fake servicer)."""

from __future__ import annotations

import uuid
from concurrent import futures
from datetime import UTC, date, datetime

import grpc
import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from app.clients.activity_grpc import ActivityGrpcClient, ActivityServiceError
from runcloud_proto import activity_service_pb2 as pb
from runcloud_proto import activity_service_pb2_grpc as pb_grpc

IDS = [uuid.uuid4() for _ in range(5)]


def ts(value: datetime) -> Timestamp:
    stamp = Timestamp()
    stamp.FromDatetime(value)
    return stamp


class FakeServicer(pb_grpc.ActivityServiceServicer):
    def __init__(self) -> None:
        self.metadata: list[dict[str, str]] = []
        self.fail_next = 0
        self.fail_code = grpc.StatusCode.UNAVAILABLE

    def _check(self, context) -> None:
        self.metadata.append(dict(context.invocation_metadata()))
        if self.fail_next:
            self.fail_next -= 1
            context.abort(self.fail_code, "simulated")

    def ListActivities(self, request, context):
        self._check(context)
        start = int(request.page_token or 0)
        page = IDS[start : start + request.page_size]
        next_token = str(start + len(page)) if start + len(page) < len(IDS) else ""
        return pb.ListActivitiesResponse(
            activities=[
                pb.Activity(
                    activity_id=str(i),
                    source=pb.ACTIVITY_SOURCE_GARMIN,
                    activity_type="running",
                    start_time=ts(datetime(2026, 11, 2, 7, tzinfo=UTC)),
                    local_date=pb.LocalDate(year=2026, month=11, day=2),
                    distance_m=5000,
                    elapsed_duration_s=1600,
                    updated_at=ts(datetime(2026, 11, 2, 9, tzinfo=UTC)),
                )
                for i in page
            ],
            next_page_token=next_token,
        )

    def GetActivity(self, request, context):
        self._check(context)
        context.abort(grpc.StatusCode.NOT_FOUND, "no such activity")

    def GetActivitySummary(self, request, context):
        self._check(context)
        return pb.ActivitySummary(
            activity_count=2,
            total_distance_m=12_000,
            first_date=pb.LocalDate(year=2026, month=11, day=2),
        )


@pytest.fixture
def served():
    servicer = FakeServicer()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    pb_grpc.add_ActivityServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    sleeps: list[float] = []
    client = ActivityGrpcClient(
        f"127.0.0.1:{port}",
        service_name="progress-service",
        service_token="s" * 40,
        page_size=2,
        max_retries=2,
        sleep=sleeps.append,
    )
    yield servicer, client, sleeps
    client.close()
    server.stop(None)


def test_paginates_and_sends_service_metadata(served):
    servicer, client, _ = served
    items = list(client.list_activities("t:o", date(2026, 1, 1), date(2026, 12, 1)))
    assert [a.activity_id for a in items] == IDS
    assert items[0].source == "garmin" and items[0].moving_duration_s is None
    assert items[0].local_date == date(2026, 11, 2)
    assert len(servicer.metadata) == 3  # 5 items, pages of 2
    first = servicer.metadata[0]
    assert first["x-service-name"] == "progress-service"
    assert first["x-service-token"] == "s" * 40
    assert first["x-purpose"] == "backfill"
    # One request id correlates all pages of one listing.
    assert len({m["x-request-id"] for m in servicer.metadata}) == 1


def test_summary_and_not_found(served):
    servicer, client, _ = served
    summary = client.summary("t:o", date(2026, 1, 1), date(2026, 12, 1))
    assert (summary.activity_count, summary.total_distance_m) == (2, 12_000)
    assert summary.first_date == date(2026, 11, 2) and summary.last_date is None
    assert servicer.metadata[-1]["x-purpose"] == "verification"
    assert client.get_activity("t:o", uuid.uuid4()) is None


def test_unavailable_is_retried_with_backoff(served):
    servicer, client, sleeps = served
    servicer.fail_next = 2
    summary = client.summary("t:o", date(2026, 1, 1), date(2026, 12, 1))
    assert summary.activity_count == 2
    assert sleeps == [0.5, 1.0]


def test_retries_are_bounded(served):
    servicer, client, sleeps = served
    servicer.fail_next = 5
    with pytest.raises(ActivityServiceError) as caught:
        client.summary("t:o", date(2026, 1, 1), date(2026, 12, 1))
    assert caught.value.code == grpc.StatusCode.UNAVAILABLE and caught.value.retryable
    assert len(sleeps) == 2


def test_permission_errors_are_not_retried(served):
    servicer, client, sleeps = served
    servicer.fail_next, servicer.fail_code = 1, grpc.StatusCode.PERMISSION_DENIED
    with pytest.raises(ActivityServiceError) as caught:
        client.summary("t:o", date(2026, 1, 1), date(2026, 12, 1))
    assert caught.value.code == grpc.StatusCode.PERMISSION_DENIED and sleeps == []


def test_deadline_is_enforced():
    # Nothing listens on port 1: the call fails within the deadline instead of hanging.
    client = ActivityGrpcClient(
        "127.0.0.1:1",
        service_name="progress-service",
        service_token="s" * 40,
        deadline_seconds=0.5,
        max_retries=0,
    )
    with pytest.raises(ActivityServiceError) as caught:
        client.summary("t:o", date(2026, 1, 1), date(2026, 12, 1))
    assert caught.value.retryable
    client.close()
