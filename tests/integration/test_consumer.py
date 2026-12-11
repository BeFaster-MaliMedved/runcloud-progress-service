"""Consumer semantics (commit after the DB commit, retries, dead letters) with a fake Kafka
consumer and the real database."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError

from app.core.config import Settings
from app.db.models import ConsumerOffset, DeadLetterEvent, WeeklyProgress
from app.messaging.consumer import ProgressConsumer
from app.services import projector
from tests import events as ev

pytestmark = pytest.mark.integration


@dataclass
class Message:
    payload: bytes | None
    position: int
    topic_name: str = ev.ACTIVITIES

    def error(self) -> None:
        return None

    def value(self) -> bytes | None:
        return self.payload

    def topic(self) -> str:
        return self.topic_name

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self.position


@dataclass
class FakeKafka:
    batches: list[list[Message]]
    commits: list[int] = field(default_factory=list)
    seeks: list[Any] = field(default_factory=list)

    def consume(self, num_messages: int, timeout: float) -> list[Message]:
        return self.batches.pop(0) if self.batches else []

    def commit(self, offsets: list[Any], asynchronous: bool) -> None:
        assert asynchronous is False
        self.commits.extend(tp.offset for tp in offsets)

    def seek(self, partition: Any) -> None:
        self.seeks.append((partition.topic, partition.partition, partition.offset))

    def assignment(self) -> list[Any]:
        from confluent_kafka import TopicPartition

        return [TopicPartition(ev.ACTIVITIES, 0)]

    def committed(self, partitions, timeout):
        from confluent_kafka import TopicPartition

        return [TopicPartition(ev.ACTIVITIES, 0, 2)]

    def get_watermark_offsets(self, partition, timeout):
        return (0, 5)

    def close(self) -> None:
        pass


def settings(**overrides: Any) -> Settings:
    values = {
        "database_url": "postgresql+psycopg://x:y@127.0.0.1:1/none",
        "auth_tenant_id": "11111111-2222-3333-4444-555555555555",
        "auth_oidc_metadata_url": "https://login.example/.well-known/openid-configuration",
        "auth_audience": "api://progress",
        "consumer_max_attempts": 3,
        **overrides,
    }
    return Settings(_env_file=None, **values)  # type: ignore[arg-type]


def test_messages_are_committed_after_processing(sessions):
    user = ev.user_key()
    event = ev.activity(user, date(2026, 11, 2))
    kafka = FakeKafka([[Message(ev.raw(event), 0), Message(ev.raw(event), 1)]])
    consumer = ProgressConsumer(settings(), sessions, kafka, sleep=lambda _: None)

    assert consumer.poll_once() == ["applied", "duplicate"]
    assert kafka.commits == [2]  # one commit per batch: the next offset to read
    with sessions() as s:
        assert s.get(WeeklyProgress, (user, date(2026, 11, 2))).run_count == 1


def test_invalid_message_is_dead_lettered_and_skipped(sessions):
    kafka = FakeKafka([[Message(b"{not json", 7)]])
    consumer = ProgressConsumer(settings(), sessions, kafka, sleep=lambda _: None)

    assert consumer.poll_once() == ["dead_letter_invalid"]
    assert kafka.commits == [8]
    with sessions() as s:
        row = s.scalars(select(DeadLetterEvent)).one()
    assert (row.offset, row.reason, row.raw) == (7, "invalid", "{not json")


def test_processing_errors_are_retried_then_dead_lettered(sessions, monkeypatch):
    calls = {"n": 0}
    sleeps: list[float] = []

    def failing(session, value, topic):
        calls["n"] += 1
        raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    monkeypatch.setattr(projector, "process", failing)
    event = ev.activity(ev.user_key(), date(2026, 11, 2))
    kafka = FakeKafka([[Message(ev.raw(event), 3)]])
    consumer = ProgressConsumer(settings(), sessions, kafka, sleep=sleeps.append)

    assert consumer.poll_once() == ["dead_letter_failed"]
    assert calls["n"] == 3 and sleeps == [2, 4]
    with sessions() as s:
        row = s.scalars(select(DeadLetterEvent)).one()
    assert row.event_type == "activity.imported" and row.user_key == event["user_id"]


def test_transient_error_then_success_is_not_dead_lettered(sessions, monkeypatch):
    real = projector.process
    calls = {"n": 0}

    def flaky(session, value, topic):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OperationalError("SELECT 1", {}, Exception("deadlock"))
        return real(session, value, topic)

    monkeypatch.setattr(projector, "process", flaky)
    kafka = FakeKafka([[Message(ev.raw(ev.activity(ev.user_key(), date(2026, 11, 2))), 0)]])
    consumer = ProgressConsumer(settings(), sessions, kafka, sleep=lambda _: None)

    assert consumer.poll_once() == ["applied"]
    with sessions() as s:
        assert s.scalar(select(func.count()).select_from(DeadLetterEvent)) == 0


def test_when_nothing_can_be_recorded_the_message_is_delivered_again(monkeypatch):
    def broken_sessions():
        raise OperationalError("SELECT 1", {}, Exception("database down"))

    event = ev.activity(ev.user_key(), date(2026, 11, 2))
    kafka = FakeKafka([[Message(ev.raw(event), 4), Message(ev.raw(event), 5)]])
    consumer = ProgressConsumer(settings(), broken_sessions, kafka, sleep=lambda _: None)

    assert consumer.poll_once() == []
    assert kafka.commits == []  # nothing committed: no event lost
    assert kafka.seeks == [(ev.ACTIVITIES, 0, 4)]


def test_lag_is_recorded(sessions):
    consumer = ProgressConsumer(settings(), sessions, FakeKafka([]), sleep=lambda _: None)
    consumer.record_lag()
    with sessions() as s:
        row = s.get(ConsumerOffset, (ev.ACTIVITIES, 0))
    assert (row.committed_offset, row.high_watermark) == (2, 5)


def test_consumer_restart_redelivery_does_not_double_count(sessions):
    user = ev.user_key()
    events = [ev.raw(ev.activity(user, date(2026, 11, 2))) for _ in range(2)]
    first = FakeKafka([[Message(events[0], 0), Message(events[1], 1)]])
    ProgressConsumer(settings(), sessions, first, sleep=lambda _: None).poll_once()
    # Crash before the commits reached Kafka: a new consumer gets both messages again.
    second = FakeKafka([[Message(events[0], 0), Message(events[1], 1)]])
    outcomes = ProgressConsumer(settings(), sessions, second, sleep=lambda _: None).poll_once()
    assert outcomes == ["duplicate", "duplicate"] and second.commits == [2]
    with sessions() as s:
        assert s.get(WeeklyProgress, (user, date(2026, 11, 2))).run_count == 2


def test_only_the_processed_prefix_of_a_batch_is_committed(sessions, monkeypatch):
    user = ev.user_key()
    messages = [Message(ev.raw(ev.activity(user, date(2026, 11, 2))), n) for n in range(3)]
    kafka = FakeKafka([messages])
    consumer = ProgressConsumer(settings(), sessions, kafka, sleep=lambda _: None)
    real = consumer.handle
    monkeypatch.setattr(
        consumer, "handle", lambda message: None if message.offset() == 1 else real(message)
    )

    assert consumer.poll_once() == ["applied"]  # offset 2 waits for offset 1
    assert kafka.commits == [1] and kafka.seeks == [(ev.ACTIVITIES, 0, 1)]


def test_worker_records_lag_periodically_and_when_caught_up(pg_url, sessions, monkeypatch):
    from app.db.models import WorkerHeartbeat
    from app.worker import Worker

    user = ev.user_key()
    batches = [[Message(ev.raw(ev.activity(user, date(2026, 11, 2))), n)] for n in range(3)]
    worker = Worker(
        settings(database_url=pg_url, lag_refresh_seconds=600), consumer=FakeKafka(batches)
    )
    recorded: list[int] = []
    monkeypatch.setattr(worker.consumer, "record_lag", lambda: recorded.append(1))
    monkeypatch.setattr("app.worker.HEARTBEAT_FILE", __import__("pathlib").Path("/dev/null"))
    # As on a freshly booted host: the monotonic clock is still below the refresh interval.
    monkeypatch.setattr("app.worker.time.monotonic", lambda: 5.0)

    worker.tick()  # first tick: due
    worker.tick()  # busy, not due: no broker round trips
    worker.tick()
    assert len(recorded) == 1
    worker.tick()  # idle: caught up, refresh once
    worker.tick()
    assert len(recorded) == 2
    with sessions() as s:
        assert s.get(WorkerHeartbeat, "progress-worker") is not None
    worker.engine.dispose()
