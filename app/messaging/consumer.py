"""Kafka consumer of runcloud.activities, runcloud.training-plans and runcloud.workouts.

- Offsets are committed manually, once per batch and only up to messages whose database
  transaction committed (or that were dead-lettered), so a crash re-delivers instead of losing
  an event.
- Duplicates are harmless: processed_events (same transaction) makes processing idempotent.
- Invalid messages (bad envelope/payload, unsupported schema version) are dead-lettered at once.
- Processing errors (database outage, deadlock, bug) are retried with exponential backoff up to
  CONSUMER_MAX_ATTEMPTS, then dead-lettered, so a poison message never blocks the partition
  forever. If even the dead letter cannot be written (database down), the consumer seeks back
  and the message is delivered again later; nothing is committed.
- Dead letters live in progress_db (dead_letter_events) with a truncated copy of the message for
  operators; they are never shown to users. Recovery: fix the cause, then rebuild the affected
  user (docs/development/analytics-rebuild.md).
"""

from __future__ import annotations

import json
import logging
import time
from datetime import UTC, datetime
from typing import Any, Protocol

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import Settings
from app.db.models import ConsumerOffset, DeadLetterEvent
from app.domain.events import InvalidEvent
from app.services import projector

logger = logging.getLogger(__name__)


class KafkaMessage(Protocol):
    def error(self) -> Any: ...
    def value(self) -> bytes | None: ...
    def topic(self) -> str: ...
    def partition(self) -> int: ...
    def offset(self) -> int: ...


class KafkaConsumer(Protocol):
    def consume(self, num_messages: int, timeout: float) -> list[Any]: ...
    def commit(self, offsets: list[Any], asynchronous: bool) -> Any: ...
    def seek(self, partition: Any) -> None: ...
    def assignment(self) -> list[Any]: ...
    def get_watermark_offsets(self, partition: Any, timeout: float) -> tuple[int, int]: ...
    def committed(self, partitions: list[Any], timeout: float) -> list[Any]: ...
    def close(self) -> None: ...


def topics(settings: Settings) -> list[str]:
    return [
        settings.kafka_activities_topic,
        settings.kafka_training_plans_topic,
        settings.kafka_workouts_topic,
    ]


def create_kafka_consumer(settings: Settings, group_id: str | None = None) -> KafkaConsumer:
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id or settings.kafka_consumer_group,
            "client.id": "progress-service",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(topics(settings))
    return consumer


class ProgressConsumer:
    def __init__(
        self,
        settings: Settings,
        session_factory: sessionmaker[Session],
        consumer: KafkaConsumer,
        sleep: Any = None,
    ) -> None:
        self.settings = settings
        self.session_factory = session_factory
        self.consumer = consumer
        self.sleep = sleep or time.sleep
        self.last_event_at: dict[tuple[str, int], datetime] = {}

    def poll_once(self, max_messages: int | None = None, timeout: float = 0.5) -> list[str]:
        """Process one batch. Offsets are committed once per batch (one broker round trip), and
        only for messages whose database transaction has committed (or that were dead-lettered):
        a crash re-delivers at most the current batch, which the event-id claim deduplicates."""
        outcomes: list[str] = []
        done: dict[tuple[str, int], int] = {}
        blocked: set[tuple[str, int]] = set()
        batch = self.consumer.consume(max_messages or self.settings.consumer_batch_size, timeout)
        for message in batch:
            if message.error():
                logger.warning("Kafka consumer error: %s", message.error())
                continue
            key = (message.topic(), message.partition())
            if key in blocked:
                continue  # an earlier message of this partition must be delivered again first
            outcome = self.handle(message)
            if outcome is None:  # could not even dead-letter it: deliver again later
                blocked.add(key)
                self._seek_back(message)
                continue
            done[key] = message.offset()
            self._remember(message)
            outcomes.append(outcome)
        self._commit(done)
        return outcomes

    def _commit(self, positions: dict[tuple[str, int], int]) -> None:
        if not positions:
            return
        from confluent_kafka import TopicPartition

        self.consumer.commit(
            offsets=[TopicPartition(t, p, offset + 1) for (t, p), offset in positions.items()],
            asynchronous=False,
        )

    def handle(self, message: KafkaMessage) -> str | None:
        for attempt in range(1, self.settings.consumer_max_attempts + 1):
            try:
                with self.session_factory() as session:
                    return projector.process(session, message.value(), message.topic())
            except InvalidEvent as exc:
                return self._dead_letter(message, str(exc), "invalid")
            except Exception as exc:  # database outage, deadlock, bug: bounded retries
                logger.warning(
                    "Processing %s[%s]@%s failed (attempt %d/%d): %s",
                    message.topic(),
                    message.partition(),
                    message.offset(),
                    attempt,
                    self.settings.consumer_max_attempts,
                    type(exc).__name__,
                )
                if attempt < self.settings.consumer_max_attempts:
                    self.sleep(min(2**attempt, 30))
                    continue
                return self._dead_letter(message, f"{type(exc).__name__}: {exc}", "failed")
        return None  # pragma: no cover

    def _dead_letter(self, message: KafkaMessage, error: str, reason: str) -> str | None:
        raw = (message.value() or b"").decode("utf-8", errors="replace")
        event_id = event_type = user_key = None
        try:
            data = json.loads(raw)
            event_id = str(data.get("event_id"))[:64]
            event_type = str(data.get("event_type"))[:100]
            user_key = str(data.get("user_id"))[:160]
        except (ValueError, AttributeError):
            pass
        try:
            with self.session_factory() as session:
                session.add(
                    DeadLetterEvent(
                        topic=message.topic(),
                        partition=message.partition(),
                        offset=message.offset(),
                        event_id=event_id,
                        event_type=event_type,
                        user_key=user_key,
                        reason=reason,
                        error=error[:1000],
                        raw=raw[:10000],
                    )
                )
                session.commit()
        except Exception:
            logger.exception("Could not dead-letter a message; it will be delivered again")
            return None
        logger.error(
            "Message %s[%s]@%s dead-lettered (%s): %s",
            message.topic(),
            message.partition(),
            message.offset(),
            reason,
            error[:200],
        )
        return f"dead_letter_{reason}"

    def _remember(self, message: KafkaMessage) -> None:
        self.last_event_at[(message.topic(), message.partition())] = datetime.now(UTC)

    def _seek_back(self, message: KafkaMessage) -> None:
        from confluent_kafka import TopicPartition

        self.consumer.seek(TopicPartition(message.topic(), message.partition(), message.offset()))

    def record_lag(self) -> None:
        """Store committed offset and high watermark per assigned partition (freshness)."""
        partitions = self.consumer.assignment()
        if not partitions:
            return
        committed = {
            (p.topic, p.partition): p.offset for p in self.consumer.committed(partitions, 5)
        }
        with self.session_factory() as session:
            for partition in partitions:
                low, high = self.consumer.get_watermark_offsets(partition, 5)
                position = committed.get((partition.topic, partition.partition), -1)
                if position is None or position < 0:  # nothing committed yet: from the start
                    position = low
                values = {
                    "committed_offset": position,
                    "high_watermark": high,
                    "last_event_at": self.last_event_at.get((partition.topic, partition.partition)),
                }
                statement = insert(ConsumerOffset).values(
                    topic=partition.topic, partition=partition.partition, **values
                )
                session.execute(
                    statement.on_conflict_do_update(
                        index_elements=["topic", "partition"],
                        set_={
                            "committed_offset": values["committed_offset"],
                            "high_watermark": values["high_watermark"],
                            "last_event_at": statement.excluded.last_event_at
                            if values["last_event_at"]
                            else ConsumerOffset.last_event_at,
                            "updated_at": datetime.now(UTC),
                        },
                    )
                )
            session.commit()
