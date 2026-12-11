"""Progress Service worker (same image as the API, separate container): consumes Kafka events
into the analytics projections.

    python -m app.worker                 run until SIGTERM/SIGINT
    python -m app.worker --healthcheck   exit 0 if the loop is alive (container healthcheck)

The worker is part of the Progress Service (same code, same database); it only reads Kafka and
writes progress_db. A restart resumes from the committed offsets: messages after the last
commit are delivered again and deduplicated by event id.
"""

from __future__ import annotations

import logging
import signal
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy.dialects.postgresql import insert

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.db.models import WorkerHeartbeat
from app.db.session import create_db_engine, create_session_factory
from app.messaging.consumer import KafkaConsumer, ProgressConsumer, create_kafka_consumer

logger = logging.getLogger("app.worker")
HEARTBEAT_FILE = Path("/tmp/progress-worker-heartbeat")
HEARTBEAT_MAX_AGE_SECONDS = 60
WORKER_NAME = "progress-worker"


def heartbeat_is_fresh(path: Path = HEARTBEAT_FILE) -> bool:
    try:
        return time.time() - path.stat().st_mtime < HEARTBEAT_MAX_AGE_SECONDS
    except OSError:
        return False


class Worker:
    def __init__(self, settings: Settings, *, consumer: KafkaConsumer | None = None) -> None:
        self.settings = settings
        self.engine = create_db_engine(settings)
        self.session_factory = create_session_factory(self.engine)
        self.stopping = threading.Event()
        self.consumer = ProgressConsumer(
            settings,
            self.session_factory,
            consumer or create_kafka_consumer(settings),
            sleep=self.stopping.wait,
        )
        # None = never: time.monotonic() starts near 0 at boot, so 0.0 would not be "long ago".
        self.lag_recorded_at: float | None = None
        self.pending_lag_refresh = False

    def tick(self) -> list[str]:
        outcomes = self.consumer.poll_once()
        now = time.monotonic()
        # Lag costs broker round trips: refresh it periodically, and once as soon as the
        # consumer is idle (caught up) so the freshness state turns "synchronized" promptly.
        due = (
            self.lag_recorded_at is None
            or now - self.lag_recorded_at >= self.settings.lag_refresh_seconds
        )
        caught_up = not outcomes and self.pending_lag_refresh
        self.pending_lag_refresh = bool(outcomes) or (self.pending_lag_refresh and not caught_up)
        if due or caught_up:
            try:
                self.consumer.record_lag()
                self.lag_recorded_at = now
            except Exception:
                logger.warning("Could not record consumer lag", exc_info=True)
        self._beat()
        return outcomes

    def _beat(self) -> None:
        with self.session_factory() as session:
            statement = insert(WorkerHeartbeat).values(name=WORKER_NAME, beat_at=datetime.now(UTC))
            session.execute(
                statement.on_conflict_do_update(
                    index_elements=["name"], set_={"beat_at": statement.excluded.beat_at}
                )
            )
            session.commit()
        HEARTBEAT_FILE.touch()

    def run_forever(self) -> None:
        logger.info("Progress worker started (group %s)", self.settings.kafka_consumer_group)
        while not self.stopping.is_set():
            try:
                outcomes = self.tick()
                if outcomes:
                    logger.info("Processed %d events: %s", len(outcomes), _summary(outcomes))
            except Exception:
                logger.exception("Worker iteration failed; retrying")
                self.stopping.wait(self.settings.worker_poll_seconds)
        self.close()

    def close(self) -> None:
        logger.info("Progress worker stopping")
        self.consumer.consumer.close()
        self.engine.dispose()


def _summary(outcomes: list[str]) -> str:
    counts: dict[str, int] = {}
    for outcome in outcomes:
        counts[outcome] = counts.get(outcome, 0) + 1
    return ", ".join(f"{k}={v}" for k, v in sorted(counts.items()))


def main() -> None:
    if sys.argv[1:] == ["--healthcheck"]:
        raise SystemExit(0 if heartbeat_is_fresh() else 1)
    settings = get_settings()
    configure_logging(settings.log_level)
    worker = Worker(settings)

    def stop(signum: int, _frame: object) -> None:
        logger.info("Received signal %d", signum)
        worker.stopping.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    worker.run_forever()


if __name__ == "__main__":
    main()
