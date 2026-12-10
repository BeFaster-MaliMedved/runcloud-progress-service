"""Progress Service operations (run inside the progress-service or progress-worker container;
documented in docs/development/analytics-rebuild.md). There is deliberately no HTTP endpoint for
these: only operators with container access can run them.

    python -m app.cli status                         freshness, lag, dead letters, last rebuilds
    python -m app.cli rebuild --user <user key>      rebuild one user from the source services
    python -m app.cli rebuild --all                  rebuild everyone (bounded batches)
    python -m app.cli rebuild --all --source kafka   replay retained Kafka history (stop the
                                                     worker first; refused if history is
                                                     incomplete unless --allow-partial)
    python -m app.cli verify --user <user key>       compare projection totals with the source
    python -m app.cli dead-letters [--limit N]       list dead-lettered events (no payloads)
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import UTC, datetime

import httpx
from sqlalchemy import func, select

from app.clients.activity_grpc import ActivityGrpcClient
from app.clients.training import TrainingClient
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.db.models import ConsumerOffset, DeadLetterEvent, RebuildRun, WorkerHeartbeat
from app.db.session import create_db_engine, create_session_factory
from app.services import rebuild


def _activity_client(settings: Settings) -> ActivityGrpcClient:
    if settings.grpc_service_token is None:
        raise SystemExit("GRPC_SERVICE_TOKEN is not set: cannot call the Activity Service.")
    return ActivityGrpcClient(
        settings.activity_grpc_target,
        service_name=settings.grpc_service_name,
        service_token=settings.grpc_service_token.get_secret_value(),
        deadline_seconds=settings.grpc_deadline_seconds,
        max_retries=settings.grpc_max_retries,
        page_size=settings.grpc_page_size,
    )


def _training_client(settings: Settings, http: httpx.Client) -> TrainingClient:
    if settings.internal_progress_token is None:
        raise SystemExit("INTERNAL_PROGRESS_TOKEN is not set: cannot call the Training Service.")
    return TrainingClient(
        settings.training_service_url, settings.internal_progress_token.get_secret_value(), http
    )


def replay_kafka(settings: Settings, session_factory, *, allow_partial: bool) -> dict:
    from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

    from app.messaging.consumer import ProgressConsumer, topics

    kafka = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": f"progress-replay-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        metadata = kafka.list_topics(timeout=10)
        partitions = [
            TopicPartition(topic, p)
            for topic in topics(settings)
            for p in sorted(metadata.topics[topic].partitions)
        ]
        marks = {(tp.topic, tp.partition): kafka.get_watermark_offsets(tp, 10) for tp in partitions}
        if not allow_partial:
            rebuild.check_complete_history({k: low for k, (low, _) in marks.items()})
        with session_factory() as session:
            rebuild.reset_projections(session)
        kafka.assign([TopicPartition(t, p, OFFSET_BEGINNING) for (t, p) in marks])
        remaining = {k: high for k, (low, high) in marks.items() if high > low}
        handler = ProgressConsumer(settings, session_factory, kafka)
        outcomes: dict[str, int] = {}
        while remaining:
            for message in kafka.consume(500, 2.0):
                if message.error():
                    continue
                key = (message.topic(), message.partition())
                outcome = handler.handle(message) or "not_recorded"
                outcomes[outcome] = outcomes.get(outcome, 0) + 1
                if key in remaining and message.offset() + 1 >= remaining[key]:
                    del remaining[key]
        return {"replayed": sum(outcomes.values()), "outcomes": outcomes}
    finally:
        kafka.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.cli", description=__doc__.split("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status")
    build = commands.add_parser("rebuild")
    target = build.add_mutually_exclusive_group(required=True)
    target.add_argument("--user", action="append", help="user key (repeatable)")
    target.add_argument("--all", action="store_true")
    build.add_argument("--source", choices=["services", "kafka"], default="services")
    build.add_argument("--allow-partial", action="store_true")
    check = commands.add_parser("verify")
    check.add_argument("--user", required=True)
    letters = commands.add_parser("dead-letters")
    letters.add_argument("--limit", type=int, default=20)
    args = parser.parse_args(argv)

    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_db_engine(settings)
    session_factory = create_session_factory(engine)
    try:
        if args.command == "status":
            with session_factory() as session:
                beat = session.get(WorkerHeartbeat, "progress-worker")
                offsets = list(session.scalars(select(ConsumerOffset)))
                runs = list(
                    session.scalars(
                        select(RebuildRun).order_by(RebuildRun.started_at.desc()).limit(5)
                    )
                )
                dead = session.scalar(select(func.count()).select_from(DeadLetterEvent))
            print(
                json.dumps(
                    {
                        "worker_last_seen_at": beat.beat_at.isoformat() if beat else None,
                        "lag": {
                            f"{o.topic}[{o.partition}]": o.high_watermark - o.committed_offset
                            for o in offsets
                        },
                        "dead_letters": dead,
                        "recent_rebuilds": [
                            {
                                "id": str(r.id),
                                "source": r.source,
                                "scope": r.scope,
                                "status": r.status,
                                "users": f"{r.users_done}/{r.users_total}",
                                "failed": r.users_failed,
                                "mismatches": r.mismatches,
                                "started_at": r.started_at.isoformat(),
                            }
                            for r in runs
                        ],
                    },
                    indent=2,
                )
            )
            return 0
        if args.command == "dead-letters":
            with session_factory() as session:
                rows = session.scalars(
                    select(DeadLetterEvent).order_by(DeadLetterEvent.id.desc()).limit(args.limit)
                )
                for row in rows:
                    print(
                        f"{row.created_at:%Y-%m-%d %H:%M} {row.topic}[{row.partition}]@{row.offset}"
                        f" {row.event_type} {row.reason}: {row.error[:150]}"
                    )
            return 0
        if args.command == "rebuild" and args.source == "kafka":
            if args.user:
                raise SystemExit("A Kafka replay always rebuilds all users (use --all).")
            try:
                result = replay_kafka(settings, session_factory, allow_partial=args.allow_partial)
            except rebuild.IncompleteHistory as exc:
                print(str(exc), file=sys.stderr)
                return 2
            print(json.dumps(result, indent=2))
            return 0
        with httpx.Client(timeout=settings.service_http_timeout_seconds) as http:
            activity_client = _activity_client(settings)
            training_client = _training_client(settings, http)
            if args.command == "verify":
                windows = rebuild._windows(datetime.now(UTC).date(), settings.rebuild_history_years)
                problems = rebuild.verify_user(session_factory, activity_client, args.user, windows)
                print(json.dumps({"user_key": args.user, "mismatches": problems}, indent=2))
                return 0 if not problems else 1
            run = rebuild.rebuild(
                session_factory,
                activity_client,
                training_client,
                users=None if args.all else args.user,
                history_years=settings.rebuild_history_years,
                batch_size=settings.rebuild_user_batch_size,
                on_progress=lambda r: print(
                    f"progress: {r.users_done}/{r.users_total} users", file=sys.stderr
                ),
            )
            activity_client.close()
            print(
                json.dumps(
                    {
                        "run_id": str(run.id),
                        "status": run.status,
                        "users": run.users_total,
                        "failed": run.users_failed,
                        "activities": run.activities,
                        "workouts": run.workouts,
                        "mismatches": run.mismatches,
                        "details": run.details,
                    },
                    indent=2,
                )
            )
            return 0 if run.status == "completed" else 1
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
