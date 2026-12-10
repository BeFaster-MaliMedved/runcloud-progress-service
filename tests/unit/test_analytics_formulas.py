"""Pure analytics helpers and the worker healthcheck."""

from __future__ import annotations

import os
import time
from datetime import date

import pytest

from app.services import aggregates, analytics
from app.worker import heartbeat_is_fresh


def test_pace_is_null_without_distance_or_moving_time():
    assert analytics.pace(3000, 10_000) == 300.0
    assert analytics.pace(0, 10_000) is None
    assert analytics.pace(3000, 0) is None


def test_percentages_are_null_without_a_base():
    assert analytics.pct(2, 3) == 66.7
    assert analytics.pct(1, 0) is None


@pytest.mark.parametrize(
    ("day", "monday"),
    [
        (date(2026, 11, 2), date(2026, 11, 2)),
        (date(2026, 11, 8), date(2026, 11, 2)),  # Sunday belongs to the week before
        (date(2027, 1, 1), date(2026, 12, 28)),  # ISO week crossing the year
    ],
)
def test_iso_weeks_start_on_monday(day, monday):
    assert aggregates.week_start(day) == monday


def test_month_ranges_cross_years():
    assert analytics._months(date(2026, 11, 15), date(2027, 2, 1)) == [
        (2026, 11),
        (2026, 12),
        (2027, 1),
        (2027, 2),
    ]


def test_worker_heartbeat_file(tmp_path):
    beat = tmp_path / "beat"
    assert heartbeat_is_fresh(beat) is False
    beat.touch()
    assert heartbeat_is_fresh(beat) is True
    old = time.time() - 600
    os.utime(beat, (old, old))
    assert heartbeat_is_fresh(beat) is False
