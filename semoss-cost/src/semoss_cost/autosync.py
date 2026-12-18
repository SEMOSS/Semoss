"""Automatic catch-up planning for SEMOSS metadata collection.

SEMOSS already records per-message model usage and per-query metadata. This module
decides which *closed* days still need to be read, so an administrator's sign-in can
collect them without choosing windows by hand. It performs no IO and stores no
credentials: collection still runs with the signed-in administrator's own session.
"""

from collections.abc import Iterable
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from semoss_cost.semoss_usage import SyncWindow

MAX_LOOKBACK_DAYS = 90
MAX_WINDOW_DAYS = 31


def covered_days(syncs: Iterable[tuple[SyncWindow, datetime]], zone: ZoneInfo) -> set[date]:
    """Days a past sync read after the day had closed.

    A day read while still open is provisional, so it is not counted as covered.
    """
    covered: set[date] = set()
    for window, completed_at in syncs:
        finished = completed_at.astimezone(zone).date()
        day = window.start
        while day < window.end:
            if day < finished:
                covered.add(day)
            day += timedelta(days=1)
    return covered


def plan_catchup(
    covered: set[date], now: datetime, zone: ZoneInfo, lookback_days: int
) -> list[SyncWindow]:
    """Contiguous windows (<= 31 days) of closed, uncovered days, oldest first."""
    if not 1 <= lookback_days <= MAX_LOOKBACK_DAYS:
        raise ValueError(f"Lookback must be 1-{MAX_LOOKBACK_DAYS} days")
    today = now.astimezone(zone).date()
    missing = [
        day
        for day in (today - timedelta(days=offset) for offset in range(lookback_days, 0, -1))
        if day not in covered
    ]
    windows: list[SyncWindow] = []
    run_start: date | None = None
    previous: date | None = None
    for day in [*missing, None]:
        extends = (
            day is not None
            and previous is not None
            and day == previous + timedelta(days=1)
            and run_start is not None
            and (day - run_start).days < MAX_WINDOW_DAYS
        )
        if extends:
            previous = day
            continue
        if run_start is not None and previous is not None:
            windows.append(SyncWindow(start=run_start, end=previous + timedelta(days=1)))
        run_start = previous = day
    return windows
