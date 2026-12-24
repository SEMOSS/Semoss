from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
import pytest
from fastapi.testclient import TestClient
from test_platform_api import NOW, ORIGIN, FakeSemoss, login

from semoss_cost.autosync import covered_days, plan_catchup
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.semoss_usage import SyncWindow

UTC_ZONE = ZoneInfo("UTC")
TODAY = datetime(2026, 12, 10, 8, tzinfo=UTC)


def window(start: str, end: str) -> SyncWindow:
    return SyncWindow(start=date.fromisoformat(start), end=date.fromisoformat(end))


def test_plan_covers_every_closed_day_but_never_today() -> None:
    plan = plan_catchup(set(), TODAY, UTC_ZONE, 3)
    assert plan == [window("2026-12-07", "2026-12-10")]


def test_plan_skips_covered_days_and_splits_gaps() -> None:
    covered = covered_days(
        [(window("2026-12-07", "2026-12-08"), datetime(2026, 12, 9, tzinfo=UTC))], UTC_ZONE
    )
    assert plan_catchup(covered, TODAY, UTC_ZONE, 4) == [
        window("2026-12-06", "2026-12-07"),
        window("2026-12-08", "2026-12-10"),
    ]


def test_provisional_open_day_reads_do_not_count_as_covered() -> None:
    same_day = [(window("2026-12-08", "2026-12-09"), datetime(2026, 12, 8, 23, tzinfo=UTC))]
    assert covered_days(same_day, UTC_ZONE) == set()


def test_long_gaps_are_split_into_31_day_windows() -> None:
    plan = plan_catchup(set(), datetime(2026, 12, 31, tzinfo=UTC), UTC_ZONE, 40)
    assert [(item.end - item.start).days for item in plan] == [31, 9]
    assert plan[0].start == date(2026, 11, 21)
    assert plan[1].end == date(2026, 12, 31)


def test_source_timezone_decides_which_day_is_closed() -> None:
    zone = ZoneInfo("America/New_York")
    assert plan_catchup(set(), datetime(2026, 12, 10, 3, tzinfo=UTC), zone, 1) == [
        window("2026-12-08", "2026-12-09")
    ]


@pytest.mark.parametrize("days", [0, 91])
def test_lookback_is_bounded(days: int) -> None:
    with pytest.raises(ValueError, match="Lookback"):
        plan_catchup(set(), TODAY, UTC_ZONE, days)


def autosync_app(
    path: Path,
    upstream: FakeSemoss,
    days: int,
    jobs: list,  # type: ignore[type-arg]
    clock: Callable[[], datetime] | None = None,
) -> TestClient:
    app = create_platform_app(
        enabled=True,
        database_path=path,
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(upstream),
        now=clock or (lambda: NOW),
        autosync_days=days,
        spawn=jobs.append,
    )
    return TestClient(app, base_url=ORIGIN)


def test_admin_login_collects_missing_days_once(tmp_path: Path) -> None:
    jobs: list = []  # type: ignore[type-arg]
    with autosync_app(tmp_path / "ledger.db", FakeSemoss(), 2, jobs) as client:
        auth = login(client, "alice")
        assert len(jobs) == 1
        assert client.get("/platform/status").json()["autosync"]["state"] == "idle"
        jobs.pop()()
        status = client.get("/platform/status", headers=auth).json()
        assert status["autosync"]["state"] == "idle"
        assert status["autosync"]["windows_synced"] == 2
        assert set(status["syncs"]) == {"model", "database"}
        # the same SEMOSS login is the same session, so it does not start a second catch-up
        login(client, "alice")
        assert jobs == []


def test_only_administrators_trigger_collection(tmp_path: Path) -> None:
    jobs: list = []  # type: ignore[type-arg]
    with autosync_app(tmp_path / "ledger.db", FakeSemoss(), 2, jobs) as client:
        login(client, "bob")
        assert jobs == []


def test_disabled_by_default(tmp_path: Path) -> None:
    jobs: list = []  # type: ignore[type-arg]
    with autosync_app(tmp_path / "ledger.db", FakeSemoss(), 0, jobs) as client:
        login(client, "alice")
        assert jobs == []
        assert client.get("/platform/status").json()["autosync"]["state"] == "disabled"


def test_session_ending_stops_catch_up_quietly(tmp_path: Path) -> None:
    jobs: list = []  # type: ignore[type-arg]
    moment = [NOW]
    with autosync_app(tmp_path / "ledger.db", FakeSemoss(), 2, jobs, lambda: moment[0]) as client:
        login(client, "alice")
        # a session is kept for 15 minutes; one that has ended stops the catch-up quietly
        moment[0] = NOW + timedelta(minutes=16)
        jobs.pop()()
        login(client, "alice")
        autosync = client.get("/platform/status").json()["autosync"]
        assert autosync["state"] == "stopped"
        assert autosync["error"] == "Administrator session ended"


def test_upstream_failure_is_reported_not_raised(tmp_path: Path) -> None:
    jobs: list = []  # type: ignore[type-arg]
    upstream = FakeSemoss()
    with autosync_app(tmp_path / "ledger.db", upstream, 2, jobs) as client:
        auth = login(client, "alice")
        upstream.model_rows = [{"BOGUS": 1}]
        jobs.pop()()
        autosync = client.get("/platform/status", headers=auth).json()["autosync"]
        assert autosync["state"] == "failed"
        assert "nothing imported" in autosync["error"]
