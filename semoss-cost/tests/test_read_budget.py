import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from test_budget_alerts import HOOK, Slow, sync_all, two_budgets
from test_platform_api import (
    NOW,
    ORIGIN,
    FakeSemoss,
    app_at,
    login,
    named_usage_upstream,
    synced_admin,
)

from semoss_cost import platform as platform_module
from semoss_cost import read_budget
from semoss_cost.alert_delivery import AlertSettings
from semoss_cost.costing import Scope
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.read_budget import MB, ReadBudget, ReadBudgetBusy, read_pool_bytes
from semoss_cost.semoss_usage import SemossIdentity, SyncWindow

MEGABYTE = 1024 * 1024


def test_reservations_add_up_and_are_given_back() -> None:
    pool = ReadBudget(100)
    first = pool.acquire(60, 0)
    second = pool.acquire(40, 0)
    assert pool.used == 100
    with pytest.raises(ReadBudgetBusy):
        pool.acquire(1, 0.05)
    pool.release(first)
    assert pool.acquire(60, 0) == 60
    pool.release(second)
    assert pool.used == 60


def test_a_request_bigger_than_the_pool_runs_alone_instead_of_never() -> None:
    pool = ReadBudget(100)
    reserved = pool.acquire(10_000, 0)
    assert reserved == 100 and pool.used == 100
    with pytest.raises(ReadBudgetBusy):
        pool.acquire(1, 0.05)  # nothing else fits beside it
    pool.release(reserved)
    # and it cannot start while anything else holds memory
    small = pool.acquire(1, 0)
    with pytest.raises(ReadBudgetBusy):
        pool.acquire(10_000, 0.05)
    pool.release(small)
    assert pool.acquire(10_000, 0) == 100


def test_a_waiter_is_woken_when_memory_comes_back() -> None:
    pool = ReadBudget(100)
    held = pool.acquire(100, 0)
    got: list[int] = []
    worker = threading.Thread(target=lambda: got.append(pool.acquire(50, 5)))
    worker.start()
    time.sleep(0.1)
    assert got == []
    pool.release(held)
    worker.join(5)
    assert got == [50]


def test_a_negative_cost_reserves_nothing_and_the_pool_must_be_positive() -> None:
    pool = ReadBudget(10)
    assert pool.acquire(-5, 0) == 0
    with pytest.raises(ValueError, match="positive"):
        ReadBudget(0)


def test_the_pool_size_comes_from_the_setting_then_the_container_then_a_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SEMOSS_COST_READ_MEMORY_MB", raising=False)
    nothing = (tmp_path / "missing",)
    assert read_pool_bytes(None, nothing) == read_budget.FALLBACK_POOL_MB * MB
    # A real container limit: 30% of it.
    limited = tmp_path / "memory.max"
    limited.write_text(f"{1024 * MB}\n")
    assert read_pool_bytes(None, (limited,)) == int(1024 * MB * read_budget.POOL_SHARE)
    # "max" and absurd numbers both mean no limit; the next file is tried.
    limited.write_text("max\n")
    older = tmp_path / "limit_in_bytes"
    older.write_text(str(2**63))
    assert read_pool_bytes(None, (limited, older)) == read_budget.FALLBACK_POOL_MB * MB
    # A tiny container still gets a usable pool.
    limited.write_text(str(40 * MB))
    assert read_pool_bytes(None, (limited,)) == read_budget.MIN_POOL_MB * MB
    # The setting wins over what the container says.
    monkeypatch.setenv("SEMOSS_COST_READ_MEMORY_MB", "200")
    assert read_pool_bytes(None, (limited,)) == 200 * MB
    assert read_pool_bytes(64, (limited,)) == 64 * MB  # the argument wins over the variable


@pytest.mark.parametrize("bad", ["31", "65537", "lots", "-4", "1.5"])
def test_a_silly_pool_size_is_refused(bad: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEMOSS_COST_READ_MEMORY_MB", bad)
    with pytest.raises(ValueError, match="SEMOSS_COST_READ_MEMORY_MB"):
        read_pool_bytes()


def test_the_app_refuses_a_silly_pool_size(tmp_path: Path) -> None:
    for bad in (0, 31, 70_000):
        with pytest.raises(ValueError, match="read memory pool"):
            create_platform_app(
                enabled=True,
                database_path=tmp_path / "x.db",
                settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
                read_memory_mb=bad,
            )


def small_pool_app(path: Path, monkeypatch: pytest.MonkeyPatch, **more: Any) -> Any:
    """An app whose pool is 32 MB while every row is priced as 64 MB, so any read of
    stored events is 'larger than the pool' and runs alone."""
    monkeypatch.setattr(platform_module, "EVENT_LIST_BYTES", 64 * MEGABYTE)
    monkeypatch.setattr(platform_module, "BUDGET_EVENT_BYTES", 64 * MEGABYTE)
    monkeypatch.setattr(platform_module, "HEAVY_READ_WAIT_SECONDS", 0.3)
    return create_platform_app(
        enabled=True,
        database_path=path,
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(more.pop("upstream", None) or FakeSemoss()),
        now=lambda: NOW,
        read_memory_mb=32,
        **more,
    )


def hold_first_read(monkeypatch: pytest.MonkeyPatch) -> tuple[threading.Event, threading.Event]:
    """Make the first stored-event read stop until released; later reads go straight on."""
    entered, release = threading.Event(), threading.Event()
    real = OperationsLedger.cost_events

    def slow(self: OperationsLedger, *args: Any, **kwargs: Any) -> Any:
        if not entered.is_set():
            entered.set()
            assert release.wait(10)
        return real(self, *args, **kwargs)

    monkeypatch.setattr(OperationsLedger, "cost_events", slow)
    return entered, release


def test_two_big_reports_take_turns_instead_of_sharing_the_memory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = small_pool_app(tmp_path / "ledger.db", monkeypatch)
    with TestClient(app, base_url=ORIGIN) as first, TestClient(app, base_url=ORIGIN) as second:
        auth, window = synced_admin(first)
        other = login(second, "alice-two")
        entered, release = hold_first_read(monkeypatch)
        results: list[int] = []
        worker = threading.Thread(
            target=lambda: results.append(
                first.post(
                    "/platform/allocations?scope=shared", json=window, headers=auth
                ).status_code
            )
        )
        worker.start()
        assert entered.wait(10)
        # The pool is spoken for, so the second big read is told to come back.
        busy = second.post("/platform/allocations?scope=shared", json=window, headers=other)
        assert busy.status_code == 503 and busy.headers["retry-after"] == "5"
        # The same goes for the other in-memory reads...
        for path, body in (
            ("/platform/workspace?scope=shared", {"window": window}),
            ("/platform/model-comparison?scope=shared", {"window": window}),
            ("/platform/forecast", {"scenarios": []}),
        ):
            assert second.post(path, json=body, headers=other).status_code in (503, 422), path
        # ...but a streaming read and cheap pages are not held up by it.
        streamed = second.post(
            "/platform/usage?scope=shared", json={"window": window}, headers=other
        )
        assert streamed.status_code == 200
        assert second.get("/platform/session").status_code == 200
        release.set()
        worker.join(10)
        assert results == [200]
        again = second.post("/platform/allocations?scope=shared", json=window, headers=other)
        assert again.status_code == 200


def test_a_failed_read_gives_its_memory_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = small_pool_app(tmp_path / "ledger.db", monkeypatch)
    with TestClient(app, base_url=ORIGIN, raise_server_exceptions=False) as client:
        auth, window = synced_admin(client)
        real = OperationsLedger.cost_events

        def broken(self: OperationsLedger, *args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("disk trouble")

        monkeypatch.setattr(OperationsLedger, "cost_events", broken)
        failed = client.post("/platform/allocations?scope=shared", json=window, headers=auth)
        assert failed.status_code == 500
        monkeypatch.setattr(OperationsLedger, "cost_events", real)
        # If the failure had kept its reservation this would be turned away.
        ok = client.post("/platform/allocations?scope=shared", json=window, headers=auth)
        assert ok.status_code == 200


def test_the_check_after_a_sync_waits_its_turn_instead_of_giving_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hook = Slow(0)
    jobs: list[Any] = []
    app = small_pool_app(
        tmp_path / "ledger.db",
        monkeypatch,
        upstream=named_usage_upstream(),
        spawn=jobs.append,
        alert_settings=AlertSettings(webhook_url=HOOK, include_users=False),
        alert_transport=httpx.MockTransport(hook),
    )
    monkeypatch.setattr(platform_module, "BACKGROUND_WAIT_SECONDS", 5.0)
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        assert client.put("/platform/controls", json=two_budgets(), headers=auth).status_code == 200
        sync_all(client, auth)
        assert jobs
        queued = jobs.pop()
        entered, release = hold_first_read(monkeypatch)
        window = {"start": "2026-12-01", "end": "2026-12-02"}
        holder = threading.Thread(
            target=lambda: client.post(
                "/platform/allocations?scope=shared", json=window, headers=auth
            )
        )
        holder.start()
        assert entered.wait(10)
        finished = threading.Event()

        def run_queued() -> None:
            queued()
            finished.set()

        waiting = threading.Thread(target=run_queued)
        waiting.start()
        # Longer than an interactive request would wait before being turned away (0.3 s).
        assert not finished.wait(0.8)
        assert hook.calls == 0
        release.set()
        holder.join(10)
        assert finished.wait(10)
        waiting.join(10)
        assert hook.calls == 1  # it ran, and announced the alert


def test_row_counts_match_what_a_read_loads(tmp_path: Path) -> None:
    app = app_at(tmp_path / "ledger.db", named_usage_upstream())
    with TestClient(app, base_url=ORIGIN) as client:
        _, window = synced_admin(client)
    ledger = OperationsLedger(tmp_path / "ledger.db")
    span = SyncWindow.model_validate(window)
    everything = ledger.cost_events("local", span)
    assert ledger.count_cost_events("local", span) == len(everything) > 1
    alice = Scope(kind="user", id="alice", login_type="NATIVE")
    mine = ledger.cost_events("local", span, alice)
    assert ledger.count_cost_events("local", span, alice) == len(mine)
    assert 0 < len(mine) < len(everything)
    assert ledger.count_cost_events("local", SyncWindow(start="2027-01-01", end="2027-01-02")) == 0
    rows, _ = ledger.read_semoss_usage("local", span)
    assert rows and ledger.count_semoss_usage("local", span) == len(rows)
    bob = SemossIdentity(user_id="bob", login_type="NATIVE")
    assert ledger.count_semoss_usage("local", span, bob) == len(
        ledger.read_semoss_usage("local", span, bob)[0]
    )
    # Nothing synced for another source counts as zero rather than an error.
    assert ledger.count_semoss_usage("other", span) == 0
