import sys
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from test_platform_api import NOW, ORIGIN, FakeSemoss, login, synced_admin

from semoss_cost import malloc_tuning
from semoss_cost.malloc_tuning import (
    M_ARENA_MAX,
    FreedMemory,
    arenas_from_env,
    load_glibc,
    tune_malloc,
)
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings


class FakeLibc:
    def __init__(self, accepts: bool = True, trim_fails: bool = False) -> None:
        self.accepts = accepts
        self.trim_fails = trim_fails
        self.options: list[tuple[int, int]] = []
        self.trimmed = threading.Event()
        self.trims = 0

    def mallopt(self, option: int, value: int) -> int:
        self.options.append((option, value))
        return 1 if self.accepts else 0

    def malloc_trim(self, pad: int) -> int:
        self.trims += 1
        self.trimmed.set()
        if self.trim_fails:
            raise OSError("no")
        return 1


def test_the_arena_cap_is_applied_once_and_trimming_is_prepared() -> None:
    libc = FakeLibc()
    capped, trimmer = tune_malloc(2, libc, {})
    assert capped and trimmer is not None
    assert libc.options == [(M_ARENA_MAX, 2)]


def test_a_refused_cap_is_reported_but_trimming_still_works() -> None:
    capped, trimmer = tune_malloc(2, FakeLibc(accepts=False), {})
    assert not capped and trimmer is not None


def test_an_operators_own_arena_setting_is_respected() -> None:
    libc = FakeLibc()
    capped, trimmer = tune_malloc(2, libc, {"MALLOC_ARENA_MAX": "8"})
    assert not capped and libc.options == []  # left as the operator set it
    assert trimmer is not None


def test_zero_arenas_leaves_the_allocator_completely_alone() -> None:
    libc = FakeLibc()
    assert tune_malloc(0, libc, {}) == (False, None)
    assert libc.options == [] and libc.trims == 0


def test_a_libc_without_the_calls_is_not_an_error() -> None:
    class Bare:
        pass

    capped, trimmer = tune_malloc(2, Bare(), {})
    assert not capped and trimmer is not None
    trimmer._run()  # the missing malloc_trim is swallowed
    assert trimmer.trims == 0


def test_without_glibc_nothing_happens(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(malloc_tuning, "load_glibc", lambda: None)
    assert tune_malloc(2) == (False, None)


def test_glibc_is_only_loaded_on_linux_with_glibc(monkeypatch: pytest.MonkeyPatch) -> None:
    loaded: list[str] = []
    monkeypatch.setattr(malloc_tuning.ctypes, "CDLL", lambda name: loaded.append(name) or "libc")
    monkeypatch.setattr(sys, "platform", "darwin")
    assert load_glibc() is None and loaded == []
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(malloc_tuning.os, "confstr", lambda name: "glibc 2.36", raising=False)
    assert load_glibc() == "libc" and loaded == ["libc.so.6"]
    monkeypatch.setattr(malloc_tuning.os, "confstr", lambda name: "musl 1.2", raising=False)
    assert load_glibc() is None
    monkeypatch.setattr(malloc_tuning.os, "confstr", lambda name: None, raising=False)
    assert load_glibc() is None

    def unknown(name: str) -> str:
        raise ValueError(name)

    monkeypatch.setattr(malloc_tuning.os, "confstr", unknown, raising=False)
    assert load_glibc() is None
    monkeypatch.setattr(malloc_tuning.os, "confstr", lambda name: "glibc 2.36", raising=False)

    def missing(name: str) -> Any:
        raise OSError(name)

    monkeypatch.setattr(malloc_tuning.ctypes, "CDLL", missing)
    assert load_glibc() is None


def test_many_requests_cause_one_trim_and_a_later_one_another() -> None:
    libc = FakeLibc()
    trimmer = FreedMemory(libc, delay=0.1)
    for _ in range(20):
        trimmer.request()
    assert libc.trimmed.wait(5)
    time.sleep(0.3)
    assert libc.trims == 1
    libc.trimmed.clear()
    trimmer.request()
    assert libc.trimmed.wait(5)
    assert libc.trims == 2 == trimmer.trims


def test_a_failing_trim_is_harmless() -> None:
    libc = FakeLibc(trim_fails=True)
    trimmer = FreedMemory(libc, delay=0.01)
    trimmer.request()
    assert libc.trimmed.wait(5)
    time.sleep(0.1)
    libc.trimmed.clear()
    trimmer.request()  # the next request still works after a failure
    assert libc.trimmed.wait(5)
    assert libc.trims == 2 and trimmer.trims == 0  # only successful trims are counted


def test_the_setting_has_a_default_and_refuses_nonsense(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SEMOSS_COST_MALLOC_ARENAS", raising=False)
    assert arenas_from_env() == 2
    for raw, expected in (("0", 0), ("8", 8), (" 64 ", 64)):
        monkeypatch.setenv("SEMOSS_COST_MALLOC_ARENAS", raw)
        assert arenas_from_env() == expected
    for bad in ("65", "many", "-1", "1.5"):
        monkeypatch.setenv("SEMOSS_COST_MALLOC_ARENAS", bad)
        with pytest.raises(ValueError, match="SEMOSS_COST_MALLOC_ARENAS"):
            arenas_from_env()


def build(path: Path, libc: FakeLibc | None, arenas: int) -> Any:
    return create_platform_app(
        enabled=True,
        database_path=path,
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        malloc_arenas=arenas,
        malloc_libc=libc,
    )


def test_big_reads_trim_afterwards_but_streaming_reads_do_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(malloc_tuning, "TRIM_DELAY_SECONDS", 0.05)
    libc = FakeLibc()
    app = build(tmp_path / "ledger.db", libc, 2)
    with TestClient(app, base_url=ORIGIN) as client:
        auth, window = synced_admin(client)
        status = client.get("/platform/status").json()["memory"]
        assert status["malloc_arena_cap"] is True and status["malloc_trim"] is True
        assert status["read_pool_mb"] >= 32
        assert libc.options == [(M_ARENA_MAX, 2)]
        streamed = client.post(
            "/platform/usage?scope=shared", json={"window": window}, headers=auth
        )
        assert streamed.status_code == 200
        time.sleep(0.3)
        assert libc.trims == 0  # nothing large was built, nothing to give back
        assert (
            client.post("/platform/allocations?scope=shared", json=window, headers=auth).status_code
            == 200
        )
        assert libc.trimmed.wait(5)


def test_the_app_can_leave_the_allocator_alone_and_refuses_a_silly_cap(tmp_path: Path) -> None:
    libc = FakeLibc()
    with TestClient(build(tmp_path / "a.db", libc, 0), base_url=ORIGIN) as client:
        login(client, "alice")
        status = client.get("/platform/status").json()["memory"]
        assert status["malloc_arena_cap"] is False and status["malloc_trim"] is False
    assert libc.options == [] and libc.trims == 0
    with pytest.raises(ValueError, match="SEMOSS_COST_MALLOC_ARENAS"):
        build(tmp_path / "b.db", None, 65)
