"""Admission control for large reads, by estimated memory instead of request count.

Several endpoints build their rows in memory before summarising them. How much that
costs depends on how many rows the window holds, not on how many people ask, so each such
request reserves its estimated size from one shared pool and waits (or is told to retry
later) when the pool is spoken for."""

import os
import threading
from pathlib import Path

# Measured peak growth per row on a synthetic ledger, rounded up for headroom.
# A list of priced events (usage detail, model comparison, allocation, forecast).
EVENT_LIST_BYTES = 5_500
# Priced events plus budget allocation (workspace budgets, budget evaluation).
BUDGET_EVENT_BYTES = 9_500
# One SEMOSS usage row (a model call is two: the input and the response).
NATIVE_ROW_BYTES = 3_500

MIN_POOL_MB = 32
MAX_POOL_MB = 65_536
FALLBACK_POOL_MB = 384
POOL_SHARE = 0.3  # of the container's memory limit, when one can be read
CGROUP_LIMIT_FILES = (
    Path("/sys/fs/cgroup/memory.max"),
    Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
)
MB = 1024 * 1024


class ReadBudgetBusy(Exception):
    """Raised when the pool stayed full for the whole wait."""


class ReadBudget:
    """A pool of bytes. A request larger than the pool is clipped to it, so it runs alone
    rather than never."""

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self.used = 0
        self._condition = threading.Condition()

    def acquire(self, cost: int, timeout: float) -> int:
        """Reserve `cost` bytes (at most the whole pool) and return what was reserved."""
        reserve = min(max(cost, 0), self.capacity)
        with self._condition:
            if not self._condition.wait_for(
                lambda: self.used + reserve <= self.capacity, timeout=timeout
            ):
                raise ReadBudgetBusy
            self.used += reserve
        return reserve

    def release(self, reserved: int) -> None:
        with self._condition:
            self.used -= reserved
            self._condition.notify_all()


def container_memory_limit(files: tuple[Path, ...] = CGROUP_LIMIT_FILES) -> int | None:
    """The container's memory limit in bytes, or None when there is no real limit."""
    for path in files:
        try:
            raw = path.read_text().strip()
        except OSError:
            continue
        # "max" means unlimited; a huge number is the same thing on the older layout.
        if raw.isdecimal() and 0 < int(raw) < 2**50:
            return int(raw)
    return None


def read_pool_bytes(
    configured: int | None = None, files: tuple[Path, ...] = CGROUP_LIMIT_FILES
) -> int:
    """Pool size: the explicit setting, else a share of the container limit, else a default.

    The setting is SEMOSS_COST_READ_MEMORY_MB, in megabytes."""
    if configured is None:
        raw = os.environ.get("SEMOSS_COST_READ_MEMORY_MB", "").strip()
        if raw:
            if not raw.isdecimal():
                raise ValueError(
                    f"SEMOSS_COST_READ_MEMORY_MB must be {MIN_POOL_MB}-{MAX_POOL_MB} megabytes"
                )
            configured = int(raw)
    if configured is not None:
        if not MIN_POOL_MB <= configured <= MAX_POOL_MB:
            raise ValueError(
                f"The read memory pool must be {MIN_POOL_MB}-{MAX_POOL_MB} megabytes "
                "(SEMOSS_COST_READ_MEMORY_MB)"
            )
        return configured * MB
    limit = container_memory_limit(files)
    if limit is None:
        return FALLBACK_POOL_MB * MB
    return max(MIN_POOL_MB * MB, min(int(limit * POOL_SHARE), MAX_POOL_MB * MB))
