"""Keep the glibc allocator from holding on to memory the service has already freed.

On Linux with glibc, every worker thread gets its own malloc arena and freed memory is not
handed back to the operating system. A service that builds large lists in many threads
therefore keeps growing even though only a few requests are running at once; measured in a
1 GiB container, eight parallel reports reached 839 MB with the default and 316 MB with two
arenas. Two things are done here:

* the number of arenas is capped once at startup (the same as setting MALLOC_ARENA_MAX), and
* after reads that build large lists, freed memory is returned with malloc_trim, a moment
  later so the request has finished with its rows.

Both quietly do nothing on systems without glibc (macOS, Windows, musl/Alpine)."""

import contextlib
import ctypes
import os
import sys
import threading
from collections.abc import Mapping
from typing import Any

M_ARENA_MAX = -8  # the mallopt parameter number in glibc's malloc.h
DEFAULT_ARENAS = 2
MAX_ARENAS = 64
TRIM_DELAY_SECONDS = 1.0


def arenas_from_env() -> int:
    """SEMOSS_COST_MALLOC_ARENAS: how many malloc arenas to allow; 0 leaves the allocator alone."""
    raw = os.environ.get("SEMOSS_COST_MALLOC_ARENAS", "").strip()
    if not raw:
        return DEFAULT_ARENAS
    return checked_arenas(int(raw) if raw.isdecimal() else -1)


def checked_arenas(count: int) -> int:
    if not 0 <= count <= MAX_ARENAS:
        raise ValueError(f"SEMOSS_COST_MALLOC_ARENAS must be 0-{MAX_ARENAS} (0 turns it off)")
    return count


def load_glibc() -> Any | None:
    """The C library when it is glibc on Linux, otherwise None."""
    if not sys.platform.startswith("linux"):
        return None
    try:
        version = os.confstr("CS_GNU_LIBC_VERSION") or ""
        return ctypes.CDLL("libc.so.6") if version.startswith("glibc") else None
    except (OSError, ValueError, AttributeError):
        return None


class FreedMemory:
    """Return freed heap memory to the OS, at most once per delay however often asked."""

    def __init__(self, libc: Any, delay: float | None = None) -> None:
        self._libc = libc
        self._delay = TRIM_DELAY_SECONDS if delay is None else delay
        self._lock = threading.Lock()
        self._pending = False
        self.trims = 0

    def request(self) -> None:
        with self._lock:
            if self._pending:
                return
            self._pending = True
        timer = threading.Timer(self._delay, self._run)
        timer.daemon = True
        timer.start()

    def _run(self) -> None:
        with self._lock:
            self._pending = False
        with contextlib.suppress(Exception):  # a failed trim only means memory stays held
            self._libc.malloc_trim(0)
            self.trims += 1


def tune_malloc(
    arenas: int,
    libc: Any | None = None,
    environ: Mapping[str, str] | None = None,
) -> tuple[bool, FreedMemory | None]:
    """Apply the arena cap and prepare trimming.

    Returns (whether the cap was applied, the trimmer or None). With 0 arenas nothing is
    touched. An explicit MALLOC_ARENA_MAX from the operator is respected, not overridden."""
    if arenas == 0:
        return False, None
    lib = load_glibc() if libc is None else libc
    if lib is None:
        return False, None
    env = os.environ if environ is None else environ
    capped = False
    if "MALLOC_ARENA_MAX" not in env:
        try:
            capped = bool(lib.mallopt(M_ARENA_MAX, arenas))
        except (OSError, AttributeError):
            capped = False
    return capped, FreedMemory(lib)
