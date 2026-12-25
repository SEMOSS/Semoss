from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from threading import Lock

from fastapi import HTTPException

from semoss_cost.platform_client import PlatformClient

PER_OWNER_LIMIT = 5
TOTAL_LIMIT = 256
SESSION_MINUTES = 15


@dataclass
class Session:
    """What the add-on holds for one SEMOSS login: a connection that acts as that user.

    The add-on has no sign-in of its own. A session is found by a digest of the SEMOSS session
    cookie the browser sent, so it exists only while that cookie does, and it is rechecked with
    SEMOSS on every request."""

    client: PlatformClient
    expires_at: datetime
    owner: str = ""
    lock: Lock = field(default_factory=Lock)
    digest: str = ""


class Sessions:
    def __init__(self, now: Callable[[], datetime]) -> None:
        self.now = now
        self._entries: dict[str, Session] = {}
        self._lock = Lock()

    def add(self, client: PlatformClient, owner: str, digest: str) -> Session:
        """Keep a session for this SEMOSS cookie. One user can hold PER_OWNER_LIMIT; one more
        replaces that user's own oldest, so nobody can crowd out other people."""
        with self._lock:
            now = self.now()
            expired = [key for key, entry in self._entries.items() if entry.expires_at <= now]
        for key in expired:
            self.remove(key)
        with self._lock:
            mine = [key for key, entry in self._entries.items() if entry.owner == owner]
        for key in mine[: max(0, len(mine) - PER_OWNER_LIMIT + 1)]:
            self.remove(key)
        with self._lock:
            if len(self._entries) >= TOTAL_LIMIT:
                raise HTTPException(status_code=429, detail="Local session capacity reached")
            entry = Session(
                client, self.now() + timedelta(minutes=SESSION_MINUTES), owner, digest=digest
            )
            self._entries[digest] = entry
            return entry

    @contextmanager
    def use(self, digest: str | None) -> Iterator[Session]:
        with self._lock:
            entry = self._entries.get(digest or "")
        if entry is None:
            raise HTTPException(status_code=401, detail="Sign in with SEMOSS")
        with entry.lock:
            with self._lock:
                present = self._entries.get(digest or "") is entry
            if not present or entry.expires_at <= self.now():
                self.forget(digest or "")
                entry.client.close()
                raise HTTPException(status_code=401, detail="Sign in with SEMOSS")
            yield entry

    def find(self, digest: str) -> str | None:
        """The key of the live session already held for this SEMOSS cookie, so parallel page
        loads share one connection instead of each asking SEMOSS again."""
        with self._lock:
            entry = self._entries.get(digest)
            if entry is not None and entry.expires_at > self.now():
                return digest
        return None

    def forget(self, digest: str) -> Session | None:
        with self._lock:
            return self._entries.pop(digest, None)

    def remove(self, digest: str) -> None:
        entry = self.forget(digest)
        if entry is not None:
            with entry.lock:
                entry.client.close()

    def close(self) -> None:
        with self._lock:
            keys = list(self._entries)
        for key in keys:
            self.remove(key)
