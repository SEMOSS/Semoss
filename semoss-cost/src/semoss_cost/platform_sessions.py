import secrets
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from threading import Lock

from fastapi import HTTPException

from semoss_cost.platform_client import PlatformClient

PER_OWNER_LIMIT = 5
TOTAL_LIMIT = 256


@dataclass
class Session:
    client: PlatformClient
    csrf: str
    expires_at: datetime
    owner: str = ""
    lock: Lock = field(default_factory=Lock)
    # Digest of the SEMOSS cookie this session was adopted from; empty for a password sign-in.
    adopted_digest: str = ""


class Sessions:
    def __init__(self, now: Callable[[], datetime]) -> None:
        self.now = now
        self._entries: dict[str, Session] = {}
        self._lock = Lock()

    def add(
        self, client: PlatformClient, owner: str = "", adopted_digest: str = ""
    ) -> tuple[str, Session]:
        """Store a session. One user can hold PER_OWNER_LIMIT; a new sign-in beyond that
        replaces that user's own oldest session, so nobody can crowd out other people."""
        with self._lock:
            expired = [
                token for token, entry in self._entries.items() if entry.expires_at <= self.now()
            ]
        for token in expired:
            self.remove(token)
        with self._lock:
            mine = [token for token, entry in self._entries.items() if entry.owner == owner]
        for token in mine[: max(0, len(mine) - PER_OWNER_LIMIT + 1)]:
            self.remove(token)
        with self._lock:
            if len(self._entries) >= TOTAL_LIMIT:
                raise HTTPException(status_code=429, detail="Local session capacity reached")
            token = secrets.token_urlsafe(32)
            entry = Session(
                client,
                secrets.token_urlsafe(32),
                self.now() + timedelta(minutes=15),
                owner,
                adopted_digest=adopted_digest,
            )
            self._entries[token] = entry
            return token, entry

    @contextmanager
    def use(self, token: str | None) -> Iterator[Session]:
        with self._lock:
            entry = self._entries.get(token or "")
        if entry is None:
            raise HTTPException(status_code=401, detail="Sign in with SEMOSS")
        with entry.lock:
            with self._lock:
                present = self._entries.get(token or "") is entry
            if not present or entry.expires_at <= self.now():
                self.forget(token or "")
                entry.client.close()
                raise HTTPException(
                    status_code=401, detail="SEMOSS Cost session expired; sign in again"
                )
            yield entry

    def adopted_digest(self, token: str | None) -> str | None:
        """The SEMOSS-cookie digest of a live session, or None when there is no such session."""
        with self._lock:
            entry = self._entries.get(token or "")
        return None if entry is None else entry.adopted_digest

    def find_adopted(self, digest: str) -> str | None:
        """The live session already adopted from this SEMOSS cookie, so parallel page loads
        share one session instead of each signing in to SEMOSS again."""
        with self._lock:
            for token, entry in self._entries.items():
                if entry.adopted_digest == digest and entry.expires_at > self.now():
                    return token
        return None

    def forget(self, token: str) -> Session | None:
        with self._lock:
            return self._entries.pop(token, None)

    def remove(self, token: str) -> None:
        entry = self.forget(token)
        if entry is not None:
            with entry.lock:
                entry.client.close()

    def close(self) -> None:
        with self._lock:
            tokens = list(self._entries)
        for token in tokens:
            self.remove(token)
