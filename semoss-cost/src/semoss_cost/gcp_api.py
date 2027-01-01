"""Read-only access to Google Cloud REST APIs with the process's own Google identity.

One small client is shared by the price catalog and the usage reader. It only does GET, only
talks to the four Google API hosts this add-on needs, never follows a redirect, and reports a
failure as Google's own status word (for example ``PERMISSION_DENIED``), never the response
text, which can name projects and accounts. The access token comes from Application Default
Credentials through ``google-auth`` (the ``gcp`` extra); no key is accepted or stored.
"""

import re
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any, Protocol
from urllib.parse import urlsplit

import httpx

COMPUTE_HOST = "https://compute.googleapis.com"
MONITORING_HOST = "https://monitoring.googleapis.com"
STORAGE_HOST = "https://storage.googleapis.com"
BILLING_HOST = "https://cloudbilling.googleapis.com"
HOSTS = frozenset({COMPUTE_HOST, MONITORING_HOST, STORAGE_HOST, BILLING_HOST})
# Read-only scopes, one per API this add-on reads, so the token can do nothing else.
SCOPES = (
    "https://www.googleapis.com/auth/compute.readonly",
    "https://www.googleapis.com/auth/monitoring.read",
    "https://www.googleapis.com/auth/devstorage.read_only",
    "https://www.googleapis.com/auth/cloud-billing.readonly",
)
MAX_PAGES = 1000


class GcpApiError(Exception):
    """A failed Google call. Only the status and Google's status word are kept."""

    def __init__(self, status: int, code: str) -> None:
        super().__init__(f"{status} {code}")
        self.status = status
        self.code = code


class ApiClient(Protocol):
    def get(self, url: str, params: Mapping[str, str] | None = None) -> Mapping[str, Any]: ...


class HttpApiClient:
    def __init__(
        self,
        token: Callable[[], str],
        *,
        client: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.token = token
        self.client = client or httpx.Client(follow_redirects=False, timeout=60)
        self.sleep = sleep

    @staticmethod
    def _checked(url: str) -> str:
        parts = urlsplit(url)
        if f"{parts.scheme}://{parts.netloc}" not in HOSTS:
            raise GcpApiError(0, "UnexpectedHost")
        return url

    def get(self, url: str, params: Mapping[str, str] | None = None) -> Mapping[str, Any]:
        target = self._checked(url)
        for attempt in range(4):
            response = self.client.get(
                target,
                params=dict(params) if params else None,
                headers={"Authorization": f"Bearer {self.token()}"},
            )
            if response.status_code in (429, 500, 502, 503, 504) and attempt < 3:
                try:
                    wait = float(response.headers.get("Retry-After", "2"))
                except ValueError:
                    wait = 2.0
                self.sleep(min(max(wait, 0.0), 10.0))
                continue
            break
        if response.status_code >= 400:
            code = "ERROR"
            try:
                body = response.json()
                found = body.get("error", {}).get("status") if isinstance(body, dict) else None
                if isinstance(found, str) and re.fullmatch(r"[A-Z_]{3,40}", found):
                    code = found
            except ValueError:
                pass
            raise GcpApiError(response.status_code, code)
        body = response.json()
        return body if isinstance(body, dict) else {}


def default_token_provider(scopes: Sequence[str] = SCOPES) -> Callable[[], str]:
    """A token source from Application Default Credentials (the ``gcp`` extra)."""
    try:
        import google.auth
        from google.auth.transport.requests import Request
    except ImportError as exc:
        raise RuntimeError("GCP estimates need the gcp extra: uv sync --extra gcp") from exc
    credentials: Any  # google-auth's Credentials.refresh is untyped
    try:
        credentials, _ = google.auth.default(scopes=list(scopes))
    except Exception as exc:  # google-auth raises many types; none is safe to repeat in full
        raise RuntimeError(
            f"Google could not find credentials for this add-on ({type(exc).__name__})."
        ) from exc
    request = Request()

    def token() -> str:
        if not credentials.valid:
            try:
                credentials.refresh(request)
            except Exception as exc:
                raise GcpApiError(0, "TOKEN_REFRESH_FAILED") from exc
        found = getattr(credentials, "token", None)
        if not isinstance(found, str) or not found:
            raise GcpApiError(0, "NO_TOKEN")
        return found

    return token


def default_client() -> ApiClient:
    return HttpApiClient(default_token_provider())


def pages(
    client: ApiClient, url: str, params: Mapping[str, str], items: str
) -> Iterator[Mapping[str, Any]]:
    """Every item of a list call, following ``nextPageToken``."""
    query = dict(params)
    for _ in range(MAX_PAGES):
        page = client.get(url, query)
        for item in page.get(items, []) or []:
            if isinstance(item, Mapping):
                yield item
        token = page.get("nextPageToken")
        if not isinstance(token, str) or not token:
            return
        query["pageToken"] = token
