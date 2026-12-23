"""The id a provider gives each call, kept so a call can be matched with the
provider's own log or invoice."""

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Iterator, Optional

# the width of the inference log column that stores it (PROVIDER_REQUEST_ID)
MAX_PROVIDER_REQUEST_ID_LENGTH = 255


def clean_request_id(value: Any) -> Optional[str]:
    """A request id as the log stores it, or None when there is none.

    Providers send ids as text. Anything else (a mock, a number, a missing
    header) and blank text give None rather than a made-up id, and an overlong
    id is cut to fit the log column rather than lost.
    """
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not value:
        return None
    return value[:MAX_PROVIDER_REQUEST_ID_LENGTH]


# A context variable rather than an argument, as the usage ceiling does it, so each
# client notes the id where it makes its provider call without the id passed through
# every method, and a call running on another thread never sees it. ``ask`` holds
# one scope for each call and puts what was noted on the response.
_CURRENT_CALL: ContextVar[Optional["_NotedRequestId"]] = ContextVar(
    "genai_client_provider_request_id", default=None
)


class _NotedRequestId:
    def __init__(self) -> None:
        self.value: Optional[str] = None


@contextmanager
def request_id_scope() -> Iterator[_NotedRequestId]:
    """Hold the request id of one call, for the length of the call."""
    noted = _NotedRequestId()
    token = _CURRENT_CALL.set(noted)
    try:
        yield noted
    finally:
        _CURRENT_CALL.reset(token)


def note_request_id(value: Any) -> None:
    """Record the id the provider gave the call in progress.

    A call that is retried notes an id for each attempt; the last one is the call
    that answered, so it is the one kept. A missing or blank id changes nothing.
    """
    noted = _CURRENT_CALL.get()
    cleaned = clean_request_id(value)
    if noted is not None and cleaned is not None:
        noted.value = cleaned


def note_provider_response(response: Any, *header_names: str) -> None:
    """Record the request id of an SDK response, from the SDK's own request id when it
    keeps one (the OpenAI and Anthropic SDKs set ``_request_id`` on what they
    return), and otherwise from the named headers of the underlying HTTP response,
    which is where a streamed response carries it."""
    own = getattr(response, "_request_id", None)
    if clean_request_id(own) is not None:
        note_request_id(own)
        return
    headers = getattr(getattr(response, "response", None), "headers", None)
    if not hasattr(headers, "get"):
        return
    for name in header_names:
        value = headers.get(name)
        if clean_request_id(value) is not None:
            note_request_id(value)
            return
