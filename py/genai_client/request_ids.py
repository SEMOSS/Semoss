"""The id a provider gives each call, kept so a call can be matched with the
provider's own log or invoice."""

from typing import Any, Optional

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
