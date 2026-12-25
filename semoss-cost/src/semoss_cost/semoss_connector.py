import json
import os
import re
import ssl
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Self
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx
from pydantic import ConfigDict, Field, SecretStr, ValidationError, model_validator

from semoss_cost.models import Model, Text
from semoss_cost.semoss_usage import UNKNOWN_MODEL, FetchedUsage, NativeUsageRow, SyncWindow

MAX_RESPONSE_BYTES = 2_000_000
FIELDS = {
    "MESSAGE_ID": "message_id",
    "TRANSACTION_ID": "transaction_id",
    "MESSAGE_TYPE": "message_type",
    "MODEL_ID": "model_id",
    "APP_ID": "application_id",
    "USER_ID": "user_id",
    "USER_TYPE": "user_type",
    "ROOM_ID": "room_id",
    "METHOD": "method",
    "TOKENS": "tokens",
    "CACHE_READ_TOKENS": "cache_read_tokens",
    "CACHE_CREATION_TOKENS": "cache_creation_tokens",
    "THINKING_TOKENS": "thinking_tokens",
    "LATENCY_MS": "latency_ms",
    "COST_MICROS": "cost_micros",
    "BILLED_SOURCE_TYPE": "billed_source_type",
    "BILLED_SUBJECT_ID": "billed_subject_id",
    "BILLED_SUBJECT_TYPE": "billed_subject_type",
}


class ConnectorError(Exception):
    def __init__(self, code: str, message: str, status_code: int = 502) -> None:
        super().__init__(message)
        self.code = code
        self.status_code = status_code
        # which read failed ("model", "database"), set by the sync that caught it, so the cure
        # named in the answer is the one for that read
        self.kind: str | None = None


class SemossSource(Model):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    name: Text
    pixel_url: str = Field(max_length=2048)
    session_cookie: SecretStr = Field(exclude=True, repr=False)
    session_cookie_name: str = Field(default="JSESSIONID", pattern=r"^[A-Za-z0-9_-]{1,100}$")
    csrf_token: SecretStr | None = Field(default=None, exclude=True, repr=False)
    ca_file: Path | None = Field(default=None, exclude=True)
    timezone: str
    page_size: Annotated[int, Field(ge=1, le=500, strict=True)] = 250
    max_pages: Annotated[int, Field(ge=1, le=100, strict=True)] = 20

    @model_validator(mode="after")
    def safe_settings(self) -> Self:
        url = urlsplit(self.pixel_url)
        if (
            url.scheme not in ("http", "https")
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.query
            or url.fragment
            or not url.path.endswith("/engine/runPixel")
            or any(ord(character) <= 32 for character in self.pixel_url)
            or (url.scheme == "http" and url.hostname not in ("127.0.0.1", "::1"))
        ):
            raise ValueError(
                "Use a credential-free HTTPS runPixel URL (HTTP only on literal loopback)"
            )
        if url.port is not None and not 1 <= url.port <= 65535:
            raise ValueError("Invalid source port")
        cookie = self.session_cookie.get_secret_value()
        if (
            not re.search(r"(?:^|;\s*)" + re.escape(self.session_cookie_name) + r"=[^;\s]+", cookie)
            or len(cookie) > 8192
            or any(ord(character) < 32 or ord(character) > 126 for character in cookie)
        ):
            raise ValueError(
                "A single-line session cookie containing the configured cookie name is required"
            )
        if self.csrf_token is not None:
            csrf = self.csrf_token.get_secret_value()
            if not csrf or len(csrf) > 8192 or any(ord(c) < 33 or ord(c) > 126 for c in csrf):
                raise ValueError("A single-line CSRF token is required")
        try:
            ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError("A valid IANA source timezone is required") from exc
        if self.page_size * self.max_pages > 10_000:
            raise ValueError("A sync must be bounded to at most 10000 rows")
        return self

    def public_config(self) -> dict[str, object]:
        return self.model_dump(mode="json")


def load_semoss_sources() -> dict[str, SemossSource]:
    url = os.environ.get("SEMOSS_COST_SEMOSS_URL")
    cookie = os.environ.get("SEMOSS_COST_SEMOSS_COOKIE")
    timezone = os.environ.get("SEMOSS_COST_SEMOSS_TIMEZONE")
    if url is None and cookie is None and timezone is None:
        return {}
    if not url or not cookie or not timezone:
        raise ValueError("SEMOSS_COST_SEMOSS_URL, COOKIE and TIMEZONE must be configured together")
    return {
        "local": SemossSource(
            name="Local SEMOSS",
            pixel_url=url,
            session_cookie=SecretStr(cookie),
            timezone=timezone,
            session_cookie_name=os.environ.get("SEMOSS_COST_SEMOSS_COOKIE_NAME", "JSESSIONID"),
            csrf_token=(
                SecretStr(os.environ["SEMOSS_COST_SEMOSS_CSRF"])
                if os.environ.get("SEMOSS_COST_SEMOSS_CSRF")
                else None
            ),
            ca_file=(
                Path(os.environ["SEMOSS_COST_SEMOSS_CA_FILE"])
                if os.environ.get("SEMOSS_COST_SEMOSS_CA_FILE")
                else None
            ),
        )
    }


def source_timestamp(raw: object, zone: ZoneInfo) -> datetime:
    """Read a source time in the platform zone.

    A clock time that does not exist (spring forward) or happens twice (fall back) has no
    single correct reading. It is read at the earlier of the two offsets, so the same
    input always gives the same instant and the row is kept rather than failing the sync.
    """
    if not isinstance(raw, str):
        raise ValueError("Missing source timestamp")
    occurred = datetime.fromisoformat(raw)
    if occurred.tzinfo is None:
        occurred = occurred.replace(tzinfo=zone, fold=0)
    return occurred.astimezone(UTC)


def is_dst_edge(raw: object, zone: ZoneInfo) -> bool:
    """True when a naive source time falls in a daylight-saving gap or repeat."""
    if not isinstance(raw, str):
        return False
    occurred = datetime.fromisoformat(raw)
    if occurred.tzinfo is not None:
        return False
    return (
        occurred.replace(tzinfo=zone, fold=0).utcoffset()
        != occurred.replace(tzinfo=zone, fold=1).utcoffset()
    )


def problem(exc: ValueError | ValidationError) -> str:
    """Names what was wrong without echoing any value from SEMOSS."""
    if isinstance(exc, ValidationError):
        names = {".".join(str(part) for part in error["loc"]) or "row" for error in exc.errors()}
        return "invalid or missing " + ", ".join(sorted(names)) + " (check the SEMOSS version)"
    return str(exc)


def _normalize(raw: object, zone: ZoneInfo, window: SyncWindow) -> NativeUsageRow:
    if not isinstance(raw, dict):
        raise ValueError("Invalid source row")
    occurred = source_timestamp(raw.get("TIME"), zone)
    if not window.start <= occurred.astimezone(zone).date() < window.end:
        raise ValueError("Source row is outside the requested window")
    fields = {field: raw[column] for column, field in FIELDS.items() if column in raw}
    # A SEMOSS build can leave a null column out of a row, and a call logged without an
    # engine has no MODEL_ID. Keep the row (its recorded cost and tokens still count)
    # under an explicit unknown model, which has no rate, rather than rejecting the page.
    if fields.get("model_id") is None:
        fields["model_id"] = UNKNOWN_MODEL
    return NativeUsageRow.model_validate({**fields, "occurred_at": occurred.astimezone(UTC)})


def pixel_output(payload: object) -> object:
    if not isinstance(payload, dict) or not isinstance(payload.get("pixelReturn"), list):
        raise ValueError("Missing Pixel envelope")
    outputs: list[object] = []
    for item in payload["pixelReturn"]:
        if not isinstance(item, dict) or not isinstance(item.get("operationType"), list):
            raise ValueError("Invalid Pixel result")
        if "ERROR" in item["operationType"]:
            raise ConnectorError(
                "pixel_rejected",
                "SEMOSS rejected the usage read; verify admin permission, version and logging.",
            )
        if item.get("isMeta", False) is not True:
            outputs.append(item.get("output"))
    if len(outputs) != 1:
        raise ValueError("Expected one usage result")
    return outputs[0]


def _page_rows(payload: object, page_size: int) -> list[object]:
    output = pixel_output(payload)
    if not isinstance(output, dict):
        raise ValueError("Expected usage metadata")
    rows = output.get("rows")
    if (
        output.get("source") != "model"
        or output.get("limit") != page_size
        or not isinstance(rows, list)
        or len(rows) > page_size
    ):
        raise ValueError("Invalid usage page")
    return list(rows)


def validate_sync_window(
    window: SyncWindow, now: datetime, zone: ZoneInfo, include_open_day: bool
) -> None:
    latest = now.astimezone(zone).date() + timedelta(days=int(include_open_day))
    if window.end > latest:
        raise ConnectorError(
            "open_window",
            "Sync completed days only, or explicitly opt into today's incomplete metadata.",
            422,
        )


def tls_verification(ca_file: Path | None) -> ssl.SSLContext | bool:
    return ssl.create_default_context(cafile=str(ca_file)) if ca_file is not None else True


def request_json(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    data: dict[str, str] | None = None,
) -> object:
    try:
        with client.stream(method, url, headers=headers, data=data) as response:
            if response.status_code in (401, 403) or 300 <= response.status_code < 400:
                raise ConnectorError(
                    "access_denied",
                    "SEMOSS authentication or permission denied; refresh the approved session.",
                    403,
                )
            if response.status_code != 200:
                raise ConnectorError(
                    "upstream_failure",
                    "SEMOSS request failed; verify input, access and source compatibility.",
                )
            body = bytearray()
            for chunk in response.iter_bytes(chunk_size=65536):
                body.extend(chunk)
                if len(body) > MAX_RESPONSE_BYTES:
                    raise ConnectorError(
                        "response_too_large", "SEMOSS response exceeds the safe page size."
                    )
        return json.loads(body, parse_float=Decimal) if body else None
    except (httpx.HTTPError, OSError) as exc:
        raise ConnectorError(
            "network_failure", "SEMOSS usage request failed; check connectivity."
        ) from exc
    except (ValueError, UnicodeError) as exc:
        raise ConnectorError(
            "invalid_response", "SEMOSS returned an invalid JSON response."
        ) from exc


class SemossConnector:
    def __init__(
        self, source: SemossSource, *, transport: httpx.BaseTransport | None = None
    ) -> None:
        self.source = source
        self.transport = transport

    def fetch(
        self, window: SyncWindow, *, now: datetime, include_open_day: bool = False
    ) -> FetchedUsage:
        zone = ZoneInfo(self.source.timezone)
        validate_sync_window(window, now, zone, include_open_day)
        collected: list[NativeUsageRow] = []
        seen: set[str] = set()
        adjusted = 0
        with httpx.Client(
            transport=self.transport,
            timeout=httpx.Timeout(40, connect=5),
            follow_redirects=False,
            trust_env=False,
            verify=tls_verification(self.source.ca_file),
        ) as client:
            for page in range(self.source.max_pages):
                expression = (
                    'AdminGetEnterpriseUsage(source=["model"],view=["logs"],'
                    f'startDate=["{window.start.isoformat()}"],'
                    f'endDate=["{(window.end - timedelta(days=1)).isoformat()}"],'
                    f"limit=[{self.source.page_size}],offset=[{page * self.source.page_size}]);"
                )
                payload = self._request(client, expression)
                try:
                    raw_rows = _page_rows(payload, self.source.page_size)
                    rows = [_normalize(raw, zone, window) for raw in raw_rows]
                    adjusted += sum(
                        isinstance(raw, dict) and is_dst_edge(raw.get("TIME"), zone)
                        for raw in raw_rows
                    )
                except (ValueError, ValidationError) as exc:
                    raise ConnectorError(
                        "invalid_response",
                        "SEMOSS returned incompatible usage metadata; nothing imported."
                        f" Problem: {problem(exc)}.",
                    ) from exc
                for row in rows:
                    if row.key in seen:
                        raise ConnectorError(
                            "unstable_pagination",
                            "SEMOSS repeated a row; retry a smaller closed window.",
                            409,
                        )
                    seen.add(row.key)
                    collected.append(row)
                if len(rows) < self.source.page_size:
                    return FetchedUsage(rows=collected, pages_read=page + 1, dst_adjusted=adjusted)
        raise ConnectorError(
            "window_too_large",
            "Usage exceeds the configured page budget; narrow the window.",
            422,
        )

    def _request(self, client: httpx.Client, expression: str) -> object:
        headers = {"Cookie": self.source.session_cookie.get_secret_value()}
        if self.source.csrf_token is not None:
            headers["X-CSRF-Token"] = self.source.csrf_token.get_secret_value()
        return request_json(
            client,
            "POST",
            self.source.pixel_url,
            headers=headers,
            data={"expression": expression},
        )
