"""AWS Textract and Transcribe, priced from the pages and audio SEMOSS recorded for each call.

AWS bills Textract by page and Transcribe by second of audio, and neither CloudWatch nor the
Transcribe job reports those quantities. SEMOSS records them itself, one row per call in the
``FUNCTION_TRACKING`` table of its user tracking database: the function engine, the operation and
features, the AWS region, whether the call failed, the pages Textract reported and the length of
the audio. This module reads those rows (never a file name, text or user), totals them per day,
engine, operation and region, and prices them with the AWS Price List.

The dollars are an estimate at on-demand list price for what SEMOSS's own engines called. Calls made
to the same AWS account from anywhere else are not counted. A call that failed is not billed. A call
that has no recorded quantity is counted and left out of the dollars, which then understate the
total, never invent it.
"""

import json
import math
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

import httpx
from pydantic import Field, ValidationError

from semoss_cost.days import day_start
from semoss_cost.models import Model
from semoss_cost.semoss_connector import (
    ConnectorError,
    SemossConnector,
    pixel_output,
    problem,
    source_timestamp,
    tls_verification,
    validate_sync_window,
)
from semoss_cost.semoss_usage import SyncWindow

Kind = Literal["TEXTRACT", "TRANSCRIBE"]
KINDS: tuple[Kind, ...] = ("TEXTRACT", "TRANSCRIBE")
LABELS: dict[Kind, str] = {"TEXTRACT": "Textract", "TRANSCRIBE": "Transcribe"}
FIELDS = (
    "ID",
    "ENGINEID",
    "FUNCTION_KIND",
    "DETAIL",
    "REGION",
    "START_TIME",
    "FAILED_EXECUTION",
    "PAGES",
    "AUDIO_MS",
)
UTC_ZONE = ZoneInfo("UTC")
USD_FRACTION = Decimal("0.000001")
# What a call to each Textract operation is billed as: the price list's page prices to add up.
# Asking for tables and forms is billed as both.
TEXTRACT_PRICES: dict[str, tuple[str, ...]] = {
    "AnalyzeDocument:TABLES+FORMS": ("sync_tables", "sync_forms"),
    "StartDocumentTextDetection": ("async_text",),
}
# (service, key, region) -> the dollars per page or per second at the lowest volume, or None
PriceLookup = Callable[[str, str, str], Decimal | None]


class FunctionCall(Model):
    call_id: str = Field(max_length=255)
    engine_id: str = Field(max_length=255)
    kind: Kind
    detail: str = Field(default="", max_length=255)
    region: str = Field(default="", max_length=64)
    day: date
    failed: bool
    pages: Annotated[int, Field(ge=0)] | None = None
    audio_ms: Annotated[int, Field(ge=0)] | None = None


class FunctionLine(Model):
    day: date
    engine_id: str = Field(max_length=255)
    kind: Kind
    detail: str = Field(default="", max_length=255)
    region: str = Field(default="", max_length=64)
    calls: Annotated[int, Field(ge=0)]
    failed_calls: Annotated[int, Field(ge=0)]
    # Calls that worked but have no recorded quantity or no price: counted, not in the dollars.
    unpriced_calls: Annotated[int, Field(ge=0)]
    pages: Annotated[int, Field(ge=0)] | None = None
    audio_seconds: Annotated[int, Field(ge=0)] | None = None
    usd: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    formula: str = Field(max_length=512)

    @property
    def key(self) -> tuple[str, str, str, str, str]:
        return (self.day.isoformat(), self.engine_id, self.kind, self.detail, self.region)


class FunctionCollection(Model):
    lines: list[FunctionLine] = Field(default_factory=list)
    calls_read: int = 0
    notes: list[str] = Field(default_factory=list)


def _whole(value: object) -> int | None:
    """A non-negative whole number SEMOSS recorded, else None (a missing value is not zero)."""
    if value is None or isinstance(value, bool) or not isinstance(value, int | float | Decimal):
        return None
    number = Decimal(str(value))
    if not number.is_finite() or number < 0 or number >= 2**63 or number != number.to_integral():
        return None
    return int(number)


def _calls(payload: object, window: SyncWindow, limit: int) -> list[FunctionCall]:
    output = pixel_output(payload)
    if not isinstance(output, dict) or not isinstance(output.get("data"), dict):
        raise ValueError("Missing function call metadata")
    data = output["data"]
    headers, values = data.get("headers"), data.get("values")
    names = (
        [name.upper() for name in headers]
        if isinstance(headers, list) and all(isinstance(name, str) for name in headers)
        else None
    )
    if names != list(FIELDS) or not isinstance(values, list) or len(values) > limit:
        raise ValueError("Unexpected function call columns")
    calls = []
    for row in values:
        if not isinstance(row, list) or len(row) != len(FIELDS):
            raise ValueError("Invalid function call row")
        raw = dict(zip(FIELDS, row, strict=True))
        failed = raw["FAILED_EXECUTION"]
        if not isinstance(failed, bool):
            raise ValueError("Invalid failure status")
        occurred = source_timestamp(raw["START_TIME"], UTC_ZONE)
        if not window.start <= occurred.date() < window.end:
            raise ValueError("Function call outside requested window")
        calls.append(
            FunctionCall.model_validate(
                {
                    "call_id": raw["ID"],
                    "engine_id": raw["ENGINEID"],
                    "kind": raw["FUNCTION_KIND"],
                    "detail": raw["DETAIL"] or "",
                    "region": raw["REGION"] or "",
                    "day": occurred.date(),
                    "failed": failed,
                    "pages": _whole(raw["PAGES"]),
                    "audio_ms": _whole(raw["AUDIO_MS"]),
                }
            )
        )
    return calls


class FunctionConnector(SemossConnector):
    def fetch_calls(
        self, window: SyncWindow, *, now: datetime, include_open_day: bool = False
    ) -> list[FunctionCall]:
        validate_sync_window(window, now, UTC_ZONE, include_open_day)
        begin = day_start(window.start, UTC_ZONE).strftime("%Y-%m-%d %H:%M:%S")
        finish = day_start(window.end, UTC_ZONE).strftime("%Y-%m-%d %H:%M:%S")
        collected: list[FunctionCall] = []
        seen: set[str] = set()
        with httpx.Client(
            transport=self.transport,
            timeout=httpx.Timeout(40, connect=5),
            follow_redirects=False,
            trust_env=False,
            verify=tls_verification(self.source.ca_file),
        ) as client:
            for page in range(self.source.max_pages):
                sql = (
                    f"SELECT {', '.join(FIELDS)} FROM FUNCTION_TRACKING "
                    f"WHERE START_TIME >= TIMESTAMP '{begin}' "
                    f"AND START_TIME < TIMESTAMP '{finish}' "
                    f"ORDER BY START_TIME, ID LIMIT {self.source.page_size} "
                    f"OFFSET {page * self.source.page_size}"
                )
                expression = (
                    'AdminSqlQuery(database=["UserTrackingDatabase"],'
                    f"query=[{json.dumps(sql)}],limit=[{self.source.page_size}]);"
                )
                try:
                    rows = _calls(self._request(client, expression), window, self.source.page_size)
                except ConnectorError as exc:
                    if exc.code == "pixel_rejected":
                        raise ConnectorError(
                            "pixel_rejected",
                            "SEMOSS rejected the read. Check the administrator permission and "
                            "that this SEMOSS records Textract and Transcribe calls (the "
                            "FUNCTION_TRACKING table, which needs user tracking turned on).",
                        ) from exc
                    raise
                except (ValueError, ValidationError) as exc:
                    raise ConnectorError(
                        "invalid_response",
                        "SEMOSS returned incompatible function call metadata; nothing imported."
                        f" Problem: {problem(exc)}.",
                    ) from exc
                for row in rows:
                    if row.call_id in seen:
                        raise ConnectorError(
                            "unstable_pagination",
                            "SEMOSS repeated function call metadata; narrow the window.",
                            409,
                        )
                    seen.add(row.call_id)
                    collected.append(row)
                if len(rows) < self.source.page_size:
                    return collected
        raise ConnectorError(
            "window_too_large", "Function call metadata exceeds the page budget.", 422
        )


def _money(value: Decimal) -> Decimal:
    return value.quantize(USD_FRACTION)


def _textract(
    calls: list[FunctionCall], region: str, detail: str, price_of: PriceLookup
) -> tuple[int | None, Decimal | None, int, str]:
    worked = [call for call in calls if not call.failed]
    counted = [call for call in worked if call.pages is not None]
    pages = sum(call.pages or 0 for call in counted) if counted else None
    rates = [price_of("textract_page", key, region) for key in TEXTRACT_PRICES.get(detail, ())]
    if not rates or any(rate is None for rate in rates):
        return pages, None, len(worked), "No price for this operation and region"
    if worked and not counted:
        return pages, None, len(worked), "No page count was recorded"
    rate = sum((rate for rate in rates if rate is not None), Decimal(0))
    dollars = _money((pages or 0) * rate)
    return (
        pages,
        dollars,
        len(worked) - len(counted),
        f"{pages or 0:,} pages at ${rate:f} a page",
    )


def _transcribe(
    calls: list[FunctionCall], region: str, price_of: PriceLookup
) -> tuple[int | None, Decimal | None, int, str]:
    worked = [call for call in calls if not call.failed]
    counted = [call for call in worked if call.audio_ms is not None]
    seconds = sum(math.ceil((call.audio_ms or 0) / 1000) for call in counted) if counted else None
    rate = price_of("transcribe_second", "standard", region)
    if rate is None:
        return seconds, None, len(worked), "No price for this region"
    if worked and not counted:
        return seconds, None, len(worked), "No audio length was recorded"
    return (
        seconds,
        _money((seconds or 0) * rate),
        len(worked) - len(counted),
        f"{seconds or 0:,} seconds at ${rate:f} a second",
    )


def price_calls(calls: list[FunctionCall], price_of: PriceLookup) -> list[FunctionLine]:
    """One line per day, engine, operation and region, priced as AWS bills the call."""
    groups: dict[tuple[date, str, Kind, str, str], list[FunctionCall]] = {}
    for call in calls:
        key = (call.day, call.engine_id, call.kind, call.detail, call.region)
        groups.setdefault(key, []).append(call)
    lines = []
    for (day, engine, kind, detail, region), members in groups.items():
        if kind == "TEXTRACT":
            pages, dollars, unpriced, how = _textract(members, region, detail, price_of)
            audio = None
        else:
            audio, dollars, unpriced, how = _transcribe(members, region, price_of)
            pages = None
        failed = sum(call.failed for call in members)
        suffix = f"; {failed} failed calls are not billed" if failed else ""
        lines.append(
            FunctionLine(
                day=day,
                engine_id=engine,
                kind=kind,
                detail=detail,
                region=region,
                calls=len(members),
                failed_calls=failed,
                unpriced_calls=unpriced,
                pages=pages,
                audio_seconds=audio,
                usd=dollars,
                formula=f"{how}{suffix}",
            )
        )
    return sorted(lines, key=lambda line: line.key)


def collect_notes(lines: list[FunctionLine], calls_read: int) -> list[str]:
    notes = [
        "Estimated at on-demand list price from the pages and audio SEMOSS recorded for its own "
        "Textract and Transcribe engines; calls made any other way are not counted. Textract is "
        "priced at the lowest-volume (first million pages a month) rate.",
        "Transcribe's audio length is the end of the last spoken word in the transcript, so "
        "silence after it is not counted and the dollars can be slightly low.",
    ]
    if not calls_read:
        notes.append(
            "SEMOSS recorded no Textract or Transcribe calls for these dates. Check that user "
            "tracking is on and that this SEMOSS version records them."
        )
    unpriced = sum(line.unpriced_calls for line in lines)
    if unpriced:
        notes.append(
            f"{unpriced} calls worked but have no recorded quantity or no price, so they are "
            "counted and not in the dollars."
        )
    return notes


def collect_function_usage(
    calls: list[FunctionCall], window: SyncWindow, price_of: PriceLookup
) -> FunctionCollection:
    inside = [call for call in calls if window.start <= call.day < window.end]
    lines = price_calls(inside, price_of)
    return FunctionCollection(
        lines=lines, calls_read=len(inside), notes=collect_notes(lines, len(inside))
    )
