import hashlib
import json
from datetime import date
from decimal import Decimal, localcontext
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, Field, StringConstraints, model_validator

from semoss_cost.models import Model, Text

Count = Annotated[int, Field(ge=0, le=9_223_372_036_854_775_807, strict=True)]
UNKNOWN_MODEL = "unknown-model"
SourceID = Annotated[str, StringConstraints(strict=True, min_length=1, max_length=512)]


class SemossIdentity(Model):
    user_id: SourceID
    login_type: SourceID


class SyncWindow(Model):
    start: date
    end: date

    @model_validator(mode="after")
    def bounded_period(self) -> Self:
        if not 1 <= (self.end - self.start).days <= 31:
            raise ValueError("Window must span 1-31 days with an exclusive end")
        return self


class NativeUsageRow(Model):
    message_id: SourceID
    transaction_id: SourceID | None = None
    message_type: Literal["INPUT", "RESPONSE"]
    occurred_at: AwareDatetime
    model_id: SourceID
    application_id: SourceID | None = None
    user_id: SourceID | None = None
    user_type: SourceID | None = None
    room_id: SourceID | None = None
    method: Text | None = None
    tokens: Count | None = None
    cache_read_tokens: Count | None = None
    cache_creation_tokens: Count | None = None
    thinking_tokens: Count | None = None
    latency_ms: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    cost_micros: Count | None = None
    billed_source_type: SourceID | None = None
    billed_subject_id: SourceID | None = None
    billed_subject_type: SourceID | None = None

    @property
    def key(self) -> str:
        return hashlib.sha256(json.dumps([self.message_id, self.message_type]).encode()).hexdigest()

    def matches(self, identity: SemossIdentity) -> bool:
        return self.user_id == identity.user_id and self.user_type == identity.login_type


class FetchedUsage(Model):
    rows: list[NativeUsageRow]
    pages_read: int
    # Rows whose local time fell in a daylight-saving gap or repeat, read at the earlier offset.
    dst_adjusted: int = 0


class NativeTotals(Model):
    input_rows: int
    response_rows: int
    input_tokens: int | None
    output_tokens: int | None
    cache_read_tokens: int | None
    cache_creation_tokens: int | None
    thinking_tokens: int | None
    missing_input_token_rows: int
    missing_output_token_rows: int
    missing_cache_read_input_rows: int
    missing_cache_creation_input_rows: int
    missing_thinking_output_rows: int
    priced_response_rows: int
    unpriced_response_rows: int
    unattributed_rows: int
    recorded_cost_usd: Decimal | None


class NativeUsageReport(Model):
    source_id: str
    start: date
    end: date
    # The SEMOSS timezone whose calendar days start and end the window.
    timezone: str = "UTC"
    synthetic: Literal[False] = False
    cost_basis: Literal["semoss_recorded_model_cost"] = "semoss_recorded_model_cost"
    totals: NativeTotals
    by_model: dict[str, NativeTotals]
    by_application: dict[str, NativeTotals]
    unassigned_application: NativeTotals
    last_sync_at: AwareDatetime | None = None
    completeness: Literal["unknown"] = "unknown"
    notes: list[str] = Field(
        default_factory=lambda: [
            "Recorded SEMOSS model costs are not provider invoices or additional charges.",
            "Costs count RESPONSE rows only; cache/thinking tokens are not extra total tokens.",
            "Null totals mean no known values; partial known totals exclude missing values.",
            "Coverage depends on permissions, logging, retention and non-snapshot pagination.",
            "Personal views show calls attributed to that login, not who was financially charged.",
            "Model and application breakdowns overlap; never add them as separate expenses.",
        ]
    )


def _known_sum(values: list[int | None]) -> int | None:
    known = [value for value in values if value is not None]
    return sum(known) if known else None


def native_totals(rows: list[NativeUsageRow]) -> NativeTotals:
    inputs = [row for row in rows if row.message_type == "INPUT"]
    outputs = [row for row in rows if row.message_type == "RESPONSE"]
    micros = _known_sum([row.cost_micros for row in outputs])
    with localcontext() as context:
        context.prec = 50
        cost = None if micros is None else Decimal(micros) / 1_000_000
    return NativeTotals(
        input_rows=len(inputs),
        response_rows=len(outputs),
        input_tokens=_known_sum([row.tokens for row in inputs]),
        output_tokens=_known_sum([row.tokens for row in outputs]),
        cache_read_tokens=_known_sum([row.cache_read_tokens for row in inputs]),
        cache_creation_tokens=_known_sum([row.cache_creation_tokens for row in inputs]),
        thinking_tokens=_known_sum([row.thinking_tokens for row in outputs]),
        missing_input_token_rows=sum(row.tokens is None for row in inputs),
        missing_output_token_rows=sum(row.tokens is None for row in outputs),
        missing_cache_read_input_rows=sum(row.cache_read_tokens is None for row in inputs),
        missing_cache_creation_input_rows=sum(row.cache_creation_tokens is None for row in inputs),
        missing_thinking_output_rows=sum(row.thinking_tokens is None for row in outputs),
        priced_response_rows=sum(row.cost_micros is not None for row in outputs),
        unpriced_response_rows=sum(row.cost_micros is None for row in outputs),
        unattributed_rows=sum(row.user_id is None or row.user_type is None for row in rows),
        recorded_cost_usd=cost,
    )


def summarize_native_usage(
    source_id: str, window: SyncWindow, rows: list[NativeUsageRow]
) -> NativeUsageReport:
    grouped: dict[str, list[NativeUsageRow]] = {}
    applications: dict[str, list[NativeUsageRow]] = {}
    for row in rows:
        grouped.setdefault(row.model_id, []).append(row)
        if row.application_id is not None:
            applications.setdefault(row.application_id, []).append(row)
    return NativeUsageReport(
        source_id=source_id,
        start=window.start,
        end=window.end,
        totals=native_totals(rows),
        by_model={model: native_totals(events) for model, events in sorted(grouped.items())},
        by_application={app: native_totals(events) for app, events in sorted(applications.items())},
        unassigned_application=native_totals([row for row in rows if row.application_id is None]),
    )


class NativeSyncResult(Model):
    sync_id: str
    source_id: str
    imported_at: AwareDatetime
    window: SyncWindow
    source_timezone: str
    pages_read: int
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    completeness: Literal["unknown"] = "unknown"
