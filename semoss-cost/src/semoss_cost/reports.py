from datetime import UTC, tzinfo
from decimal import Decimal
from typing import Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from semoss_cost.days import local_day
from semoss_cost.models import Identifier, Model, Text
from semoss_cost.semoss_usage import (
    NativeTotals,
    NativeUsageRow,
    SemossIdentity,
    SourceID,
    SyncWindow,
    native_totals,
)

Metric = Literal[
    "recorded_cost_usd",
    "input_rows",
    "response_rows",
    "input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_creation_tokens",
    "thinking_tokens",
    "unpriced_response_rows",
]
Grouping = Literal["application", "model", "user", "day"]
Visibility = Literal["personal", "shared"]
DEFAULT_METRICS: tuple[Metric, ...] = (
    "recorded_cost_usd",
    "input_rows",
    "input_tokens",
    "output_tokens",
)
METRIC_LABELS: dict[Metric, str] = {
    "recorded_cost_usd": "Recorded model cost (USD)",
    "input_rows": "Logged requests",
    "response_rows": "Logged responses",
    "input_tokens": "Input tokens",
    "output_tokens": "Output tokens",
    "cache_read_tokens": "Cache-read tokens",
    "cache_creation_tokens": "Cache-write tokens",
    "thinking_tokens": "Thinking tokens",
    "unpriced_response_rows": "Unpriced responses",
}
GROUP_LABELS: dict[Grouping, str] = {
    "application": "Application",
    "model": "Model / engine",
    "user": "User + login type",
    "day": "Day (UTC)",
}


class ReportDefinition(Model):
    name: Text
    source_id: Identifier
    window: SyncWindow
    application_ids: list[SourceID] = Field(default_factory=list, max_length=100)
    model_ids: list[SourceID] = Field(default_factory=list, max_length=100)
    identities: list[SemossIdentity] = Field(default_factory=list, max_length=100)
    group_by: Grouping = "application"
    metrics: list[Metric] = Field(
        default_factory=lambda: list(DEFAULT_METRICS),
        min_length=1,
        max_length=9,
    )
    sort_by: Metric = "recorded_cost_usd"
    descending: bool = True
    limit: int = Field(default=100, ge=1, le=1000)

    @model_validator(mode="after")
    def selected_sort(self) -> Self:
        if len(set(self.metrics)) != len(self.metrics) or self.sort_by not in self.metrics:
            raise ValueError("Metrics must be unique and include the sort metric")
        return self


class StoredReportView(Model):
    id: Identifier
    version: int
    visibility: Visibility
    definition: ReportDefinition


class ReportGroup(Model):
    label: str
    key: list[str | None] = Field(default_factory=list)
    values: dict[Metric, Decimal | int | None]


class CustomReport(Model):
    definition: ReportDefinition
    synthetic: bool = False
    matched_rows: int
    total_groups: int
    groups: list[ReportGroup]
    totals: dict[Metric, Decimal | int | None]
    coverage: NativeTotals
    last_sync_at: AwareDatetime | None = None
    completeness: Literal["unknown"] = "unknown"
    names: dict[str, str] = Field(default_factory=dict)
    note: str = (
        "USD model costs, not invoices. Unknown is not zero. Totals include every matching group, "
        "even when the display limit hides groups. Cache/thinking tokens are not additive tokens. "
        "Model, user and application views overlap."
    )


def _metrics(
    rows: list[NativeUsageRow], selected: list[Metric]
) -> dict[Metric, Decimal | int | None]:
    totals = native_totals(rows)
    values: dict[Metric, Decimal | int | None] = {
        "recorded_cost_usd": totals.recorded_cost_usd,
        "input_rows": totals.input_rows,
        "response_rows": totals.response_rows,
        "input_tokens": totals.input_tokens,
        "output_tokens": totals.output_tokens,
        "cache_read_tokens": totals.cache_read_tokens,
        "cache_creation_tokens": totals.cache_creation_tokens,
        "thinking_tokens": totals.thinking_tokens,
        "unpriced_response_rows": totals.unpriced_response_rows,
    }
    return {metric: values[metric] for metric in selected}


def build_report(
    definition: ReportDefinition,
    rows: list[NativeUsageRow],
    *,
    synthetic: bool = False,
    zone: tzinfo = UTC,
) -> CustomReport:
    included = [
        row
        for row in rows
        if definition.window.start <= local_day(row.occurred_at, zone) < definition.window.end
        and (not definition.application_ids or row.application_id in definition.application_ids)
        and (not definition.model_ids or row.model_id in definition.model_ids)
        and (
            not definition.identities
            or any(row.matches(person) for person in definition.identities)
        )
    ]
    grouped: dict[tuple[str | None, ...], list[NativeUsageRow]] = {}
    for row in included:
        key = (
            (row.application_id,)
            if definition.group_by == "application"
            else (row.model_id,)
            if definition.group_by == "model"
            else (row.user_id, row.user_type)
            if definition.group_by == "user"
            else (local_day(row.occurred_at, zone).isoformat(),)
        )
        grouped.setdefault(key, []).append(row)
    groups = [
        ReportGroup(
            label=" / ".join(value if value is not None else "[unassigned]" for value in key),
            key=list(key),
            values=_metrics(events, definition.metrics),
        )
        for key, events in grouped.items()
    ]

    def sort_key(group: ReportGroup) -> tuple[bool, Decimal, str]:
        value = group.values[definition.sort_by]
        numeric = Decimal(0) if value is None else Decimal(value)
        return value is None, -numeric if definition.descending else numeric, group.label

    groups.sort(key=sort_key)
    return CustomReport(
        definition=definition,
        synthetic=synthetic,
        matched_rows=len(included),
        total_groups=len(groups),
        groups=groups[: definition.limit],
        totals=_metrics(included, definition.metrics),
        coverage=native_totals(included),
    )
