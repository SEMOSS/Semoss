"""Tie each SEMOSS database query to the Databricks statement that ran it.

SEMOSS labels a Databricks statement with the id of its query-tracking row (the query tag
``semoss_query_id``). Databricks keeps the tag in ``system.query.history``. This module reads
that history through the same SQL Statement API as the billing adapter and compares it with
the SEMOSS rows, one row per query, with a plain status for each.

It never reads the statement text (Databricks redacts it for most readers, and it is not
needed) and never reads who ran the statement. The cost shown for a matched query is a
**share of its warehouse-day's estimated cost, by elapsed time**: Databricks bills a
warehouse for the time it runs, not per statement, so this is an allocation and is labelled
as one. Statements that overlap in time make it overstate each one.
"""

from collections import defaultdict
from collections.abc import Iterable
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import Field

from semoss_cost.costing import CostEvent
from semoss_cost.databricks_usage import (
    DatabricksError,
    DatabricksSettings,
    SqlStatementClient,
    _decimal,
)
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

TAG_KEY = "semoss_query_id"
CENT = Decimal("0.0001")

Status = Literal[
    "matched",
    "differs",
    "semoss_only",
    "databricks_only",
    "duplicate_tag",
]
PROBLEM_FIRST: dict[str, int] = {
    "duplicate_tag": 0,
    "differs": 1,
    "databricks_only": 2,
    "semoss_only": 3,
    "matched": 4,
}

TAGGED_SQL = """
SELECT
  statement_id,
  CAST(workspace_id AS STRING) AS workspace_id,
  compute.warehouse_id AS warehouse_id,
  CAST(start_time AS STRING) AS start_time,
  CAST(end_time AS STRING) AS end_time,
  CAST(total_duration_ms AS STRING) AS total_duration_ms,
  execution_status,
  query_tags['semoss_query_id'] AS semoss_query_id
FROM system.query.history
WHERE start_time >= CAST(:window_start AS TIMESTAMP)
  AND start_time < CAST(:window_end AS TIMESTAMP)
  AND query_tags['semoss_query_id'] IS NOT NULL{workspaces}
ORDER BY start_time
"""
TAGGED_COLUMNS = (
    "statement_id",
    "workspace_id",
    "warehouse_id",
    "start_time",
    "end_time",
    "total_duration_ms",
    "execution_status",
    "semoss_query_id",
)

TOTALS_SQL = """
SELECT
  compute.warehouse_id AS warehouse_id,
  CAST(CAST(start_time AS DATE) AS STRING) AS day,
  CAST(COUNT(*) AS STRING) AS statements,
  CAST(SUM(total_duration_ms) AS STRING) AS total_ms
FROM system.query.history
WHERE start_time >= CAST(:window_start AS TIMESTAMP)
  AND start_time < CAST(:window_end AS TIMESTAMP)
  AND compute.warehouse_id IS NOT NULL{workspaces}
GROUP BY 1, 2
"""


class DbxStatement(Model):
    statement_id: str = Field(max_length=128)
    workspace_id: str | None = None
    warehouse_id: str | None = Field(default=None, max_length=128)
    started_at: datetime
    ended_at: datetime | None = None
    duration_ms: Annotated[int, Field(ge=0)] | None = None
    status: str = Field(max_length=32)
    semoss_query_id: str = Field(max_length=128)


class WarehouseDay(Model):
    warehouse_id: str
    day: date
    statements: int
    total_ms: int


class HistoryFetch(Model):
    statements: list[DbxStatement] = Field(default_factory=list)
    warehouse_days: list[WarehouseDay] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


class QueryRow(Model):
    status: Status
    semoss_query_id: str | None = None
    database_id: str | None = None
    semoss_started_at: datetime | None = None
    semoss_duration_ms: int | None = None
    semoss_failed: bool | None = None
    statement_id: str | None = None
    warehouse_id: str | None = None
    databricks_started_at: datetime | None = None
    databricks_duration_ms: int | None = None
    databricks_status: str | None = None
    start_gap_seconds: Decimal | None = None
    # A share of the warehouse-day's estimated cost by elapsed time; None when it is unavailable.
    allocated_usd: Decimal | None = None
    detail: str


class QueryComparison(Model):
    window: SyncWindow
    summary: dict[str, int]
    rows: list[QueryRow]
    rows_total: int
    notes: list[str]


def _moment(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _workspaces(settings: DatabricksSettings) -> str:
    if not settings.workspace_ids:
        return ""
    return f"\n  AND CAST(workspace_id AS BIGINT) IN ({', '.join(settings.workspace_ids)})"


class HistoryReader:
    def __init__(self, settings: DatabricksSettings, client: SqlStatementClient) -> None:
        self.settings = settings
        self.client = client

    def read(self, window: SyncWindow) -> HistoryFetch:
        params = [
            {"name": "window_start", "value": window.start.isoformat(), "type": "DATE"},
            {"name": "window_end", "value": window.end.isoformat(), "type": "DATE"},
        ]
        filters = _workspaces(self.settings)
        statements: list[DbxStatement] = []
        unreadable = 0
        for row in self.client.query(TAGGED_SQL.format(workspaces=filters), params):
            parsed = self._statement(row)
            if parsed is None:
                unreadable += 1
            else:
                statements.append(parsed)
        days: list[WarehouseDay] = []
        for row in self.client.query(TOTALS_SQL.format(workspaces=filters), params):
            if len(row) != 4:
                unreadable += 1
                continue
            try:
                days.append(
                    WarehouseDay(
                        warehouse_id=row[0] or "",
                        day=date.fromisoformat(row[1] or ""),
                        statements=int(row[2] or "x"),
                        total_ms=int(Decimal(row[3] or "0")),
                    )
                )
            except (ValueError, ArithmeticError):
                unreadable += 1
        notes = (
            [f"{unreadable} Databricks history rows could not be read and were left out."]
            if unreadable
            else []
        )
        return HistoryFetch(statements=statements, warehouse_days=days, notes=notes)

    @staticmethod
    def _statement(row: list[str | None]) -> DbxStatement | None:
        if len(row) != len(TAGGED_COLUMNS):
            return None
        cell = dict(zip(TAGGED_COLUMNS, row, strict=True))
        started = _moment(cell["start_time"])
        duration = _decimal(cell["total_duration_ms"])
        if not cell["statement_id"] or not cell["semoss_query_id"] or started is None:
            return None
        return DbxStatement(
            statement_id=cell["statement_id"],
            workspace_id=cell["workspace_id"],
            warehouse_id=cell["warehouse_id"],
            started_at=started,
            ended_at=_moment(cell["end_time"]),
            duration_ms=int(duration) if duration is not None and duration >= 0 else None,
            status=cell["execution_status"] or "UNKNOWN",
            semoss_query_id=cell["semoss_query_id"],
        )


def _utc_day(moment: datetime) -> date:
    return moment.astimezone(UTC).date()


def warehouse_day_costs(
    lines: Iterable[tuple[str | None, date, Decimal | None]],
) -> dict[tuple[str, date], Decimal | None]:
    """Estimated cost per (warehouse, day). One unpriced line makes the whole day unavailable."""
    sums: dict[tuple[str, date], Decimal] = defaultdict(Decimal)
    holes: set[tuple[str, date]] = set()
    for warehouse, day, amount in lines:
        if not warehouse:
            continue
        if amount is None:
            holes.add((warehouse, day))
        else:
            sums[(warehouse, day)] += amount
    costs: dict[tuple[str, date], Decimal | None] = dict(sums)
    for key in holes:
        costs[key] = None
    return costs


def compare_queries(
    events: Iterable[CostEvent],
    fetch: HistoryFetch,
    *,
    window: SyncWindow,
    engine_ids: set[str],
    costs: dict[tuple[str, date], Decimal | None],
    tolerance_seconds: int,
) -> QueryComparison:
    """One row per query. ``events`` are SEMOSS database queries, ``fetch`` is Databricks."""
    notes = list(fetch.notes)
    in_window = [
        event
        for event in events
        if event.kind == "database" and window.start <= _utc_day(event.occurred_at) < window.end
    ]
    by_tag: dict[str, list[DbxStatement]] = defaultdict(list)
    for statement in fetch.statements:
        by_tag[statement.semoss_query_id].append(statement)
    # Only queries against a Databricks engine are expected in Databricks at all. When the
    # engines are not listed, the tags themselves say which queries to compare.
    expected = [
        event
        for event in in_window
        if str(event.resource_id) in engine_ids
        or (not engine_ids and str(event.event_id) in by_tag)
    ]
    if not engine_ids:
        notes.append(
            "No SEMOSS databases are listed as Databricks (SEMOSS_COST_DATABRICKS_ENGINE_IDS), "
            "so SEMOSS queries with no Databricks statement cannot be found. Only tagged "
            "Databricks statements are compared."
        )
    totals = {(item.warehouse_id, item.day): item.total_ms for item in fetch.warehouse_days}
    seen = {str(event.event_id): event for event in in_window}
    rows: list[QueryRow] = []

    for event in expected:
        tag = str(event.event_id)
        found = by_tag.get(tag, [])
        base = {
            "semoss_query_id": tag,
            "database_id": str(event.resource_id),
            "semoss_started_at": event.occurred_at,
            "semoss_duration_ms": int(event.duration_ms) if event.duration_ms is not None else None,
            "semoss_failed": event.failed,
        }
        if not found:
            rows.append(
                QueryRow(
                    status="semoss_only",
                    detail=(
                        "No Databricks statement carries this query's id. Query tagging may be "
                        "off, or the statement is newer than the history (it lags by up to an "
                        "hour)."
                    ),
                    **base,
                )
            )
            continue
        if len(found) > 1:
            rows.append(
                QueryRow(
                    status="duplicate_tag",
                    detail=(
                        f"{len(found)} Databricks statements carry this id, so none can be "
                        "trusted as the match. A tag was left on a shared connection."
                    ),
                    **base,
                )
            )
            continue
        rows.append(_matched(event, found[0], base, totals, costs, tolerance_seconds))

    for tag, statements in by_tag.items():
        if tag in seen and (not engine_ids or str(seen[tag].resource_id) in engine_ids):
            continue
        for statement in statements:
            known = tag in seen
            rows.append(
                QueryRow(
                    status="databricks_only",
                    semoss_query_id=tag,
                    statement_id=statement.statement_id,
                    warehouse_id=statement.warehouse_id,
                    databricks_started_at=statement.started_at,
                    databricks_duration_ms=statement.duration_ms,
                    databricks_status=statement.status,
                    detail=(
                        "SEMOSS has this query, but its database is not listed as Databricks."
                        if known
                        else "Tagged by SEMOSS, but no SEMOSS row with this id was synced for "
                        "these dates. Sync database queries first, or the row is outside them."
                    ),
                )
            )

    rows.sort(
        key=lambda row: (
            PROBLEM_FIRST[row.status],
            row.semoss_started_at or row.databricks_started_at or datetime.min.replace(tzinfo=UTC),
        )
    )
    summary: dict[str, int] = defaultdict(int)
    for row in rows:
        summary[row.status] += 1
    notes.append(
        "A cost shown for a matched query is a share of its warehouse-day's estimated cost, "
        "split by elapsed time. Databricks bills a warehouse for the time it runs, not per "
        "statement, and overlapping statements make each share look larger."
    )
    return QueryComparison(
        window=window,
        summary=dict(summary),
        rows=rows[:200],
        rows_total=len(rows),
        notes=notes,
    )


def _matched(
    event: CostEvent,
    statement: DbxStatement,
    base: dict[str, object],
    totals: dict[tuple[str, date], int],
    costs: dict[tuple[str, date], Decimal | None],
    tolerance_seconds: int,
) -> QueryRow:
    gap = Decimal(str((statement.started_at - event.occurred_at).total_seconds()))
    problems: list[str] = []
    if abs(gap) > tolerance_seconds:
        problems.append(f"started {abs(gap):.0f} s apart (more than {tolerance_seconds} s)")
    failed_there = statement.status == "FAILED"
    if (
        event.failed is not None
        and event.failed != failed_there
        and statement.status
        in (
            "FINISHED",
            "FAILED",
        )
    ):
        problems.append(
            "SEMOSS says it failed but Databricks finished it"
            if event.failed
            else "Databricks says it failed but SEMOSS recorded success"
        )
    allocated: Decimal | None = None
    detail = "The ids agree" + ("; " + "; ".join(problems) if problems else ".")
    if statement.warehouse_id and statement.duration_ms is not None:
        key = (statement.warehouse_id, _utc_day(statement.started_at))
        total_ms, day_cost = totals.get(key), costs.get(key)
        if day_cost is not None and total_ms:
            allocated = (day_cost * statement.duration_ms / total_ms).quantize(CENT)
        elif key not in costs:
            detail += " No Databricks cost is synced for this warehouse and day."
        else:
            detail += " That warehouse-day has an unpriced line, so no cost is shown."
    return QueryRow(
        status="differs" if problems else "matched",
        statement_id=statement.statement_id,
        warehouse_id=statement.warehouse_id,
        databricks_started_at=statement.started_at,
        databricks_duration_ms=statement.duration_ms,
        databricks_status=statement.status,
        start_gap_seconds=gap,
        allocated_usd=allocated,
        detail=detail,
        **base,
    )


__all__ = [
    "DatabricksError",
    "HistoryFetch",
    "HistoryReader",
    "QueryComparison",
    "compare_queries",
    "warehouse_day_costs",
]
