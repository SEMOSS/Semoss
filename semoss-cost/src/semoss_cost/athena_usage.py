"""Athena cost, exact per query, from the account's own query history.

Athena bills by the bytes each query scans: rounded up to the next megabyte, with a 10 MB minimum
per query, at a price per terabyte. Unlike most AWS services that is knowable one query at a time,
because Athena keeps each query's byte count for 45 days. So this module reads it, applies the
billing rule, and gives two things:

* a day-and-workgroup total for the AWS estimate (see ``AwsCollector``);
* a match of each SEMOSS database query to the Athena query carrying its id, with the dollars
  Athena bills for that one query.

Athena has no per-query tag that its history returns. The only label that survives is a leading
SQL comment, ``/* semoss:<id> */``, which SEMOSS can add when ``ATHENA_QUERY_TAGS`` is on. The
history API returns the query text with every other field, so the text is read here only to look
for that comment: the id is kept and the text is dropped on the spot, never stored or shown.

Not billed per byte, so not estimated here: queries on provisioned capacity (billed by the
DPU-hour), Spark, and federated-query Lambda functions. Failed queries, DDL, and queries answered
from a reused result cost nothing and count as zero.
"""

import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import Field

from semoss_cost.costing import CostEvent
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

MB = 1024**2
TB = Decimal(1024**4)
MINIMUM_BILLED_BYTES = 10 * MB
HISTORY_DAYS = 45
PAGE_SIZE = 50
# Athena lists a workgroup's queries roughly, not exactly, newest first. On one real workgroup the
# worst query was 45 places from where a strict ordering would put it. Reading stops only after
# this many whole pages in a row that are all older than the window, which is ten times that.
STALE_PAGES = 10
# More than this many queries in the 45 days a workgroup keeps are not read: a total built from
# part of the history would be wrong, so such a workgroup is reported as not estimated instead.
MAX_QUERY_IDS = 20_000
BILLED_STATES = {"SUCCEEDED", "CANCELLED"}
TAG_PREFIX = "semoss:"
_TAG = re.compile(
    r"\A\s*/\*\s*semoss:([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\s*\*/"
)
# only the first part of the text can hold the tag, and nothing else of it is looked at
_TAG_SCAN_CHARS = 160
USD_FRACTION = Decimal("0.000001")


class OutOfTime(Exception):
    """The sync's time budget ran out while Athena was being read."""


class AthenaQuery(Model):
    """What is kept of one Athena query. Never the SQL text, the user or the output location."""

    query_id: str = Field(max_length=128)
    workgroup: str = Field(max_length=128)
    region: str = Field(max_length=64)
    state: str = Field(max_length=32)
    statement_type: str = Field(max_length=32)
    submitted_at: datetime
    completed_at: datetime | None = None
    scanned_bytes: Annotated[int, Field(ge=0)]
    execution_ms: Annotated[int, Field(ge=0)] | None = None
    reused_result: bool = False
    # ran on provisioned capacity, which is billed by the DPU-hour and not by bytes
    reserved_capacity: bool = False
    semoss_query_id: str | None = Field(default=None, max_length=64)

    @property
    def billable(self) -> bool:
        return (
            self.state in BILLED_STATES
            and self.statement_type == "DML"
            and not self.reused_result
            and not self.reserved_capacity
        )

    @property
    def billed_bytes(self) -> int:
        """What Athena bills for: whole megabytes, at least 10 MB. Zero when it bills nothing."""
        if not self.billable:
            return 0
        return max(-(-self.scanned_bytes // MB) * MB, MINIMUM_BILLED_BYTES)

    @property
    def day(self) -> date:
        return (self.completed_at or self.submitted_at).astimezone(UTC).date()


def billed_usd(billed_bytes: int, usd_per_tb: Decimal) -> Decimal:
    return (Decimal(billed_bytes) / TB * usd_per_tb).quantize(USD_FRACTION)


def _moment(value: object) -> datetime | None:
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=UTC)


def _count(value: object) -> int | None:
    return int(value) if isinstance(value, int | float) and value >= 0 else None


def parse_query(raw: Mapping[str, Any], workgroup: str, region: str) -> AthenaQuery | None:
    """One history record, or None when it cannot be read. The query text is read for the tag
    only and is not part of the result."""
    status = raw.get("Status")
    stats = raw.get("Statistics")
    status = status if isinstance(status, Mapping) else {}
    stats = stats if isinstance(stats, Mapping) else {}
    query_id = raw.get("QueryExecutionId")
    submitted = _moment(status.get("SubmissionDateTime"))
    if not isinstance(query_id, str) or not query_id or submitted is None:
        return None
    text = raw.get("Query")
    tag = _TAG.match(text[:_TAG_SCAN_CHARS]) if isinstance(text, str) else None
    reuse = stats.get("ResultReuseInformation")
    return AthenaQuery(
        query_id=query_id[:128],
        workgroup=workgroup[:128],
        region=region[:64],
        state=str(status.get("State", "UNKNOWN")).upper()[:32],
        statement_type=str(raw.get("StatementType", "UNKNOWN")).upper()[:32],
        submitted_at=submitted,
        completed_at=_moment(status.get("CompletionDateTime")),
        scanned_bytes=_count(stats.get("DataScannedInBytes")) or 0,
        execution_ms=_count(stats.get("TotalExecutionTimeInMillis")),
        reused_result=isinstance(reuse, Mapping) and reuse.get("ReusedPreviousResult") is True,
        reserved_capacity=stats.get("DpuCount") is not None,
        semoss_query_id=tag.group(1).lower() if tag else None,
    )


@dataclass
class RegionRead:
    queries: list[AthenaQuery] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


Factory = Callable[[str, str], Any]


class AthenaReader:
    """Reads the Athena query history of one region's workgroups."""

    def __init__(
        self,
        tag: tuple[str, str] | None,
        client_factory: Factory,
        *,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.tag = tag
        self.client_factory = client_factory
        self.now = now
        self._identity: tuple[str, str] | None = None

    def _tags_match(self, tags: object) -> bool:
        if self.tag is None:
            return True
        key, value = self.tag
        return any(
            isinstance(item, Mapping) and item.get("Key") == key and item.get("Value") == value
            for item in (tags if isinstance(tags, list) else [])
        )

    def _workgroup_arn(self, region: str, name: str) -> str:
        if self._identity is None:
            arn = str(self.client_factory("sts", region).get_caller_identity()["Arn"])
            parts = arn.split(":")
            self._identity = (parts[1], parts[4])
        partition, account = self._identity
        return f"arn:{partition}:athena:{region}:{account}:workgroup/{name}"

    def read_region(
        self, region: str, window: SyncWindow, should_stop: Callable[[], bool] = lambda: False
    ) -> RegionRead:
        athena = self.client_factory("athena", region)
        result = RegionRead()
        cutoff = self.now().date() - timedelta(days=HISTORY_DAYS)
        if window.start < cutoff:
            result.notes.append(
                f"Athena in {region} keeps query history for {HISTORY_DAYS} days, so the days "
                f"before {cutoff.isoformat()} were not read."
            )
        for name in self._workgroups(athena):
            if self.tag is not None:
                tags = athena.list_tags_for_resource(
                    ResourceARN=self._workgroup_arn(region, name)
                ).get("Tags", [])
                if not self._tags_match(tags):
                    continue
            queries, problem = self._read_workgroup(athena, name, region, window, should_stop)
            if problem:
                result.notes.append(f"Athena workgroup {name} in {region}: {problem}")
            else:
                result.queries.extend(queries)
        return result

    @staticmethod
    def _workgroups(athena: Any) -> list[str]:
        # boto3 has no paginator for this call, so the token is followed by hand
        names: list[str] = []
        token: str | None = None
        while True:
            request: dict[str, Any] = {"MaxResults": 50}
            if token:
                request["NextToken"] = token
            page = athena.list_work_groups(**request)
            names.extend(str(group["Name"]) for group in page.get("WorkGroups", []))
            token = page.get("NextToken")
            if not token:
                return names

    def _read_workgroup(
        self,
        athena: Any,
        name: str,
        region: str,
        window: SyncWindow,
        should_stop: Callable[[], bool],
    ) -> tuple[list[AthenaQuery], str | None]:
        first = datetime.combine(window.start, datetime.min.time(), tzinfo=UTC)
        last = datetime.combine(window.end, datetime.min.time(), tzinfo=UTC)
        found: list[AthenaQuery] = []
        listed = 0
        stale = 0
        pages = athena.get_paginator("list_query_executions").paginate(
            WorkGroup=name, PaginationConfig={"PageSize": PAGE_SIZE}
        )
        for page in pages:
            ids = [str(item) for item in page.get("QueryExecutionIds", [])]
            if not ids:
                continue
            if should_stop():
                raise OutOfTime
            listed += len(ids)
            if listed > MAX_QUERY_IDS:
                return [], (
                    f"more than {MAX_QUERY_IDS} queries in its history, so it was not "
                    "estimated. Use a tag to leave it out, or read it in Cost Explorer."
                )
            queries, missing = self._fetch(athena, ids, name, region)
            if missing:
                return [], (
                    f"Athena did not return {missing} of its queries, so it was not estimated. "
                    "Sync again."
                )
            stale = stale + 1 if queries and all(q.submitted_at < first for q in queries) else 0
            found.extend(q for q in queries if first <= _stamp(q) < last)
            if stale >= STALE_PAGES:
                break
        return found, None

    @staticmethod
    def _fetch(
        athena: Any, ids: list[str], workgroup: str, region: str
    ) -> tuple[list[AthenaQuery], int]:
        queries: list[AthenaQuery] = []
        pending = ids
        for _ in range(2):  # one retry for ids Athena says it left unprocessed
            answer = athena.batch_get_query_execution(QueryExecutionIds=pending)
            for raw in answer.get("QueryExecutions", []):
                parsed = parse_query(raw, workgroup, region)
                if parsed is not None:
                    queries.append(parsed)
            pending = [
                str(item["QueryExecutionId"])
                for item in answer.get("UnprocessedQueryExecutionIds", [])
                if isinstance(item, Mapping) and "QueryExecutionId" in item
            ]
            if not pending:
                break
        return queries, len(pending)


def _stamp(query: AthenaQuery) -> datetime:
    return (query.completed_at or query.submitted_at).astimezone(UTC)


class DayTotal(Model):
    day: date
    workgroup: str
    queries: int
    scanned_bytes: int
    billed_bytes: int


def day_totals(queries: Iterable[AthenaQuery]) -> tuple[list[DayTotal], int]:
    """Billable queries summed per day and workgroup, and how many ran on provisioned capacity."""
    sums: dict[tuple[date, str], list[int]] = defaultdict(lambda: [0, 0, 0])
    reserved = 0
    for query in queries:
        if query.reserved_capacity and query.state in BILLED_STATES:
            reserved += 1
        if not query.billable:
            continue
        cell = sums[(query.day, query.workgroup)]
        cell[0] += 1
        cell[1] += query.scanned_bytes
        cell[2] += query.billed_bytes
    return (
        [
            DayTotal(
                day=day,
                workgroup=group,
                queries=cell[0],
                scanned_bytes=cell[1],
                billed_bytes=cell[2],
            )
            for (day, group), cell in sorted(sums.items())
        ],
        reserved,
    )


Status = Literal["matched", "differs", "semoss_only", "athena_only", "duplicate_tag"]
PROBLEM_FIRST: dict[str, int] = {
    "duplicate_tag": 0,
    "differs": 1,
    "athena_only": 2,
    "semoss_only": 3,
    "matched": 4,
}


class QueryRow(Model):
    status: Status
    semoss_query_id: str | None = None
    database_id: str | None = None
    semoss_started_at: datetime | None = None
    semoss_duration_ms: int | None = None
    semoss_failed: bool | None = None
    query_id: str | None = None
    workgroup: str | None = None
    athena_started_at: datetime | None = None
    athena_duration_ms: int | None = None
    athena_state: str | None = None
    start_gap_seconds: Decimal | None = None
    scanned_bytes: int | None = None
    billed_bytes: int | None = None
    # What Athena bills for this one query; None when it is billed some other way.
    amount_usd: Decimal | None = None
    detail: str


class QueryComparison(Model):
    window: SyncWindow
    summary: dict[str, int]
    rows: list[QueryRow]
    rows_total: int
    notes: list[str]


def _utc_day(moment: datetime) -> date:
    return moment.astimezone(UTC).date()


def compare_queries(
    events: Iterable[CostEvent],
    queries: list[AthenaQuery],
    *,
    window: SyncWindow,
    engine_ids: set[str],
    usd_per_tb: Mapping[str, Decimal],
    tolerance_seconds: int,
    notes: list[str] | None = None,
) -> QueryComparison:
    """One row per query. ``events`` are SEMOSS database queries, ``queries`` are Athena's."""
    out_notes = list(notes or [])
    in_window = [
        event
        for event in events
        if event.kind == "database" and window.start <= _utc_day(event.occurred_at) < window.end
    ]
    by_tag: dict[str, list[AthenaQuery]] = defaultdict(list)
    for query in queries:
        if query.semoss_query_id:
            by_tag[query.semoss_query_id].append(query)
    seen = {str(event.event_id).lower(): event for event in in_window}
    expected = [
        event
        for event in in_window
        if str(event.resource_id) in engine_ids
        or (not engine_ids and str(event.event_id).lower() in by_tag)
    ]
    if not engine_ids:
        out_notes.append(
            "No SEMOSS databases are listed as Athena (SEMOSS_COST_AWS_ATHENA_ENGINES), so "
            "SEMOSS queries with no Athena query cannot be found. Only tagged Athena queries "
            "are compared."
        )
    rows: list[QueryRow] = []
    for event in expected:
        tag = str(event.event_id)
        found = by_tag.get(tag.lower(), [])
        base: dict[str, Any] = {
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
                        "No Athena query carries this query's id. Query tagging may be off, "
                        "the query ran in a workgroup or region that was not read, or it is "
                        f"older than the {HISTORY_DAYS} days Athena keeps."
                    ),
                    **base,
                )
            )
        elif len(found) > 1:
            rows.append(
                QueryRow(
                    status="duplicate_tag",
                    detail=(
                        f"{len(found)} Athena queries carry this id, so none can be trusted as "
                        "the match."
                    ),
                    **base,
                )
            )
        else:
            rows.append(_matched(event, found[0], base, usd_per_tb, tolerance_seconds))
    for tag, items in by_tag.items():
        if tag in seen and (not engine_ids or str(seen[tag].resource_id) in engine_ids):
            continue
        for item in items:
            rows.append(
                QueryRow(
                    status="athena_only",
                    semoss_query_id=item.semoss_query_id,
                    query_id=item.query_id,
                    workgroup=item.workgroup,
                    athena_started_at=item.submitted_at,
                    athena_duration_ms=item.execution_ms,
                    athena_state=item.state.lower(),
                    scanned_bytes=item.scanned_bytes,
                    billed_bytes=item.billed_bytes,
                    amount_usd=_amount(item, usd_per_tb),
                    detail=(
                        "SEMOSS has this query, but its database is not listed as Athena."
                        if tag in seen
                        else "Tagged by SEMOSS, but no SEMOSS row with this id was synced for "
                        "these dates. Sync database queries first, or the row is outside them."
                    ),
                )
            )
    floor = datetime.min.replace(tzinfo=UTC)
    rows.sort(
        key=lambda r: (
            PROBLEM_FIRST[r.status],
            r.semoss_started_at or r.athena_started_at or floor,
        )
    )
    summary: dict[str, int] = defaultdict(int)
    for row in rows:
        summary[row.status] += 1
    out_notes.append(
        "Dollars per query are Athena's billing rule applied to the bytes it reports: whole "
        "megabytes, at least 10 MB, at the list price per terabyte. Failed queries, DDL and "
        "reused results are $0. A query on provisioned capacity has no per-byte price and shows "
        "no dollars, and a region with no price in the catalog shows none. The estimate is not "
        "an invoice."
    )
    return QueryComparison(
        window=window,
        summary=dict(summary),
        rows=rows[:200],
        rows_total=len(rows),
        notes=out_notes,
    )


def _amount(query: AthenaQuery, usd_per_tb: Mapping[str, Decimal]) -> Decimal | None:
    price = usd_per_tb.get(query.region)
    if price is None or query.reserved_capacity:
        return None
    return billed_usd(query.billed_bytes, price)


def _matched(
    event: CostEvent,
    query: AthenaQuery,
    base: dict[str, Any],
    usd_per_tb: Mapping[str, Decimal],
    tolerance_seconds: int,
) -> QueryRow:
    gap = Decimal(str((query.submitted_at - event.occurred_at).total_seconds()))
    problems: list[str] = []
    if abs(gap) > tolerance_seconds:
        problems.append(f"started {abs(gap):.0f} s apart (more than {tolerance_seconds} s)")
    failed_there = query.state == "FAILED"
    if event.failed is not None and query.state in ("SUCCEEDED", "FAILED"):
        if event.failed and not failed_there:
            problems.append("SEMOSS says it failed but Athena finished it")
        elif failed_there and not event.failed:
            problems.append("Athena says it failed but SEMOSS recorded success")
    detail = "The ids agree" + ("; " + "; ".join(problems) if problems else ".")
    if query.reserved_capacity:
        detail += " It ran on provisioned capacity, which is billed by the DPU-hour."
    elif query.reused_result:
        detail += " Athena answered it from a reused result, which is not billed."
    elif query.state in ("QUEUED", "RUNNING"):
        detail += " It had not finished, so its bytes are not final."
    return QueryRow(
        status="differs" if problems else "matched",
        query_id=query.query_id,
        workgroup=query.workgroup,
        athena_started_at=query.submitted_at,
        athena_duration_ms=query.execution_ms,
        athena_state=query.state.lower(),
        start_gap_seconds=gap,
        scanned_bytes=query.scanned_bytes,
        billed_bytes=query.billed_bytes,
        amount_usd=None if query.state in ("QUEUED", "RUNNING") else _amount(query, usd_per_tb),
        detail=detail,
        **base,
    )
