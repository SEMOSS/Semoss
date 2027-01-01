"""Snowflake credits, by warehouse-day and by query, from the account's own usage views.

Snowflake meters compute in credits. The add-on reads ``SNOWFLAKE.ACCOUNT_USAGE`` through the
SQL API on a warehouse, with a token the operator provides:

* ``WAREHOUSE_METERING_HISTORY`` gives credits per warehouse per hour, which become day lines;
* ``QUERY_HISTORY`` joined to ``QUERY_ATTRIBUTION_HISTORY`` gives, for each statement SEMOSS
  tagged, the credits Snowflake attributes to that one query. Unlike Databricks, Snowflake
  does attribute compute credits to individual queries, so this is Snowflake's own figure and
  not a share the add-on works out. It excludes warehouse idle time, cloud services and very
  short queries.

Credits are exact. Dollars need a price per credit, which depends on edition, region and
contract and is not available to an ordinary account, so the operator states it. Without it
the dollar figure is unavailable, never guessed.

Like the Databricks adapter: the token is a bearer header only to the configured host, never
follows a redirect, and never appears in a response, log or error. Statement text and user
names are never read.
"""

import os
import re
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Annotated, Any, Literal

import httpx
from pydantic import Field, SecretStr

from semoss_cost.costing import CostEvent
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

STATEMENTS = "/api/v2/statements"
POLL_SECONDS = 2.0
MAX_WAIT_SECONDS = 300.0
MAX_ROWS = 20_000
MAX_PARTITIONS = 50
REQUEST_TIMEOUT_SECONDS = 60.0
STATEMENT_TIMEOUT_SECONDS = 120
TAG_PREFIX = "semoss:"
USER_AGENT = "semoss-cost"
_NAME = re.compile(r"^[A-Za-z0-9_$]{1,255}$")
_ACCOUNT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,254}$")
_HANDLE = re.compile(r"^[A-Za-z0-9-]{8,64}$")
_TAG = re.compile(r"^semoss:([0-9a-fA-F-]{36})$")
TOKEN_TYPES = ("PROGRAMMATIC_ACCESS_TOKEN", "OAUTH")
CREDIT_FRACTION = Decimal("0.000001")

DAY_COLUMNS = ("day", "warehouse", "compute", "cloud", "hours")
DAY_SQL = """
SELECT
  TO_VARCHAR(TO_DATE(START_TIME)) AS day,
  WAREHOUSE_NAME AS warehouse,
  TO_VARCHAR(SUM(CREDITS_USED_COMPUTE)) AS compute,
  TO_VARCHAR(SUM(CREDITS_USED_CLOUD_SERVICES)) AS cloud,
  TO_VARCHAR(COUNT(*)) AS hours
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE START_TIME >= TO_TIMESTAMP_LTZ(TO_DATE(?)) AND START_TIME < TO_TIMESTAMP_LTZ(TO_DATE(?))
GROUP BY 1, 2
ORDER BY 1, 2
"""

QUERY_COLUMNS = (
    "query_id",
    "tag",
    "warehouse",
    "start_time",
    "end_time",
    "elapsed_ms",
    "status",
    "credits",
    "acceleration",
)
QUERY_SQL = """
SELECT
  h.QUERY_ID AS query_id,
  h.QUERY_TAG AS tag,
  h.WAREHOUSE_NAME AS warehouse,
  TO_VARCHAR(CONVERT_TIMEZONE('UTC', h.START_TIME), 'YYYY-MM-DD"T"HH24:MI:SS.FF3"Z"') AS start_time,
  TO_VARCHAR(CONVERT_TIMEZONE('UTC', h.END_TIME), 'YYYY-MM-DD"T"HH24:MI:SS.FF3"Z"') AS end_time,
  TO_VARCHAR(h.TOTAL_ELAPSED_TIME) AS elapsed_ms,
  h.EXECUTION_STATUS AS status,
  TO_VARCHAR(a.CREDITS_ATTRIBUTED_COMPUTE) AS credits,
  TO_VARCHAR(a.CREDITS_USED_QUERY_ACCELERATION) AS acceleration
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY h
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY a ON a.QUERY_ID = h.QUERY_ID
WHERE h.START_TIME >= TO_TIMESTAMP_LTZ(TO_DATE(?)) AND h.START_TIME < TO_TIMESTAMP_LTZ(TO_DATE(?))
  AND h.QUERY_TAG LIKE 'semoss:%'
ORDER BY h.START_TIME
"""


class SnowflakeError(Exception):
    """A failure that is safe to show: it never carries the token or a response body."""


class SnowflakeSettings(Model):
    enabled: bool = False
    account: Annotated[str, Field(pattern=_ACCOUNT.pattern)] | None = None
    warehouse: Annotated[str, Field(pattern=_NAME.pattern)] | None = None
    role: Annotated[str, Field(pattern=_NAME.pattern)] | None = None
    token: SecretStr | None = Field(default=None, repr=False, exclude=True)
    token_type: Literal["PROGRAMMATIC_ACCESS_TOKEN", "OAUTH"] = "PROGRAMMATIC_ACCESS_TOKEN"
    # What one credit costs the operator. Not available to an ordinary account, so it is stated.
    credit_usd: Annotated[Decimal, Field(gt=0, le=100, allow_inf_nan=False)] | None = None
    # SEMOSS database ids that point at Snowflake, so a query with no tagged statement is found.
    engine_ids: list[Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")]] = Field(
        default_factory=list, max_length=500
    )
    ca_file: Path | None = Field(default=None, exclude=True)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "SnowflakeSettings":
        values = os.environ if env is None else env
        flag = values.get("SEMOSS_COST_SNOWFLAKE_ENABLED", "false")
        if flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_SNOWFLAKE_ENABLED must be true or false")
        if flag == "false":
            return cls()
        token = values.get("SEMOSS_COST_SNOWFLAKE_TOKEN", "").strip()
        token_file = values.get("SEMOSS_COST_SNOWFLAKE_TOKEN_FILE")
        if token and token_file:
            raise ValueError("Set only one of SEMOSS_COST_SNOWFLAKE_TOKEN and _TOKEN_FILE")
        if token_file:
            token = Path(token_file).read_text(encoding="utf-8").strip()
        if not token:
            raise ValueError(
                "Set SEMOSS_COST_SNOWFLAKE_TOKEN or SEMOSS_COST_SNOWFLAKE_TOKEN_FILE "
                "to use Snowflake usage"
            )
        token_type = values.get("SEMOSS_COST_SNOWFLAKE_TOKEN_TYPE", "PROGRAMMATIC_ACCESS_TOKEN")
        if token_type not in TOKEN_TYPES:
            raise ValueError(
                "SEMOSS_COST_SNOWFLAKE_TOKEN_TYPE must be one of " + ", ".join(TOKEN_TYPES)
            )
        account = values.get("SEMOSS_COST_SNOWFLAKE_ACCOUNT", "").strip()
        warehouse = values.get("SEMOSS_COST_SNOWFLAKE_WAREHOUSE", "").strip()
        if not account or not warehouse:
            raise ValueError(
                "Set SEMOSS_COST_SNOWFLAKE_ACCOUNT and SEMOSS_COST_SNOWFLAKE_WAREHOUSE"
            )
        try:
            rate = (
                Decimal(values["SEMOSS_COST_SNOWFLAKE_CREDIT_USD"])
                if values.get("SEMOSS_COST_SNOWFLAKE_CREDIT_USD")
                else None
            )
        except InvalidOperation:
            raise ValueError("SEMOSS_COST_SNOWFLAKE_CREDIT_USD must be a number") from None
        return cls(
            enabled=True,
            account=account,
            warehouse=warehouse,
            role=values.get("SEMOSS_COST_SNOWFLAKE_ROLE", "").strip() or None,
            token=SecretStr(token),
            token_type=token_type,
            credit_usd=rate,
            engine_ids=[
                item.strip()
                for item in values.get("SEMOSS_COST_SNOWFLAKE_ENGINE_IDS", "").split(",")
                if item.strip()
            ],
            ca_file=Path(values["SEMOSS_COST_SNOWFLAKE_CA"])
            if values.get("SEMOSS_COST_SNOWFLAKE_CA")
            else None,
        )

    def model_post_init(self, __context: object) -> None:
        if self.enabled and not (self.account and self.warehouse and self.token):
            raise ValueError("Snowflake needs an account, a warehouse and a token")

    @property
    def base_url(self) -> str:
        assert self.account is not None
        return f"https://{self.account}.snowflakecomputing.com"


class SnowflakeDayLine(Model):
    day: date
    warehouse: str = Field(max_length=256)
    credits_compute: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]
    credits_cloud_services: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]
    hours_metered: int = Field(ge=0)
    # Credits times the operator's price per credit; None when no price was stated.
    amount_usd: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    formula: str = Field(max_length=1024)
    note: str | None = Field(default=None, max_length=512)

    @property
    def credits(self) -> Decimal:
        return self.credits_compute + self.credits_cloud_services

    @property
    def key(self) -> tuple[str, str]:
        return (self.day.isoformat(), self.warehouse)


class SnowflakeCollection(Model):
    lines: list[SnowflakeDayLine] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


class SnowflakeStatement(Model):
    query_id: str = Field(max_length=128)
    semoss_query_id: str = Field(max_length=64)
    warehouse: str | None = Field(default=None, max_length=256)
    started_at: datetime
    ended_at: datetime | None = None
    elapsed_ms: Annotated[int, Field(ge=0)] | None = None
    status: str = Field(max_length=32)
    # Snowflake's own attribution; None until it posts (up to 8 hours) or for very short queries.
    credits: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    acceleration_credits: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None


Sleep = Callable[[float], None]
Clock = Callable[[], float]


def _verify(ca_file: Path | None) -> Any:
    from semoss_cost.semoss_connector import tls_verification

    return tls_verification(ca_file)


class SqlApiClient:
    """Run one read-only statement through the Snowflake SQL API and return its rows as text."""

    def __init__(
        self,
        settings: SnowflakeSettings,
        transport: httpx.BaseTransport | None = None,
        *,
        sleep: Sleep = time.sleep,
        clock: Clock = time.monotonic,
    ) -> None:
        assert settings.token is not None
        self.settings = settings
        self.sleep = sleep
        self.clock = clock
        self.client = httpx.Client(
            base_url=settings.base_url,
            headers={
                "Authorization": f"Bearer {settings.token.get_secret_value()}",
                "X-Snowflake-Authorization-Token-Type": settings.token_type,
                "Accept": "application/json",
                "User-Agent": USER_AGENT,
            },
            timeout=REQUEST_TIMEOUT_SECONDS,
            follow_redirects=False,  # never forward the token to wherever a redirect points
            transport=transport,
            verify=_verify(settings.ca_file) if transport is None else True,
        )

    def close(self) -> None:
        self.client.close()

    def call(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        params: dict[str, str] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        try:
            response = self.client.request(method, path, json=body, params=params)
        except httpx.HTTPError as exc:
            raise SnowflakeError(
                f"Could not reach Snowflake ({type(exc).__name__}). Check the account and network."
            ) from None
        if response.is_redirect:
            raise SnowflakeError(
                "Snowflake answered with a redirect, which is not followed. "
                "Check SEMOSS_COST_SNOWFLAKE_ACCOUNT."
            )
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if response.status_code >= 400:
            code = payload.get("code") if isinstance(payload, dict) else None
            hint = (
                " Check that the token is valid and the role can read SNOWFLAKE.ACCOUNT_USAGE "
                "(the GOVERNANCE_VIEWER database role)."
                if response.status_code in (401, 403, 422)
                else ""
            )
            raise SnowflakeError(
                f"Snowflake refused the request: HTTP {response.status_code}"
                f"{f' (code {code})' if isinstance(code, str) and code.isdigit() else ''}.{hint}"
            )
        if not isinstance(payload, dict):
            raise SnowflakeError("Snowflake sent an answer this add-on cannot read.")
        return response.status_code, payload

    def query(self, statement: str, bindings: list[str]) -> list[list[str | None]]:
        settings = self.settings
        body: dict[str, Any] = {
            "statement": statement,
            "timeout": STATEMENT_TIMEOUT_SECONDS,
            "warehouse": settings.warehouse,
            "bindings": {
                str(index): {"type": "TEXT", "value": value}
                for index, value in enumerate(bindings, start=1)
            },
            "parameters": {"TIMEZONE": "UTC"},
        }
        if settings.role:
            body["role"] = settings.role
        deadline = self.clock() + MAX_WAIT_SECONDS
        status, answer = self.call("POST", STATEMENTS, body)
        handle = answer.get("statementHandle")
        if not isinstance(handle, str) or not _HANDLE.match(handle):
            raise SnowflakeError("Snowflake did not name the statement it started.")
        while status == 202:
            if self.clock() >= deadline:
                self.cancel(handle)
                raise SnowflakeError(
                    f"The usage query did not finish within {int(MAX_WAIT_SECONDS)} seconds "
                    "and was cancelled. Try a shorter window or a larger warehouse."
                )
            self.sleep(POLL_SECONDS)
            status, answer = self.call("GET", f"{STATEMENTS}/{handle}")
        meta = answer.get("resultSetMetaData")
        info = meta.get("partitionInfo") if isinstance(meta, dict) else None
        partitions = len(info) if isinstance(info, list) and info else 1
        rows: list[list[str | None]] = []
        data = answer.get("data")
        for index in range(min(partitions, MAX_PARTITIONS)):
            if index:
                _, part = self.call(
                    "GET", f"{STATEMENTS}/{handle}", params={"partition": str(index)}
                )
                data = part.get("data")
            if not isinstance(data, list):
                raise SnowflakeError("Snowflake sent a result this add-on cannot read.")
            rows.extend(data)
            if len(rows) > MAX_ROWS:
                raise SnowflakeError(
                    f"The usage query returned more than {MAX_ROWS} rows; nothing was kept. "
                    "Use a shorter window."
                )
        if partitions > MAX_PARTITIONS:
            raise SnowflakeError("The usage result came in more parts than expected.")
        return rows

    def cancel(self, handle: str) -> None:
        try:
            self.client.post(f"{STATEMENTS}/{handle}/cancel")
        except httpx.HTTPError:
            pass  # best effort: the statement times out on its own


def _decimal(value: str | None) -> Decimal | None:
    if value is None:
        return None
    try:
        number = Decimal(value)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def _moment(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def parse_day_rows(
    rows: list[list[str | None]], credit_usd: Decimal | None
) -> tuple[list[SnowflakeDayLine], list[str]]:
    lines: list[SnowflakeDayLine] = []
    unreadable = 0
    for row in rows:
        if len(row) != len(DAY_COLUMNS):
            unreadable += 1
            continue
        cell = dict(zip(DAY_COLUMNS, row, strict=True))
        compute = _decimal(cell["compute"])
        cloud = _decimal(cell["cloud"])
        hours = _decimal(cell["hours"])
        try:
            day = date.fromisoformat(cell["day"] or "")
        except ValueError:
            day = None
        if (
            day is None
            or not cell["warehouse"]
            or compute is None
            or compute < 0
            or hours is None
            or hours < 0
            # cloud services credits post up to 6 hours later than compute and can be null
            or (cloud is not None and cloud < 0)
        ):
            unreadable += 1
            continue
        cloud_credits = cloud if cloud is not None else Decimal(0)
        total = compute + cloud_credits
        lines.append(
            SnowflakeDayLine(
                day=day,
                warehouse=cell["warehouse"],
                credits_compute=compute,
                credits_cloud_services=cloud_credits,
                hours_metered=int(hours),
                amount_usd=(total * credit_usd).quantize(CREDIT_FRACTION)
                if credit_usd is not None
                else None,
                formula=(
                    f"{total.normalize():f} credits"
                    + (f" x ${credit_usd.normalize():f} per credit" if credit_usd else "")
                ),
                note=None
                if credit_usd is not None
                else "Unavailable in dollars: no price per credit is set.",
            )
        )
    notes = [f"{unreadable} result rows could not be read and were left out."] if unreadable else []
    return lines, notes


def parse_statements(
    rows: list[list[str | None]],
) -> tuple[list[SnowflakeStatement], int]:
    statements: list[SnowflakeStatement] = []
    unreadable = 0
    for row in rows:
        if len(row) != len(QUERY_COLUMNS):
            unreadable += 1
            continue
        cell = dict(zip(QUERY_COLUMNS, row, strict=True))
        tag = _TAG.match(cell["tag"] or "")
        started = _moment(cell["start_time"])
        elapsed = _decimal(cell["elapsed_ms"])
        credits = _decimal(cell["credits"])
        acceleration = _decimal(cell["acceleration"])
        if not cell["query_id"] or tag is None or started is None:
            unreadable += 1
            continue
        statements.append(
            SnowflakeStatement(
                query_id=cell["query_id"],
                semoss_query_id=tag.group(1),
                warehouse=cell["warehouse"],
                started_at=started,
                ended_at=_moment(cell["end_time"]),
                elapsed_ms=int(elapsed) if elapsed is not None and elapsed >= 0 else None,
                status=(cell["status"] or "unknown").lower()[:32],
                credits=credits if credits is not None and credits >= 0 else None,
                acceleration_credits=(
                    acceleration if acceleration is not None and acceleration >= 0 else None
                ),
            )
        )
    return statements, unreadable


class SnowflakeCollector:
    def __init__(self, settings: SnowflakeSettings, client: SqlApiClient) -> None:
        self.settings = settings
        self.client = client

    def collect(self, window: SyncWindow) -> SnowflakeCollection:
        rows = self.client.query(DAY_SQL, [window.start.isoformat(), window.end.isoformat()])
        lines, notes = parse_day_rows(rows, self.settings.credit_usd)
        if not lines:
            notes.append(
                "Snowflake returned no warehouse usage for these dates. Check that the role "
                "can read SNOWFLAKE.ACCOUNT_USAGE."
            )
        if self.settings.credit_usd is None:
            notes.append(
                "No price per credit is set (SEMOSS_COST_SNOWFLAKE_CREDIT_USD), so only credits "
                "are shown and dollars are unavailable."
            )
        notes.append(
            "Snowflake posts usage up to a few hours late (cloud services credits up to 6), so "
            "sync a recent day again to refresh it."
        )
        return SnowflakeCollection(lines=lines, notes=notes)

    def statements(self, window: SyncWindow) -> tuple[list[SnowflakeStatement], list[str]]:
        rows = self.client.query(QUERY_SQL, [window.start.isoformat(), window.end.isoformat()])
        statements, unreadable = parse_statements(rows)
        notes = (
            [f"{unreadable} Snowflake history rows could not be read and were left out."]
            if unreadable
            else []
        )
        return statements, notes


def totals_by_warehouse(
    lines: Iterable[SnowflakeDayLine],
) -> dict[str, tuple[Decimal, Decimal | None, int]]:
    """Per warehouse: credits, known USD (None without a price), and metered hours."""
    credits: dict[str, Decimal] = defaultdict(Decimal)
    usd: dict[str, Decimal] = defaultdict(Decimal)
    hours: dict[str, int] = defaultdict(int)
    priced: dict[str, bool] = defaultdict(lambda: True)
    for line in lines:
        credits[line.warehouse] += line.credits
        hours[line.warehouse] += line.hours_metered
        if line.amount_usd is None:
            priced[line.warehouse] = False
        else:
            usd[line.warehouse] += line.amount_usd
    return {
        name: (credits[name], usd[name] if priced[name] else None, hours[name])
        for name in sorted(credits)
    }


Status = Literal["matched", "differs", "semoss_only", "snowflake_only", "duplicate_tag"]
PROBLEM_FIRST: dict[str, int] = {
    "duplicate_tag": 0,
    "differs": 1,
    "snowflake_only": 2,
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
    warehouse: str | None = None
    snowflake_started_at: datetime | None = None
    snowflake_duration_ms: int | None = None
    snowflake_status: str | None = None
    start_gap_seconds: Decimal | None = None
    # Snowflake's own attribution for this query (compute, plus query acceleration if any).
    credits: Decimal | None = None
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
    statements: list[SnowflakeStatement],
    *,
    window: SyncWindow,
    engine_ids: set[str],
    credit_usd: Decimal | None,
    tolerance_seconds: int,
    notes: list[str] | None = None,
) -> QueryComparison:
    """One row per query. ``events`` are SEMOSS database queries, ``statements`` are Snowflake's."""
    out_notes = list(notes or [])
    in_window = [
        event
        for event in events
        if event.kind == "database" and window.start <= _utc_day(event.occurred_at) < window.end
    ]
    by_tag: dict[str, list[SnowflakeStatement]] = defaultdict(list)
    for statement in statements:
        by_tag[statement.semoss_query_id.lower()].append(statement)
    seen = {str(event.event_id).lower(): event for event in in_window}
    expected = [
        event
        for event in in_window
        if str(event.resource_id) in engine_ids
        or (not engine_ids and str(event.event_id).lower() in by_tag)
    ]
    if not engine_ids:
        out_notes.append(
            "No SEMOSS databases are listed as Snowflake (SEMOSS_COST_SNOWFLAKE_ENGINE_IDS), so "
            "SEMOSS queries with no Snowflake statement cannot be found. Only tagged Snowflake "
            "statements are compared."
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
                        "No Snowflake statement carries this query's id. Query tagging may be "
                        "off, or the statement is newer than the history (it lags by up to 45 "
                        "minutes)."
                    ),
                    **base,
                )
            )
        elif len(found) > 1:
            rows.append(
                QueryRow(
                    status="duplicate_tag",
                    detail=(
                        f"{len(found)} Snowflake statements carry this id, so none can be "
                        "trusted as the match. A tag was left on a shared session."
                    ),
                    **base,
                )
            )
        else:
            rows.append(_matched(event, found[0], base, credit_usd, tolerance_seconds))
    for tag, items in by_tag.items():
        if tag in seen and (not engine_ids or str(seen[tag].resource_id) in engine_ids):
            continue
        for item in items:
            rows.append(
                QueryRow(
                    status="snowflake_only",
                    semoss_query_id=item.semoss_query_id,
                    query_id=item.query_id,
                    warehouse=item.warehouse,
                    snowflake_started_at=item.started_at,
                    snowflake_duration_ms=item.elapsed_ms,
                    snowflake_status=item.status,
                    detail=(
                        "SEMOSS has this query, but its database is not listed as Snowflake."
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
            r.semoss_started_at or r.snowflake_started_at or floor,
        )
    )
    summary: dict[str, int] = defaultdict(int)
    for row in rows:
        summary[row.status] += 1
    out_notes.append(
        "Credits per query are Snowflake's own attribution. They exclude warehouse idle time, "
        "cloud services and very short queries, and post up to 8 hours late, so a query can "
        "show no credits yet. Dollars use the price per credit you set."
    )
    return QueryComparison(
        window=window,
        summary=dict(summary),
        rows=rows[:200],
        rows_total=len(rows),
        notes=out_notes,
    )


def _matched(
    event: CostEvent,
    statement: SnowflakeStatement,
    base: dict[str, Any],
    credit_usd: Decimal | None,
    tolerance_seconds: int,
) -> QueryRow:
    gap = Decimal(str((statement.started_at - event.occurred_at).total_seconds()))
    problems: list[str] = []
    if abs(gap) > tolerance_seconds:
        problems.append(f"started {abs(gap):.0f} s apart (more than {tolerance_seconds} s)")
    failed_there = statement.status in ("fail", "incident")
    if event.failed is not None and statement.status in ("success", "fail", "incident"):
        if event.failed and not failed_there:
            problems.append("SEMOSS says it failed but Snowflake finished it")
        elif failed_there and not event.failed:
            problems.append("Snowflake says it failed but SEMOSS recorded success")
    credits: Decimal | None = None
    detail = "The ids agree" + ("; " + "; ".join(problems) if problems else ".")
    if statement.credits is None:
        detail += (
            " Snowflake has not attributed credits to it: it is either still posting (up to "
            "8 hours) or too short to be included."
        )
    else:
        credits = statement.credits + (statement.acceleration_credits or Decimal(0))
    return QueryRow(
        status="differs" if problems else "matched",
        query_id=statement.query_id,
        warehouse=statement.warehouse,
        snowflake_started_at=statement.started_at,
        snowflake_duration_ms=statement.elapsed_ms,
        snowflake_status=statement.status,
        start_gap_seconds=gap,
        credits=credits,
        amount_usd=(credits * credit_usd).quantize(CREDIT_FRACTION)
        if credits is not None and credit_usd is not None
        else None,
        detail=detail,
        **base,
    )
