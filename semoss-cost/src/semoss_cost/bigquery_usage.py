"""BigQuery on-demand query cost, by day and by query, from the project's own job history.

BigQuery bills an on-demand query for the bytes it processed, after rounding up to a whole
megabyte with a 10 MB minimum per table. It writes that figure on every job as
``total_bytes_billed``, in ``INFORMATION_SCHEMA.JOBS_BY_PROJECT`` (180 days of history). So the
add-on does not work the bytes out: it takes Google's billed bytes and prices them.

* The day view sums billed bytes per UTC day, project and location, and becomes day lines.
* The query view lists the jobs SEMOSS labelled, so each SEMOSS database query can be matched to
  the BigQuery job that ran it and priced exactly. The label is a leading SQL comment
  ``/* semoss:<id> */``. The id is cut out of the statement *inside BigQuery*, so the statement
  text itself never reaches this add-on, which is stronger than reading it and dropping it.

Queries that ran in a reservation are billed by the slots provisioned, not per job, so they are
counted and left out of the dollars. The price per TiB depends on location, edition and contract,
so the operator states it. The first TiB each month per billing account is free and discounts
exist, so the figure is a list-price estimate, never an invoice. Without a price the bytes are
shown and the dollars are unavailable, never guessed.

The token is a bearer header only to Google's API host, never follows a redirect, and never
appears in a response, log or error. User names and statement text are never selected.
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

HOST = "https://bigquery.googleapis.com"
SCOPE = "https://www.googleapis.com/auth/bigquery.readonly"
POLL_SECONDS = 2.0
MAX_WAIT_SECONDS = 300.0
PAGE_ROWS = 5_000
MAX_ROWS = 20_000
MAX_PAGES = 20
REQUEST_TIMEOUT_SECONDS = 60.0
# The usage query itself is billed. It reads a view of job metadata, so a runaway one is a bug.
MAX_BYTES_BILLED = 1024**3
USER_AGENT = "semoss-cost"
TIB = Decimal(1024) ** 4
MB = Decimal(1024) ** 2
USD_FRACTION = Decimal("0.000001")
TIB_FRACTION = Decimal("1e-12")
_PROJECT = re.compile(r"^[a-z][a-z0-9-]{3,60}[a-z0-9]$")
_LOCATION = re.compile(r"^[a-z]+(-[a-z0-9]+)*$")
_JOB_ID = re.compile(r"^[A-Za-z0-9_-]{1,1024}$")
_TAG = re.compile(r"^[0-9a-fA-F-]{36}$")
_STATUS = re.compile(r"^[A-Z_]{3,40}$")
_REASON = re.compile(r"^[A-Za-z]{3,60}$")
_ENGINE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")

# Identifiers cannot be parameters, so the view name is built from checked settings only.
VIEW = "$VIEW"
DAY_COLUMNS = ("day", "mode", "jobs", "bytes_billed", "slot_ms")
DAY_SQL = r"""
SELECT
  FORMAT_DATE('%Y-%m-%d', DATE(creation_time, 'UTC')) AS day,
  IF(reservation_id IS NULL, 'on_demand', 'reservation') AS mode,
  CAST(COUNT(*) AS STRING) AS jobs,
  CAST(SUM(IFNULL(total_bytes_billed, 0)) AS STRING) AS bytes_billed,
  CAST(SUM(IFNULL(total_slot_ms, 0)) AS STRING) AS slot_ms
FROM $VIEW
WHERE creation_time >= TIMESTAMP(@start) AND creation_time < TIMESTAMP(@end)
  AND job_type = 'QUERY'
  AND IFNULL(statement_type, '') != 'SCRIPT'
GROUP BY day, mode
ORDER BY day, mode
"""

QUERY_COLUMNS = (
    "job_id",
    "tag",
    "created",
    "ended",
    "state",
    "error_reason",
    "cache_hit",
    "bytes_billed",
    "slot_ms",
    "mode",
)
# The id is cut out here, in BigQuery, so statement text is never returned.
QUERY_SQL = r"""
SELECT
  job_id,
  REGEXP_EXTRACT(query, r'\A\s*/\*\s*semoss:([0-9a-fA-F-]{36})\s*\*/') AS tag,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E3SZ', creation_time, 'UTC') AS created,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E3SZ', end_time, 'UTC') AS ended,
  state,
  error_result.reason AS error_reason,
  CAST(cache_hit AS STRING) AS cache_hit,
  CAST(total_bytes_billed AS STRING) AS bytes_billed,
  CAST(total_slot_ms AS STRING) AS slot_ms,
  IF(reservation_id IS NULL, 'on_demand', 'reservation') AS mode
FROM $VIEW
WHERE creation_time >= TIMESTAMP(@start) AND creation_time < TIMESTAMP(@end)
  AND job_type = 'QUERY'
  AND REGEXP_CONTAINS(query, r'\A\s*/\*\s*semoss:[0-9a-fA-F-]{36}\s*\*/')
ORDER BY creation_time
"""

COST_NOTE = (
    "BigQuery's first TiB each month per billing account is free, and discounts and commitments "
    "are not known to this add-on, so dollars are the list price: an estimate, not an invoice."
)


class BigQueryError(Exception):
    """A failure that is safe to show: it never carries the token or a response body."""


class BigQuerySettings(Model):
    enabled: bool = False
    projects: list[Annotated[str, Field(pattern=_PROJECT.pattern)]] = Field(
        default_factory=list, max_length=20
    )
    locations: list[Annotated[str, Field(pattern=_LOCATION.pattern, max_length=40)]] = Field(
        default_factory=lambda: ["us"], max_length=10
    )
    token: SecretStr | None = Field(default=None, repr=False, exclude=True)
    # Read again on every sync, so a rotating short-lived token file keeps working.
    token_file: Path | None = Field(default=None, exclude=True)
    # Application Default Credentials through google-auth (the "gcp" extra).
    adc: bool = False
    # What one TiB of on-demand query costs the operator. It depends on location and contract,
    # so it is stated; one price applies to every configured location.
    tib_usd: Annotated[Decimal, Field(gt=0, le=1000, allow_inf_nan=False)] | None = None
    engine_ids: list[Annotated[str, Field(pattern=_ENGINE.pattern)]] = Field(
        default_factory=list, max_length=500
    )
    ca_file: Path | None = Field(default=None, exclude=True)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "BigQuerySettings":
        values = os.environ if env is None else env
        flag = values.get("SEMOSS_COST_BIGQUERY_ENABLED", "false")
        if flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_BIGQUERY_ENABLED must be true or false")
        if flag == "false":
            return cls()
        adc_flag = values.get("SEMOSS_COST_BIGQUERY_ADC", "false")
        if adc_flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_BIGQUERY_ADC must be true or false")
        token = values.get("SEMOSS_COST_BIGQUERY_TOKEN", "").strip()
        token_file = values.get("SEMOSS_COST_BIGQUERY_TOKEN_FILE")
        if sum(bool(item) for item in (token, token_file, adc_flag == "true")) != 1:
            raise ValueError(
                "Set exactly one of SEMOSS_COST_BIGQUERY_TOKEN, SEMOSS_COST_BIGQUERY_TOKEN_FILE "
                "and SEMOSS_COST_BIGQUERY_ADC=true to use BigQuery usage"
            )
        if token_file and not Path(token_file).read_text(encoding="utf-8").strip():
            raise ValueError("SEMOSS_COST_BIGQUERY_TOKEN_FILE is empty")
        projects = _listed(values.get("SEMOSS_COST_BIGQUERY_PROJECTS", ""))
        if not projects:
            raise ValueError(
                "Set SEMOSS_COST_BIGQUERY_PROJECTS to the projects SEMOSS queries run in"
            )
        try:
            rate = (
                Decimal(values["SEMOSS_COST_BIGQUERY_TIB_USD"])
                if values.get("SEMOSS_COST_BIGQUERY_TIB_USD")
                else None
            )
        except InvalidOperation:
            raise ValueError("SEMOSS_COST_BIGQUERY_TIB_USD must be a number") from None
        return cls(
            enabled=True,
            projects=projects,
            locations=_listed(values.get("SEMOSS_COST_BIGQUERY_LOCATIONS", "")) or ["us"],
            token=SecretStr(token) if token else None,
            token_file=Path(token_file) if token_file else None,
            adc=adc_flag == "true",
            tib_usd=rate,
            engine_ids=_listed(values.get("SEMOSS_COST_BIGQUERY_ENGINE_IDS", "")),
            ca_file=Path(values["SEMOSS_COST_BIGQUERY_CA"])
            if values.get("SEMOSS_COST_BIGQUERY_CA")
            else None,
        )

    def model_post_init(self, __context: object) -> None:
        if self.enabled and not self.projects:
            raise ValueError("BigQuery needs at least one project")
        if (
            self.enabled
            and sum(bool(item) for item in (self.token, self.token_file, self.adc)) != 1
        ):
            raise ValueError("BigQuery needs exactly one way to get a token")


def _listed(text: str) -> list[str]:
    seen: list[str] = []
    for item in text.split(","):
        item = item.strip()
        if item and item not in seen:
            seen.append(item)
    return seen


def adc_token() -> str:
    """An access token from Application Default Credentials (needs ``semoss-cost[gcp]``)."""
    try:
        import google.auth
        from google.auth.transport.requests import Request
    except ImportError:
        raise BigQueryError(
            "SEMOSS_COST_BIGQUERY_ADC needs the google-auth package: install semoss-cost[gcp]."
        ) from None
    credentials: Any  # google-auth's Credentials.refresh is untyped
    try:
        credentials, _ = google.auth.default(scopes=[SCOPE])
        credentials.refresh(Request())
    except Exception as exc:  # google-auth raises many types; none is safe to repeat in full
        raise BigQueryError(
            f"Google could not give this add-on an access token ({type(exc).__name__}). "
            "Check the service account the add-on runs as."
        ) from None
    token = getattr(credentials, "token", None)
    if not isinstance(token, str) or not token:
        raise BigQueryError("Google gave this add-on no access token.")
    return token


def resolve_token(settings: BigQuerySettings, adc: Callable[[], str] = adc_token) -> str:
    if settings.adc:
        return adc()
    if settings.token_file is not None:
        try:
            token = settings.token_file.read_text(encoding="utf-8").strip()
        except OSError:
            raise BigQueryError("The BigQuery token file could not be read.") from None
    else:
        assert settings.token is not None
        token = settings.token.get_secret_value()
    if not token:
        raise BigQueryError("The BigQuery token is empty.")
    return token


class BigQueryDayLine(Model):
    day: date
    project: str = Field(max_length=64)
    location: str = Field(max_length=40)
    jobs: int = Field(ge=0)
    bytes_billed: int = Field(ge=0)
    # Bytes in TiB times the operator's price; None when no price was stated.
    amount_usd: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    formula: str = Field(max_length=1024)
    note: str | None = Field(default=None, max_length=512)

    @property
    def tib(self) -> Decimal:
        return (Decimal(self.bytes_billed) / TIB).quantize(TIB_FRACTION)

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.day.isoformat(), self.project, self.location)


class BigQueryCollection(Model):
    lines: list[BigQueryDayLine] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


class BigQueryJob(Model):
    job_id: str = Field(max_length=1024)
    semoss_query_id: str = Field(max_length=64)
    project: str = Field(max_length=64)
    location: str = Field(max_length=40)
    created_at: datetime
    ended_at: datetime | None = None
    state: str = Field(max_length=32)
    error_reason: str | None = Field(default=None, max_length=64)
    cache_hit: bool | None = None
    bytes_billed: Annotated[int, Field(ge=0)] | None = None
    slot_ms: Annotated[int, Field(ge=0)] | None = None
    reservation: bool = False

    @property
    def failed(self) -> bool:
        return self.error_reason is not None

    @property
    def elapsed_ms(self) -> int | None:
        if self.ended_at is None:
            return None
        return max(0, int((self.ended_at - self.created_at).total_seconds() * 1000))


Sleep = Callable[[float], None]
Clock = Callable[[], float]


def _verify(ca_file: Path | None) -> Any:
    from semoss_cost.semoss_connector import tls_verification

    return tls_verification(ca_file)


def view_for(project: str, location: str) -> str:
    # both values passed the settings patterns, which allow no quote or backtick
    return f"`{project}`.`region-{location}`.INFORMATION_SCHEMA.JOBS_BY_PROJECT"


def job_location(location: str) -> str:
    return location.upper() if location in ("us", "eu") else location


class QueryClient:
    """Run one read-only statement through the BigQuery REST API and return its rows as text."""

    def __init__(
        self,
        settings: BigQuerySettings,
        transport: httpx.BaseTransport | None = None,
        *,
        sleep: Sleep = time.sleep,
        clock: Clock = time.monotonic,
        adc: Callable[[], str] = adc_token,
    ) -> None:
        self.settings = settings
        self.sleep = sleep
        self.clock = clock
        self.client = httpx.Client(
            base_url=HOST,
            headers={
                "Authorization": f"Bearer {resolve_token(settings, adc)}",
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
    ) -> dict[str, Any]:
        try:
            response = self.client.request(method, path, json=body, params=params)
        except httpx.HTTPError as exc:
            raise BigQueryError(
                f"Could not reach BigQuery ({type(exc).__name__}). Check the network."
            ) from None
        if response.is_redirect:
            raise BigQueryError("BigQuery answered with a redirect, which is not followed.")
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if response.status_code >= 400:
            raise BigQueryError(_refusal(response.status_code, payload))
        if not isinstance(payload, dict):
            raise BigQueryError("BigQuery sent an answer this add-on cannot read.")
        return payload

    def query(
        self, project: str, location: str, statement: str, start: date, end: date
    ) -> list[list[str | None]]:
        body: dict[str, Any] = {
            "query": statement,
            "useLegacySql": False,
            "useQueryCache": False,
            "location": job_location(location),
            "timeoutMs": 30_000,
            "maxResults": PAGE_ROWS,
            "maximumBytesBilled": str(MAX_BYTES_BILLED),
            "parameterMode": "NAMED",
            "queryParameters": [
                {
                    "name": name,
                    "parameterType": {"type": "DATE"},
                    "parameterValue": {"value": value.isoformat()},
                }
                for name, value in (("start", start), ("end", end))
            ],
            # so this add-on's own (billed) reads can be told apart in the job history
            "labels": {"semoss_cost": "usage_read"},
        }
        base = f"/bigquery/v2/projects/{project}/queries"
        deadline = self.clock() + MAX_WAIT_SECONDS
        answer = self.call("POST", base, body)
        job = answer.get("jobReference")
        job_id = job.get("jobId") if isinstance(job, dict) else None
        if not isinstance(job_id, str) or not _JOB_ID.match(job_id):
            raise BigQueryError("BigQuery did not name the job it started.")
        params = {"location": job_location(location), "maxResults": str(PAGE_ROWS)}
        while answer.get("jobComplete") is not True:
            if self.clock() >= deadline:
                self.cancel(project, job_id, location)
                raise BigQueryError(
                    f"The usage query did not finish within {int(MAX_WAIT_SECONDS)} seconds "
                    "and was cancelled. Try a shorter window."
                )
            self.sleep(POLL_SECONDS)
            answer = self.call("GET", f"{base}/{job_id}", params={**params, "timeoutMs": "10000"})
        rows: list[list[str | None]] = []
        for _ in range(MAX_PAGES):
            rows.extend(_cells(answer))
            if len(rows) > MAX_ROWS:
                raise BigQueryError(
                    f"The usage query returned more than {MAX_ROWS} rows; nothing was kept. "
                    "Use a shorter window."
                )
            token = answer.get("pageToken")
            if not token:
                return rows
            if not isinstance(token, str) or len(token) > 4096:
                raise BigQueryError("BigQuery sent a result this add-on cannot read.")
            answer = self.call("GET", f"{base}/{job_id}", params={**params, "pageToken": token})
        raise BigQueryError("The usage result came in more pages than expected.")

    def cancel(self, project: str, job_id: str, location: str) -> None:
        try:
            self.client.post(
                f"/bigquery/v2/projects/{project}/jobs/{job_id}/cancel",
                params={"location": job_location(location)},
            )
        except httpx.HTTPError:
            pass  # best effort: the job is bounded by maximumBytesBilled and ends on its own


def _refusal(status: int, payload: object) -> str:
    error = payload.get("error") if isinstance(payload, dict) else None
    code = error.get("status") if isinstance(error, dict) else None
    problems = error.get("errors") if isinstance(error, dict) else None
    reason = problems[0].get("reason") if isinstance(problems, list) and problems else None
    if isinstance(reason, str) and reason == "bytesBilledLimitExceeded":
        return (
            "The usage query would bill more than 1 GiB, so BigQuery stopped it. "
            "Use a shorter window."
        )
    hint = (
        " Check that the token is valid, the project and location are right, and the account "
        "can run query jobs (BigQuery Job User) and read job history (BigQuery Resource Viewer)."
        if status in (400, 401, 403, 404)
        else ""
    )
    shown = f" ({code})" if isinstance(code, str) and _STATUS.match(code) else ""
    extra = f" ({reason})" if isinstance(reason, str) and _REASON.match(reason) else ""
    return f"BigQuery refused the request: HTTP {status}{shown}{extra}.{hint}"


def _cells(answer: dict[str, Any]) -> list[list[str | None]]:
    rows = answer.get("rows", [])
    if not isinstance(rows, list):
        raise BigQueryError("BigQuery sent a result this add-on cannot read.")
    out: list[list[str | None]] = []
    for row in rows:
        fields = row.get("f") if isinstance(row, dict) else None
        if not isinstance(fields, list):
            raise BigQueryError("BigQuery sent a result this add-on cannot read.")
        cells: list[str | None] = []
        for cell in fields:
            value = cell.get("v") if isinstance(cell, dict) else None
            cells.append(value if isinstance(value, str) else None)
        out.append(cells)
    return out


def _integer(value: str | None) -> int | None:
    if value is None:
        return None
    try:
        number = Decimal(value)
    except InvalidOperation:
        return None
    # BigQuery counts are INT64, so anything larger is not something it sent
    if not number.is_finite() or abs(number) >= 2**63 or number != number.to_integral_value():
        return None
    return int(number)


def _moment(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def price_bytes(billed: int, tib_usd: Decimal) -> Decimal:
    return (Decimal(billed) / TIB * tib_usd).quantize(USD_FRACTION)


class DayRead(Model):
    lines: list[BigQueryDayLine] = Field(default_factory=list)
    reservation_jobs: int = 0
    reservation_slot_ms: int = 0
    unreadable: int = 0


def parse_day_rows(
    rows: list[list[str | None]], project: str, location: str, tib_usd: Decimal | None
) -> DayRead:
    read = DayRead()
    for row in rows:
        if len(row) != len(DAY_COLUMNS):
            read.unreadable += 1
            continue
        cell = dict(zip(DAY_COLUMNS, row, strict=True))
        jobs = _integer(cell["jobs"])
        billed = _integer(cell["bytes_billed"])
        slots = _integer(cell["slot_ms"])
        try:
            day = date.fromisoformat(cell["day"] or "")
        except ValueError:
            day = None
        if (
            day is None
            or cell["mode"] not in ("on_demand", "reservation")
            or jobs is None
            or jobs < 0
            or billed is None
            or billed < 0
            or slots is None
            or slots < 0
        ):
            read.unreadable += 1
            continue
        if cell["mode"] == "reservation":
            # billed by the slots provisioned, so a job has no price of its own
            read.reservation_jobs += jobs
            read.reservation_slot_ms += slots
            continue
        tib = (Decimal(billed) / TIB).quantize(TIB_FRACTION)
        read.lines.append(
            BigQueryDayLine(
                day=day,
                project=project,
                location=location,
                jobs=jobs,
                bytes_billed=billed,
                amount_usd=price_bytes(billed, tib_usd) if tib_usd is not None else None,
                formula=(
                    f"{jobs} queries billed {Decimal(billed) / MB:,.1f} MB = {tib:f} TiB"
                    + (f" x ${tib_usd.normalize():f} per TiB" if tib_usd is not None else "")
                ),
                note=None
                if tib_usd is not None
                else "Unavailable in dollars: no price per TiB is set.",
            )
        )
    return read


def parse_jobs(
    rows: list[list[str | None]], project: str, location: str
) -> tuple[list[BigQueryJob], int]:
    jobs: list[BigQueryJob] = []
    unreadable = 0
    for row in rows:
        if len(row) != len(QUERY_COLUMNS):
            unreadable += 1
            continue
        cell = dict(zip(QUERY_COLUMNS, row, strict=True))
        created = _moment(cell["created"])
        billed = _integer(cell["bytes_billed"])
        slots = _integer(cell["slot_ms"])
        hit = cell["cache_hit"]
        if (
            not cell["job_id"]
            or not _JOB_ID.match(cell["job_id"])
            or not cell["tag"]
            or not _TAG.match(cell["tag"])
            or created is None
        ):
            unreadable += 1
            continue
        reason = cell["error_reason"]
        if reason is not None and not _REASON.match(reason):
            reason = "error"
        jobs.append(
            BigQueryJob(
                job_id=cell["job_id"],
                semoss_query_id=cell["tag"],
                project=project,
                location=location,
                created_at=created,
                ended_at=_moment(cell["ended"]),
                state=(cell["state"] or "unknown").lower()[:32],
                error_reason=reason,
                cache_hit=None if hit is None else hit.lower() == "true",
                bytes_billed=billed if billed is not None and billed >= 0 else None,
                slot_ms=slots if slots is not None and slots >= 0 else None,
                reservation=cell["mode"] == "reservation",
            )
        )
    return jobs, unreadable


class BigQueryCollector:
    def __init__(self, settings: BigQuerySettings, client: QueryClient) -> None:
        self.settings = settings
        self.client = client

    def _each(self) -> Iterable[tuple[str, str]]:
        for project in self.settings.projects:
            for location in self.settings.locations:
                yield project, location

    def collect(self, window: SyncWindow) -> BigQueryCollection:
        lines: list[BigQueryDayLine] = []
        notes: list[str] = []
        for project, location in self._each():
            rows = self.client.query(
                project,
                location,
                DAY_SQL.replace(VIEW, view_for(project, location)),
                window.start,
                window.end,
            )
            read = parse_day_rows(rows, project, location, self.settings.tib_usd)
            lines.extend(read.lines)
            if read.unreadable:
                notes.append(
                    f"{read.unreadable} result rows for {project} in {location} could not be "
                    "read and were left out."
                )
            if read.reservation_jobs:
                notes.append(
                    f"{read.reservation_jobs} queries in {project} ({location}) ran in a "
                    f"reservation ({Decimal(read.reservation_slot_ms) / 3_600_000:,.2f} "
                    "slot-hours). Reservations are billed by the slots provisioned, not per "
                    "query, so they are not estimated."
                )
        if not lines:
            notes.append(
                "BigQuery returned no on-demand query usage for these dates. Check the project "
                "and location, and that the account can read job history."
            )
        if self.settings.tib_usd is None:
            notes.append(
                "No price per TiB is set (SEMOSS_COST_BIGQUERY_TIB_USD), so only bytes are "
                "shown and dollars are unavailable."
            )
        if len(self.settings.locations) > 1 and self.settings.tib_usd is not None:
            notes.append(
                "One price per TiB is applied to every location; locations are priced "
                "differently, so check each against your rate card."
            )
        notes.append(COST_NOTE)
        return BigQueryCollection(lines=lines, notes=notes)

    def jobs(self, window: SyncWindow) -> tuple[list[BigQueryJob], list[str]]:
        found: list[BigQueryJob] = []
        notes: list[str] = []
        for project, location in self._each():
            rows = self.client.query(
                project,
                location,
                QUERY_SQL.replace(VIEW, view_for(project, location)),
                window.start,
                window.end,
            )
            parsed, unreadable = parse_jobs(rows, project, location)
            found.extend(parsed)
            if unreadable:
                notes.append(
                    f"{unreadable} BigQuery history rows for {project} in {location} could not "
                    "be read and were left out."
                )
        return found, notes


def totals_by_project(
    lines: Iterable[BigQueryDayLine],
) -> dict[str, tuple[int, Decimal | None, int]]:
    """Per project: billed bytes, known USD (None without a price), and query count."""
    billed: dict[str, int] = defaultdict(int)
    usd: dict[str, Decimal] = defaultdict(Decimal)
    jobs: dict[str, int] = defaultdict(int)
    priced: dict[str, bool] = defaultdict(lambda: True)
    for line in lines:
        billed[line.project] += line.bytes_billed
        jobs[line.project] += line.jobs
        if line.amount_usd is None:
            priced[line.project] = False
        else:
            usd[line.project] += line.amount_usd
    return {
        name: (billed[name], usd[name] if priced[name] else None, jobs[name])
        for name in sorted(billed)
    }


Status = Literal["matched", "differs", "semoss_only", "bigquery_only", "duplicate_tag"]
PROBLEM_FIRST: dict[str, int] = {
    "duplicate_tag": 0,
    "differs": 1,
    "bigquery_only": 2,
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
    job_id: str | None = None
    project: str | None = None
    bigquery_started_at: datetime | None = None
    bigquery_duration_ms: int | None = None
    bigquery_state: str | None = None
    start_gap_seconds: Decimal | None = None
    # Google's own billed bytes for this job, and what they cost at the operator's price.
    bytes_billed: int | None = None
    billing: Literal["on_demand", "reservation"] | None = None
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
    jobs: list[BigQueryJob],
    *,
    window: SyncWindow,
    engine_ids: set[str],
    tib_usd: Decimal | None,
    tolerance_seconds: int,
    notes: list[str] | None = None,
) -> QueryComparison:
    """One row per query. ``events`` are SEMOSS database queries, ``jobs`` are BigQuery's."""
    out_notes = list(notes or [])
    in_window = [
        event
        for event in events
        if event.kind == "database" and window.start <= _utc_day(event.occurred_at) < window.end
    ]
    by_tag: dict[str, list[BigQueryJob]] = defaultdict(list)
    for job in jobs:
        by_tag[job.semoss_query_id.lower()].append(job)
    seen = {str(event.event_id).lower(): event for event in in_window}
    expected = [
        event
        for event in in_window
        if str(event.resource_id) in engine_ids
        or (not engine_ids and str(event.event_id).lower() in by_tag)
    ]
    if not engine_ids:
        out_notes.append(
            "No SEMOSS databases are listed as BigQuery (SEMOSS_COST_BIGQUERY_ENGINE_IDS), so "
            "SEMOSS queries with no BigQuery job cannot be found. Only labelled BigQuery jobs "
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
                        "No BigQuery job carries this query's id. Query tagging may be off, or "
                        "the statement text BigQuery keeps does not start with the tag."
                    ),
                    **base,
                )
            )
        elif len(found) > 1:
            rows.append(
                QueryRow(
                    status="duplicate_tag",
                    detail=(
                        f"{len(found)} BigQuery jobs carry this id, so none can be trusted as "
                        "the match."
                    ),
                    **base,
                )
            )
        else:
            rows.append(_matched(event, found[0], base, tib_usd, tolerance_seconds))
    for tag, items in by_tag.items():
        if tag in seen and (not engine_ids or str(seen[tag].resource_id) in engine_ids):
            continue
        for item in items:
            rows.append(
                QueryRow(
                    status="bigquery_only",
                    semoss_query_id=item.semoss_query_id,
                    job_id=item.job_id,
                    project=item.project,
                    bigquery_started_at=item.created_at,
                    bigquery_duration_ms=item.elapsed_ms,
                    bigquery_state=item.state,
                    detail=(
                        "SEMOSS has this query, but its database is not listed as BigQuery."
                        if tag in seen
                        else "Labelled by SEMOSS, but no SEMOSS row with this id was synced for "
                        "these dates. Sync database queries first, or the row is outside them."
                    ),
                )
            )
    floor = datetime.min.replace(tzinfo=UTC)
    rows.sort(
        key=lambda r: (
            PROBLEM_FIRST[r.status],
            r.semoss_started_at or r.bigquery_started_at or floor,
        )
    )
    summary: dict[str, int] = defaultdict(int)
    for row in rows:
        summary[row.status] += 1
    out_notes.append(
        "Bytes per query are the bytes BigQuery billed for that job (rounded up to a megabyte, "
        "10 MB minimum per table), not an estimate. Dollars are those bytes at the price per "
        "TiB you set, before the monthly free TiB. Queries in a reservation are billed by "
        "capacity and show no dollars."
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
    job: BigQueryJob,
    base: dict[str, Any],
    tib_usd: Decimal | None,
    tolerance_seconds: int,
) -> QueryRow:
    gap = Decimal(str((job.created_at - event.occurred_at).total_seconds()))
    problems: list[str] = []
    if abs(gap) > tolerance_seconds:
        problems.append(f"started {abs(gap):.0f} s apart (more than {tolerance_seconds} s)")
    finished = job.state == "done"
    if event.failed is not None and finished:
        if event.failed and not job.failed:
            problems.append("SEMOSS says it failed but BigQuery finished it")
        elif job.failed and not event.failed:
            problems.append("BigQuery says it failed but SEMOSS recorded success")
    detail = "The ids agree" + ("; " + "; ".join(problems) if problems else ".")
    billing: Literal["on_demand", "reservation"] = "reservation" if job.reservation else "on_demand"
    amount: Decimal | None = None
    if job.reservation:
        detail += " It ran in a reservation, which is billed by capacity, so it has no price."
    elif not finished:
        detail += " It had not finished when read, so its bytes are not final."
    elif job.bytes_billed is None:
        detail += " BigQuery recorded no billed bytes for it."
    else:
        if job.cache_hit:
            detail += " It was answered from the cache, which is free."
        if tib_usd is not None:
            amount = price_bytes(job.bytes_billed, tib_usd)
    return QueryRow(
        status="differs" if problems else "matched",
        job_id=job.job_id,
        project=job.project,
        bigquery_started_at=job.created_at,
        bigquery_duration_ms=job.elapsed_ms,
        bigquery_state=job.state,
        start_gap_seconds=gap,
        bytes_billed=job.bytes_billed,
        billing=billing,
        amount_usd=amount,
        detail=detail,
        **base,
    )
