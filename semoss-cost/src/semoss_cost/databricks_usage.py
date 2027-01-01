"""Databricks usage at list price, read from the account's own billing system tables.

Databricks bills compute in DBUs (Databricks units) at the account level. SEMOSS never sees
them, so this adapter asks Databricks: it runs one read-only query against
``system.billing.usage`` joined to ``system.billing.list_prices`` through the SQL Statement
Execution API, on a SQL warehouse, with a token the operator provides.

What comes back is a **usage estimate at list price**: DBUs consumed times the published
list rate in force when they were used. It is not the invoice. Negotiated discounts,
commitments, promotions and the cloud provider's own charges for the virtual machines and
storage underneath are not in it. A row with no matching list price, or an ambiguous one,
is unavailable, never zero.

No IO happens at import time. The token is a secret: it is held as a ``SecretStr``, sent only
as a bearer header to the configured host, never followed through a redirect, and never put in
an error message.
"""

import os
import re
import time
from collections import defaultdict
from collections.abc import Callable, Mapping
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import urlsplit

import httpx
from pydantic import Field, SecretStr

from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

STATEMENTS = "/api/2.0/sql/statements"
WAIT = "30s"
POLL_SECONDS = 2.0
MAX_WAIT_SECONDS = 300.0
MAX_ROWS = 20_000
MAX_CHUNKS = 50
REQUEST_TIMEOUT_SECONDS = 60.0
_ID = re.compile(r"^[A-Za-z0-9_-]{4,64}$")
_DIGITS = re.compile(r"^[0-9]{1,20}$")

# The columns selected below, in order. Every value arrives as text (or null).
COLUMNS = (
    "usage_date",
    "workspace_id",
    "sku_name",
    "product",
    "warehouse_id",
    "endpoint_name",
    "usage_unit",
    "quantity",
    "amount",
    "usage_rows",
    "joined_rows",
    "unpriced_rows",
    "currency_low",
    "currency_high",
)

USAGE_SQL = """
SELECT
  CAST(u.usage_date AS STRING) AS usage_date,
  CAST(u.workspace_id AS STRING) AS workspace_id,
  u.sku_name AS sku_name,
  COALESCE(u.billing_origin_product, 'UNKNOWN') AS product,
  u.usage_metadata.warehouse_id AS warehouse_id,
  u.usage_metadata.endpoint_name AS endpoint_name,
  u.usage_unit AS usage_unit,
  CAST(SUM(u.usage_quantity) AS STRING) AS quantity,
  CAST(SUM(u.usage_quantity * p.pricing.default) AS STRING) AS amount,
  CAST(COUNT(DISTINCT u.record_id) AS STRING) AS usage_rows,
  CAST(COUNT(*) AS STRING) AS joined_rows,
  CAST(COUNT_IF(p.pricing.default IS NULL) AS STRING) AS unpriced_rows,
  MIN(p.currency_code) AS currency_low,
  MAX(p.currency_code) AS currency_high
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name
  AND u.cloud = p.cloud
  AND u.usage_end_time >= p.price_start_time
  AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
WHERE u.usage_date >= :window_start AND u.usage_date < :window_end{workspaces}
GROUP BY 1, 2, 3, 4, 5, 6, 7
ORDER BY 1, 2, 3, 4
"""


class DatabricksError(Exception):
    """A failure that is safe to show: it never carries the token or a response body."""


class DatabricksSettings(Model):
    enabled: bool = False
    host: str | None = None
    warehouse_id: Annotated[str, Field(pattern=_ID.pattern)] | None = None
    token: SecretStr | None = Field(default=None, repr=False, exclude=True)
    # Optional: only these workspaces. Empty means the whole account the token can see.
    workspace_ids: list[Annotated[str, Field(pattern=_DIGITS.pattern)]] = Field(
        default_factory=list, max_length=200
    )
    # Optional: SEMOSS database ids that point at Databricks, so SEMOSS queries that left no
    # tagged Databricks statement can be found.
    engine_ids: list[Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")]] = Field(
        default_factory=list, max_length=500
    )
    ca_file: Path | None = Field(default=None, exclude=True)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "DatabricksSettings":
        values = os.environ if env is None else env
        flag = values.get("SEMOSS_COST_DATABRICKS_ENABLED", "false")
        if flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_DATABRICKS_ENABLED must be true or false")
        if flag == "false":
            return cls()
        token = values.get("SEMOSS_COST_DATABRICKS_TOKEN", "").strip()
        token_file = values.get("SEMOSS_COST_DATABRICKS_TOKEN_FILE")
        if token and token_file:
            raise ValueError("Set only one of SEMOSS_COST_DATABRICKS_TOKEN and _TOKEN_FILE")
        if token_file:
            token = Path(token_file).read_text(encoding="utf-8").strip()
        if not token:
            raise ValueError(
                "Set SEMOSS_COST_DATABRICKS_TOKEN or SEMOSS_COST_DATABRICKS_TOKEN_FILE "
                "to use Databricks usage"
            )
        host = values.get("SEMOSS_COST_DATABRICKS_HOST", "").strip()
        warehouse = values.get("SEMOSS_COST_DATABRICKS_WAREHOUSE_ID", "").strip()
        if not host or not warehouse:
            raise ValueError(
                "Set SEMOSS_COST_DATABRICKS_HOST and SEMOSS_COST_DATABRICKS_WAREHOUSE_ID"
            )
        return cls(
            enabled=True,
            host=host,
            warehouse_id=warehouse,
            token=SecretStr(token),
            workspace_ids=[
                item.strip()
                for item in values.get("SEMOSS_COST_DATABRICKS_WORKSPACE_IDS", "").split(",")
                if item.strip()
            ],
            engine_ids=[
                item.strip()
                for item in values.get("SEMOSS_COST_DATABRICKS_ENGINE_IDS", "").split(",")
                if item.strip()
            ],
            ca_file=Path(values["SEMOSS_COST_DATABRICKS_CA"])
            if values.get("SEMOSS_COST_DATABRICKS_CA")
            else None,
        )

    def model_post_init(self, __context: object) -> None:
        if not self.enabled:
            return
        if not (self.host and self.warehouse_id and self.token):
            raise ValueError("Databricks needs a host, a warehouse id and a token")
        parsed = urlsplit(self.host)
        if (
            parsed.scheme not in ("https", "http")
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path not in ("", "/")
            or parsed.query
            or parsed.fragment
            or any(ord(c) <= 32 for c in self.host)
            or (parsed.scheme == "http" and parsed.hostname not in ("127.0.0.1", "::1"))
        ):
            raise ValueError(
                "SEMOSS_COST_DATABRICKS_HOST must be an HTTPS workspace URL "
                "(or literal loopback HTTP) with no path or credentials"
            )

    @property
    def base_url(self) -> str:
        assert self.host is not None
        return self.host.rstrip("/")


class DatabricksDayLine(Model):
    day: date
    workspace_id: str
    sku_name: str = Field(max_length=256)
    # What Databricks says the usage belongs to: SQL, JOBS, MODEL_SERVING, ...
    product: str = Field(max_length=128)
    warehouse_id: str | None = Field(default=None, max_length=128)
    endpoint_name: str | None = Field(default=None, max_length=256)
    # Net of any corrections Databricks posted, so it can in principle be small or negative.
    quantity: Annotated[Decimal, Field(allow_inf_nan=False)]
    unit: str = Field(max_length=64)
    amount_usd: Annotated[Decimal, Field(allow_inf_nan=False)] | None = None
    unit_usd: Annotated[Decimal, Field(allow_inf_nan=False)] | None = None
    formula: str = Field(max_length=1024)
    note: str | None = Field(default=None, max_length=512)

    @property
    def key(self) -> tuple[str, str, str, str, str, str]:
        return (
            self.day.isoformat(),
            self.workspace_id,
            self.sku_name,
            self.product,
            self.warehouse_id or "",
            self.endpoint_name or "",
        )


class DatabricksCollection(Model):
    lines: list[DatabricksDayLine] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


Sleep = Callable[[float], None]
Clock = Callable[[], float]


class SqlStatementClient:
    """Run one read-only statement on a SQL warehouse and return its rows as text."""

    def __init__(
        self,
        settings: DatabricksSettings,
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
            headers={"Authorization": f"Bearer {settings.token.get_secret_value()}"},
            timeout=REQUEST_TIMEOUT_SECONDS,
            follow_redirects=False,  # never forward the token to wherever a redirect points
            transport=transport,
            verify=_verify(settings.ca_file) if transport is None else True,
        )

    def close(self) -> None:
        self.client.close()

    def call(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        try:
            response = self.client.request(method, path, json=body)
        except httpx.HTTPError as exc:
            raise DatabricksError(
                f"Could not reach Databricks ({type(exc).__name__}). Check the host and network."
            ) from None
        if response.is_redirect:
            raise DatabricksError(
                "Databricks answered with a redirect, which is not followed. "
                "Check SEMOSS_COST_DATABRICKS_HOST."
            )
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if response.status_code >= 400:
            code = payload.get("error_code") if isinstance(payload, dict) else None
            hint = (
                " Check that the token is valid, can use the warehouse, and can read "
                "system.billing."
                if response.status_code in (401, 403)
                else ""
            )
            raise DatabricksError(
                f"Databricks refused the request: HTTP {response.status_code}"
                f"{f' ({code})' if isinstance(code, str) and _ID.match(code) else ''}.{hint}"
            )
        if not isinstance(payload, dict):
            raise DatabricksError("Databricks sent an answer this add-on cannot read.")
        return payload

    def query(self, statement: str, parameters: list[dict[str, str]]) -> list[list[str | None]]:
        assert self.settings.warehouse_id is not None
        deadline = self.clock() + MAX_WAIT_SECONDS
        answer = self.call(
            "POST",
            STATEMENTS,
            {
                "warehouse_id": self.settings.warehouse_id,
                "statement": statement,
                "parameters": parameters,
                "wait_timeout": WAIT,
                "on_wait_timeout": "CONTINUE",
                "disposition": "INLINE",
                "format": "JSON_ARRAY",
                "row_limit": MAX_ROWS + 1,
            },
        )
        statement_id = answer.get("statement_id")
        if not isinstance(statement_id, str) or not _ID.match(statement_id):
            raise DatabricksError("Databricks did not name the statement it started.")
        while state_of(answer) in ("PENDING", "RUNNING"):
            if self.clock() >= deadline:
                self.cancel(statement_id)
                raise DatabricksError(
                    f"The billing query did not finish within {int(MAX_WAIT_SECONDS)} seconds "
                    "and was cancelled. Try a shorter window or a larger warehouse."
                )
            self.sleep(POLL_SECONDS)
            answer = self.call("GET", f"{STATEMENTS}/{statement_id}")
        state = state_of(answer)
        if state != "SUCCEEDED":
            error = answer.get("status", {}).get("error", {})
            code = error.get("error_code") if isinstance(error, dict) else None
            raise DatabricksError(
                f"The billing query ended as {state or 'unknown'}"
                f"{f' ({code})' if isinstance(code, str) and _ID.match(code) else ''}. "
                "Check that the token can read system.billing and use the warehouse."
            )
        if (answer.get("manifest") or {}).get("truncated"):
            raise DatabricksError(
                f"The billing query returned more than {MAX_ROWS} rows; nothing was kept. "
                "Use a shorter window or limit the workspaces."
            )
        rows: list[list[str | None]] = []
        result = answer.get("result") or {}
        for _ in range(MAX_CHUNKS):
            rows.extend(result.get("data_array") or [])
            if len(rows) > MAX_ROWS:
                raise DatabricksError(f"The billing query returned more than {MAX_ROWS} rows.")
            following = result.get("next_chunk_index")
            if following is None:
                return rows
            if not isinstance(following, int) or following < 0:
                raise DatabricksError("Databricks sent a chunk number this add-on cannot read.")
            result = self.call("GET", f"{STATEMENTS}/{statement_id}/result/chunks/{following}")
        raise DatabricksError("The billing result came in more chunks than expected.")

    def cancel(self, statement_id: str) -> None:
        try:
            self.client.post(f"{STATEMENTS}/{statement_id}/cancel")
        except httpx.HTTPError:
            pass  # best effort: the statement times out on its own


def state_of(answer: Mapping[str, Any]) -> str | None:
    status = answer.get("status")
    state = status.get("state") if isinstance(status, dict) else None
    return state if isinstance(state, str) else None


def _verify(ca_file: Path | None) -> Any:
    from semoss_cost.semoss_connector import tls_verification

    return tls_verification(ca_file)


def usage_statement(settings: DatabricksSettings) -> str:
    workspaces = (
        f"\n  AND u.workspace_id IN ({', '.join(settings.workspace_ids)})"
        if settings.workspace_ids
        else ""
    )
    return USAGE_SQL.format(workspaces=workspaces)


def _decimal(value: str | None) -> Decimal | None:
    if value is None:
        return None
    try:
        number = Decimal(value)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def parse_rows(rows: list[list[str | None]]) -> tuple[list[DatabricksDayLine], list[str]]:
    """Turn result rows into day lines. A row that cannot be read is reported, never guessed."""
    lines: list[DatabricksDayLine] = []
    notes: list[str] = []
    unreadable = 0
    ambiguous = foreign_currency = unpriced = 0
    for row in rows:
        if len(row) != len(COLUMNS):
            unreadable += 1
            continue
        cell = dict(zip(COLUMNS, row, strict=True))
        quantity = _decimal(cell["quantity"])
        try:
            day = date.fromisoformat(cell["usage_date"] or "")
        except ValueError:
            day = None
        if quantity is None or day is None or not cell["sku_name"] or not cell["workspace_id"]:
            unreadable += 1
            continue
        amount = _decimal(cell["amount"])
        problem: str | None = None
        if _decimal(cell["unpriced_rows"]) != 0 or amount is None:
            problem, unpriced = "no list price matched part of this usage", unpriced + 1
        elif cell["usage_rows"] != cell["joined_rows"]:
            problem, ambiguous = "more than one list price matched the same usage", ambiguous + 1
        elif cell["currency_low"] != "USD" or cell["currency_high"] != "USD":
            problem, foreign_currency = "the list price is not in USD", foreign_currency + 1
        priced = amount if problem is None else None
        unit = cell["usage_unit"] or "DBU"
        lines.append(
            DatabricksDayLine(
                day=day,
                workspace_id=cell["workspace_id"],
                sku_name=cell["sku_name"],
                product=cell["product"] or "UNKNOWN",
                warehouse_id=cell["warehouse_id"],
                endpoint_name=cell["endpoint_name"],
                quantity=quantity,
                unit=unit,
                amount_usd=priced,
                unit_usd=(priced / quantity if priced is not None and quantity != 0 else None),
                formula=f"{quantity.normalize():f} {unit} x the list price in force when used",
                note=problem and f"Unavailable: {problem}.",
            )
        )
    if unreadable:
        notes.append(f"{unreadable} result rows could not be read and were left out.")
    if unpriced:
        notes.append(f"{unpriced} usage lines had no matching list price and are unavailable.")
    if ambiguous:
        notes.append(f"{ambiguous} usage lines matched several list prices and are unavailable.")
    if foreign_currency:
        notes.append(f"{foreign_currency} usage lines are not priced in USD and are unavailable.")
    return lines, notes


class DatabricksCollector:
    def __init__(self, settings: DatabricksSettings, client: SqlStatementClient) -> None:
        self.settings = settings
        self.client = client

    def collect(self, window: SyncWindow) -> DatabricksCollection:
        rows = self.client.query(
            usage_statement(self.settings),
            [
                {"name": "window_start", "value": window.start.isoformat(), "type": "DATE"},
                {"name": "window_end", "value": window.end.isoformat(), "type": "DATE"},
            ],
        )
        lines, notes = parse_rows(rows)
        if not lines:
            notes.append(
                "Databricks returned no usage for these dates. Check the token can see the "
                "account's billing data, or that the workspace filter is right."
            )
        notes.append(
            "Databricks posts billing data hours after the fact and can correct it later, so "
            "sync a recent day again to refresh it."
        )
        return DatabricksCollection(lines=lines, notes=notes)


def totals_by_product(
    lines: list[DatabricksDayLine],
) -> dict[str, tuple[Decimal, Decimal, int]]:
    """Per product: known USD, DBU quantity, and how many lines had no price (left out)."""
    known: dict[str, Decimal] = defaultdict(Decimal)
    quantity: dict[str, Decimal] = defaultdict(Decimal)
    unpriced: dict[str, int] = defaultdict(int)
    for line in lines:
        quantity[line.product] += line.quantity
        if line.amount_usd is None:
            unpriced[line.product] += 1
        else:
            known[line.product] += line.amount_usd
    return {
        product: (known[product], quantity[product], unpriced[product])
        for product in sorted(set(quantity))
    }
