import hashlib
import hmac
import json
import logging
import os
import secrets
import threading
import time
from collections.abc import (
    AsyncIterator,
    Callable,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal, Self
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from pydantic import Field, model_validator
from starlette.middleware.base import RequestResponseEndpoint
from starlette.middleware.trustedhost import TrustedHostMiddleware

from semoss_cost.alert_delivery import (
    NOTIFY_KINDS,
    AlertItem,
    AlertMessage,
    AlertNotifier,
    AlertSettings,
    Channel,
    SmtpConnect,
    build_message,
    connect_smtp,
    delivery_key,
    due,
    probe_message,
)
from semoss_cost.allocation import ExtraPool, allocate
from semoss_cost.api import create_app
from semoss_cost.athena_usage import AthenaReader
from semoss_cost.athena_usage import compare_queries as compare_athena_queries
from semoss_cost.autosync import MAX_LOOKBACK_DAYS, covered_days, plan_catchup
from semoss_cost.aws_prices import IndexedCatalog, PriceCatalog
from semoss_cost.aws_provider import AwsProvider
from semoss_cost.aws_usage import AwsSettings
from semoss_cost.aws_usage import Session as AwsSession
from semoss_cost.azure_provider import AzureProvider
from semoss_cost.azure_usage import ArmClient, AzureSettings
from semoss_cost.bedrock_calls import (
    MAX_TOLERANCE_SECONDS,
    InvocationLogError,
    InvocationLogReader,
    compare_calls,
)
from semoss_cost.bedrock_reconcile import reconcile
from semoss_cost.bigquery_usage import (
    BigQueryCollector,
    BigQueryError,
    BigQuerySettings,
    QueryClient,
    totals_by_project,
)
from semoss_cost.bigquery_usage import compare_queries as compare_bigquery_queries
from semoss_cost.budgets import BudgetAlert, Driver, evaluate_budgets
from semoss_cost.cloud import (
    CLOUD_LABELS,
    CloudId,
    CloudProvider,
    CloudSyncRefused,
    cap_notes,
    days_in,
    estimate_pools,
    money,
    totals_by_service,
)
from semoss_cost.costing import (
    Budget,
    ControlSettings,
    CostAccumulator,
    CostedEvent,
    CostEvent,
    CostSummary,
    Kind,
    RepriceMode,
    RepriceResult,
    Scope,
    StoredControls,
    model_events,
    utc_now,
)
from semoss_cost.databricks_history import (
    HistoryReader,
    compare_queries,
    warehouse_day_costs,
)
from semoss_cost.databricks_usage import (
    DatabricksCollector,
    DatabricksError,
    DatabricksSettings,
    SqlStatementClient,
    totals_by_product,
)
from semoss_cost.days import local_day
from semoss_cost.embedding import (
    base_path,
    content_security_policy,
    frame_ancestors,
    through_proxy,
)
from semoss_cost.function_usage import (
    LABELS as FUNCTION_LABELS,
)
from semoss_cost.function_usage import (
    FunctionConnector,
    PriceLookup,
    collect_function_usage,
    collect_notes,
)
from semoss_cost.gcp_api import ApiClient as GcpClient
from semoss_cost.gcp_provider import GcpProvider
from semoss_cost.gcp_usage import GcpSettings
from semoss_cost.ledger import ImportConflict, MissingEntity
from semoss_cost.line_page import LinesRequest, page_lines
from semoss_cost.malloc_tuning import arenas_from_env, checked_arenas, tune_malloc
from semoss_cost.model_comparison import ModelComparison, compare_models
from semoss_cost.models import Identifier, Model
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.platform_access import ApplicationGrant, MemberPage
from semoss_cost.platform_client import PlatformClient, PlatformPrincipal, PlatformSettings
from semoss_cost.platform_sessions import Session, Sessions
from semoss_cost.provider_reconcile import reconcile_provider
from semoss_cost.provider_usage import (
    COST_NOTES,
    MODEL_PROVIDERS,
    PROVIDERS,
    Provider,
    ProviderClient,
    ProviderCollector,
    ProviderError,
    ProviderSettings,
)
from semoss_cost.provider_usage import (
    LABELS as PROVIDER_LABELS,
)
from semoss_cost.query_usage import QueryConnector
from semoss_cost.read_budget import (
    BUDGET_EVENT_BYTES,
    EVENT_LIST_BYTES,
    NATIVE_ROW_BYTES,
    ReadBudget,
    ReadBudgetBusy,
    read_pool_bytes,
)
from semoss_cost.reports import (
    GROUP_LABELS,
    METRIC_LABELS,
    CustomReport,
    ReportDefinition,
    StoredReportView,
    Visibility,
    build_report,
)
from semoss_cost.semoss_connector import ConnectorError, SemossConnector, validate_sync_window
from semoss_cost.semoss_usage import NativeUsageRow, SemossIdentity, SourceID, SyncWindow
from semoss_cost.series_forecast import (
    BASIS_TEXT,
    MAX_HISTORY_DAYS,
    SeriesBasis,
    SeriesForecastRequest,
    SeriesResult,
    add_events,
    bigquery_day_series,
    cloud_day_series,
    count_waiting_for_reprice,
    databricks_day_series,
    fill_covered_days,
    forecast_series,
    function_day_series,
    mark_priced_part,
    provider_day_series,
    snowflake_day_series,
)
from semoss_cost.setup_guide import (
    CloudFacts,
    SemossFacts,
    SetupFacts,
    SetupReport,
    build_setup,
)
from semoss_cost.snowflake_usage import (
    SnowflakeCollector,
    SnowflakeError,
    SnowflakeSettings,
    SqlApiClient,
    totals_by_warehouse,
)
from semoss_cost.snowflake_usage import compare_queries as compare_snowflake_queries
from semoss_cost.workload_forecast import WorkloadPlan, backtest, project_workload
from semoss_cost.workspace import (
    build_overview,
    commitment_summary,
    governance_checks,
    summarize_budget,
)

logger = logging.getLogger("semoss_cost")
SOURCE = "local"
AccessScope = Literal["personal", "shared"]
NOT_SIGNED_IN = (
    "Sign in to SEMOSS in this browser. If you are already signed in, this page is not "
    "receiving SEMOSS's session cookie: it must be served from the same address as SEMOSS, and "
    "SEMOSS_COST_PLATFORM_COOKIE_NAME must name the cookie your SEMOSS sets (often monolith or "
    "JSESSIONID)."
)
STATIC = Path(__file__).with_name("static")


def not_enabled(what: str, setting: str, verb: str = "is") -> str:
    """Say what is off and the one setting that turns it on, so a 404 is not a dead end."""
    return (
        f"{what} {verb} not enabled. Set {setting}=true and restart the add-on; Integrations, "
        "Setup and access lists what it needs."
    )


NO_CLOUD_ENABLED = (
    "No cloud estimates are enabled. Set SEMOSS_COST_AWS_ENABLED=true, "
    "SEMOSS_COST_AZURE_ENABLED=true or SEMOSS_COST_GCP_ENABLED=true (with its regions, "
    "subscriptions or projects) and restart the add-on; Integrations, Setup and access lists "
    "what each needs."
)


class SyncRequest(Model):
    window: SyncWindow
    include_open_day: bool = False


class RepriceRequest(Model):
    window: SyncWindow
    kind: Kind | None = None
    mode: RepriceMode = "unpriced"
    # Nothing is written unless this is true, and then only if the saved rates are still the
    # version the person looked at.
    apply: bool = False
    controls_version: Annotated[int, Field(ge=0, strict=True)] | None = None

    @model_validator(mode="after")
    def applied_against_a_version(self) -> Self:
        if self.apply and self.controls_version is None:
            raise ValueError("controls_version is required to apply: preview first")
        return self


class QueryCompareRequest(Model):
    window: SyncWindow
    tolerance_seconds: Annotated[int, Field(ge=1, le=3600)] = 120


class ReconcileRequest(Model):
    window: SyncWindow
    tolerance_percent: Decimal = Field(default=Decimal(5), ge=0, le=100, allow_inf_nan=False)


class ProviderSyncRequest(Model):
    provider: Provider
    window: SyncWindow
    include_open_day: bool = False


class ProviderLinesRequest(LinesRequest):
    provider: Provider


class ProviderReconcileRequest(Model):
    provider: Literal["openai", "anthropic"]
    window: SyncWindow
    tolerance_percent: Decimal = Field(default=Decimal(5), ge=0, le=100, allow_inf_nan=False)


class CallCompareRequest(Model):
    window: SyncWindow
    tolerance_seconds: int = Field(default=120, ge=1, le=MAX_TOLERANCE_SECONDS)


Issue = Literal["unpriced", "failed", "unassigned_application"]


def has_issue(row: CostedEvent, issue: Issue) -> bool:
    if issue == "unpriced":
        return row.valuation.amount_usd is None
    if issue == "failed":
        return row.event.failed is True
    return row.event.application_id is None


class OwnedSummaryQuery(Model):
    """The query string of the owner summary: the window and its two optional bounds.

    One model, not a window plus loose parameters: FastAPI reads a model declared with
    ``Query()`` as the whole query string, so a separate ``limit`` would be refused as extra."""

    start: date
    end: date
    limit: Annotated[int, Field(ge=1, le=200, strict=False)] = 50
    resources_per_application: Annotated[int, Field(ge=1, le=50, strict=False)] = 10

    @model_validator(mode="after")
    def reads_a_valid_window(self) -> Self:
        SyncWindow(start=self.start, end=self.end)  # 1-31 days, end exclusive, or it is refused
        return self

    @property
    def window(self) -> SyncWindow:
        return SyncWindow(start=self.start, end=self.end)


class ApplicationUsageQuery(Model):
    window: SyncWindow
    kind: Kind | None = "model"
    limit: Annotated[int, Field(ge=1, le=500, strict=True)] = 100
    users_per_application: Annotated[int, Field(ge=1, le=500, strict=True)] = 50


class UsageQuery(Model):
    window: SyncWindow
    filter: Scope = Field(default_factory=Scope)
    kind: Kind | None = None
    issue: Issue | None = None
    group_by: Literal["user", "application", "resource", "day", "kind"] = "resource"
    limit: Annotated[int, Field(ge=1, le=500, strict=True)] = 100
    offset: Annotated[int, Field(ge=0, le=1_000_000, strict=True)] = 0


@dataclass
class Access:
    token: str
    session: Session
    principal: PlatformPrincipal


def is_cost_enabled() -> bool:
    flag = os.environ.get("SEMOSS_COST_ENABLED", "false").strip().lower()
    if flag not in {"true", "false"}:
        raise ValueError("SEMOSS_COST_ENABLED must be true or false")
    return flag == "true"


def autosync_days_from_env() -> int:
    raw = os.environ.get("SEMOSS_COST_AUTOSYNC_DAYS", "0").strip()
    if not raw.isdecimal() or not 0 <= int(raw) <= MAX_LOOKBACK_DAYS:
        raise ValueError(f"SEMOSS_COST_AUTOSYNC_DAYS must be 0-{MAX_LOOKBACK_DAYS}")
    return int(raw)


MAX_HEAVY_READS = 64
# Application x user combinations one by-application report keeps in memory (about 1 KB each).
MAX_APPLICATION_USER_PAIRS = 100_000
# Distinct resources one owned application keeps in memory while a summary is built.
MAX_OWNED_RESOURCES = 2_000
HEAVY_READ_WAIT_SECONDS = 10.0
BACKGROUND_WAIT_SECONDS = 120.0


def heavy_reads_from_env() -> int:
    raw = os.environ.get("SEMOSS_COST_MAX_HEAVY_READS", "4").strip()
    if not raw.isdecimal() or not 1 <= int(raw) <= MAX_HEAVY_READS:
        raise ValueError(f"SEMOSS_COST_MAX_HEAVY_READS must be 1-{MAX_HEAVY_READS}")
    return int(raw)


def start_thread(job: Callable[[], None]) -> None:
    threading.Thread(target=job, name="semoss-cost-background", daemon=True).start()


def create_platform_app(
    *,
    autosync_days: int | None = None,
    max_heavy_reads: int | None = None,
    read_memory_mb: int | None = None,
    malloc_arenas: int | None = None,
    malloc_libc: object | None = None,
    embed_origins: tuple[str, ...] | None = None,
    url_prefix: str | None = None,
    spawn: Callable[[Callable[[], None]], None] = start_thread,
    enabled: bool | None = None,
    database_path: Path | None = None,
    settings: PlatformSettings | None = None,
    transport: httpx.BaseTransport | None = None,
    now: Callable[[], datetime] = utc_now,
    aws: AwsSettings | None = None,
    aws_session: AwsSession | None = None,
    azure: AzureSettings | None = None,
    azure_client: ArmClient | None = None,
    azure_price_client: httpx.Client | None = None,
    gcp: GcpSettings | None = None,
    gcp_client: GcpClient | None = None,
    databricks: DatabricksSettings | None = None,
    databricks_transport: httpx.BaseTransport | None = None,
    snowflake: SnowflakeSettings | None = None,
    snowflake_transport: httpx.BaseTransport | None = None,
    bigquery: BigQuerySettings | None = None,
    bigquery_transport: httpx.BaseTransport | None = None,
    bigquery_adc: Callable[[], str] | None = None,
    providers: Mapping[str, ProviderSettings] | None = None,
    provider_transport: httpx.BaseTransport | None = None,
    alert_settings: AlertSettings | None = None,
    alert_transport: httpx.BaseTransport | None = None,
    alert_smtp: SmtpConnect = connect_smtp,
    cloud_providers: Sequence[CloudProvider] = (),
) -> FastAPI:
    if enabled is None:
        enabled = is_cost_enabled()
    if not enabled:
        disabled = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

        @disabled.get("/health")
        def disabled_health() -> dict[str, str | bool]:
            return {"status": "ok", "cost_enabled": False}

        return disabled
    if settings is None:
        # Settings come from the environment: say every problem at once, in plain words.
        from semoss_cost.preflight import require_valid_environment

        require_valid_environment()
    config = settings or PlatformSettings.from_env()
    lookback = autosync_days_from_env() if autosync_days is None else autosync_days
    if not 0 <= lookback <= MAX_LOOKBACK_DAYS:
        raise ValueError(f"autosync_days must be 0-{MAX_LOOKBACK_DAYS}")
    path = database_path or Path(os.environ.get("SEMOSS_COST_DB", "data/platform.db"))
    app = create_app(
        database_path=path,
        api_token=secrets.token_urlsafe(32),
        semoss_sources={},
        interactive_docs=False,
    )
    app.title = "SEMOSS Cost | Connected control center"
    ledger = OperationsLedger(path)
    # Reports count days in the SEMOSS timezone (the one the ledger is bound to).
    day_zone = ZoneInfo(config.timezone)
    aws_config = AwsSettings.from_env() if aws is None else aws
    # every cloud the add-on can read, by id; each one answers the same questions
    clouds: dict[CloudId, CloudProvider] = {
        "aws": AwsProvider(aws_config, ledger, aws_session),
        "azure": AzureProvider(
            AzureSettings.from_env() if azure is None else azure,
            ledger,
            azure_client,
            azure_price_client,
        ),
        "gcp": GcpProvider(GcpSettings.from_env() if gcp is None else gcp, ledger, gcp_client),
    }
    for added in cloud_providers:  # another cloud, supplied by whoever builds the app
        clouds[added.id] = added
    databricks_config = DatabricksSettings.from_env() if databricks is None else databricks
    snowflake_config = SnowflakeSettings.from_env() if snowflake is None else snowflake
    bigquery_config = BigQuerySettings.from_env() if bigquery is None else bigquery
    provider_config: dict[Provider, ProviderSettings] = {
        name: (providers or {}).get(name) or ProviderSettings.from_env(name) for name in PROVIDERS
    }
    notifier = AlertNotifier(
        AlertSettings.from_env() if alert_settings is None else alert_settings,
        transport=alert_transport,
        smtp=alert_smtp,
    )
    notify_lock = threading.Lock()
    heavy_limit = heavy_reads_from_env() if max_heavy_reads is None else max_heavy_reads
    if not 1 <= heavy_limit <= MAX_HEAVY_READS:
        raise ValueError(f"max_heavy_reads must be 1-{MAX_HEAVY_READS}")
    heavy_slots = threading.BoundedSemaphore(heavy_limit)
    read_pool = ReadBudget(read_pool_bytes(read_memory_mb))
    embed_from = frame_ancestors() if embed_origins is None else embed_origins
    prefix = base_path() if url_prefix is None else base_path(url_prefix)
    arena_cap, trimmer = tune_malloc(
        arenas_from_env() if malloc_arenas is None else checked_arenas(malloc_arenas),
        malloc_libc,
    )

    @contextmanager
    def heavy_read(estimate: int = 0, wait: float | None = None) -> Iterator[None]:
        """Cap large reads two ways: how many run at once, and how much memory they may
        reserve between them (`estimate` bytes, from a quick row count).

        A request that cannot get a slot and its memory within `wait` seconds is turned
        away with a retry-later answer rather than risking the whole service."""
        seconds = HEAVY_READ_WAIT_SECONDS if wait is None else wait
        deadline = time.monotonic() + seconds
        turned_away = HTTPException(
            status_code=503,
            detail="Too many large reports are running; try again in a few seconds",
            headers={"Retry-After": "5"},
        )
        if not heavy_slots.acquire(timeout=seconds):
            raise turned_away
        reserved = 0
        try:
            if estimate > 0:
                reserved = read_pool.acquire(estimate, max(0.0, deadline - time.monotonic()))
        except ReadBudgetBusy:
            heavy_slots.release()
            raise turned_away from None
        try:
            yield
        finally:
            read_pool.release(reserved)
            heavy_slots.release()
            if estimate > 0 and trimmer is not None:
                trimmer.request()  # shortly, once the request has let go of its rows

    def events_bytes(window: SyncWindow, per_event: int, scope: Scope | None = None) -> int:
        return ledger.count_cost_events(SOURCE, window, scope) * per_event

    def native_bytes(window: SyncWindow, identity: SemossIdentity | None) -> int:
        return ledger.count_semoss_usage(SOURCE, window, identity) * NATIVE_ROW_BYTES

    def budgets_bytes(budgets: Iterable[Budget]) -> int:
        """Budgets are read one after another, so the biggest one sets the need."""
        return max((events_bytes(item.window, BUDGET_EVENT_BYTES) for item in budgets), default=0)

    sessions = Sessions(now)
    parent_lifespan = app.router.lifespan_context
    csrf_key = secrets.token_bytes(32)
    host = urlsplit(config.public_url).hostname
    assert host is not None
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=[host])

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        async with parent_lifespan(application):
            ledger.initialize()
            for provider in clouds.values():
                provider.load_prices()
            try:
                yield
            finally:
                sessions.close()

    app.router.lifespan_context = lifespan

    @app.middleware("http")
    async def private_responses(request: Request, call_next: RequestResponseEndpoint) -> Response:
        if request.method not in ("GET", "HEAD", "OPTIONS"):
            origin = request.headers.get("origin")
            if origin is not None and origin != config.public_url:
                return JSONResponse(
                    status_code=403, content={"detail": "Same-origin requests required"}
                )
        response = await call_next(request)
        if response.status_code == 401 and request.url.path in {
            "/admin",
            "/my-costs",
            "/native-reports",
        }:
            response = RedirectResponse(f"{prefix}/", status_code=303)
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["Vary"] = "Cookie"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Content-Security-Policy"] = content_security_policy(
            request.url.path, embed_from
        )
        return response

    @app.exception_handler(RequestValidationError)
    async def invalid_input(request: Request, error: RequestValidationError) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content={
                "detail": [
                    {"loc": list(item["loc"]), "msg": item["msg"], "type": item["type"]}
                    for item in error.errors()
                ],
            },
        )

    def csrf_for(digest: str) -> str:
        """The token a page must send with a change. It is derived from the SEMOSS cookie and a
        secret held only in this process, so no cookie of the add-on's own is needed, and a page
        on another site cannot read it (the add-on sends no CORS headers)."""
        return hmac.new(csrf_key, digest.encode(), hashlib.sha256).hexdigest()

    def require_csrf(request: Request, digest: str) -> None:
        if request.method not in ("GET", "HEAD"):
            supplied = request.headers.get("X-Cost-CSRF", "")
            if not secrets.compare_digest(supplied.encode(), csrf_for(digest).encode()):
                raise HTTPException(
                    status_code=403, detail="Valid cost-workspace CSRF token required"
                )

    refused_cookies: dict[str, datetime] = {}

    def adopt_semoss_login(cookie: str, digest: str) -> str | None:
        """Act as the SEMOSS login the browser already holds: the add-on has no sign-in of its
        own, so nobody is asked for a password here. Returns the session key, or None when
        SEMOSS does not accept the cookie."""
        existing = sessions.find(digest)
        if existing is not None:
            return existing
        moment = now()
        if refused_cookies.get(digest, moment) > moment:
            return None
        if len(cookie) > 4096 or any(ord(c) < 33 or ord(c) > 126 or c in ";," for c in cookie):
            return None
        client = PlatformClient(config, transport=transport)
        retained = False
        try:
            try:
                principal = client.adopt(cookie)
            except ConnectorError as exc:
                if exc.code != "access_denied":
                    raise
                # Remember a refusal briefly so stray cookies cannot make us hammer SEMOSS.
                refused_cookies[digest] = moment + timedelta(seconds=30)
                if len(refused_cookies) > 1024:
                    for stale in [k for k, until in refused_cookies.items() if until <= moment]:
                        del refused_cookies[stale]
                    while len(refused_cookies) > 1024:
                        refused_cookies.pop(next(iter(refused_cookies)))
                return None
            ledger.check_semoss_binding(SOURCE, config.pixel_url, config.timezone)
            sessions.add(client, principal.owner, digest)
            retained = True
            if lookback and principal.is_admin:
                spawn(lambda: catch_up(digest))
            return digest
        finally:
            if not retained:
                client.close()

    def authenticated(request: Request) -> Iterator[Access]:
        cookie = request.cookies.get(config.session_cookie_name) or ""
        if not cookie:
            raise HTTPException(status_code=401, detail=NOT_SIGNED_IN)
        digest = hashlib.sha256(cookie.encode()).hexdigest()
        key = adopt_semoss_login(cookie, digest)
        with sessions.use(key) as session:
            require_csrf(request, digest)
            try:
                principal = session.client.principal()
            except ConnectorError as exc:
                if exc.code == "access_denied":
                    # SEMOSS no longer accepts this cookie (signed out, or the login ended).
                    # Say so the same way the next request will, instead of a 403 then a 401.
                    sessions.forget(digest)
                    session.client.close()
                    raise HTTPException(status_code=401, detail="Sign in with SEMOSS") from exc
                raise
            ledger.check_semoss_binding(SOURCE, config.pixel_url, config.timezone)
            yield Access(digest, session, principal)

    def administrator(access: Annotated[Access, Depends(authenticated)]) -> Access:
        if not access.principal.is_admin:
            raise HTTPException(status_code=403, detail="SEMOSS administrator permission required")
        return access

    def scope_for(access: Access, scope: AccessScope) -> Scope | None:
        if scope == "shared":
            if not access.principal.is_admin:
                raise HTTPException(
                    status_code=403, detail="All-user reporting requires SEMOSS admin"
                )
            return None
        return access.principal.scope

    def source_is_local(definition: ReportDefinition) -> None:
        if definition.source_id != SOURCE:
            raise MissingEntity("SEMOSS source is not configured")

    def require_application(access: Access, application_id: str) -> None:
        projects = access.session.client.applications(
            admin=access.principal.is_admin,
            limit=1,
            offset=0,
            search="",
            application_id=application_id,
        )
        if not projects:
            raise MissingEntity("Application not found or unavailable")

    def allowed_applications(access: Access) -> set[str] | None:
        return None if access.principal.is_admin else access.session.client.allowed_applications()

    @app.get("/platform/applications")
    def applications(
        access: Annotated[Access, Depends(authenticated)],
        scope: AccessScope = "personal",
        search: Annotated[str, Query(max_length=200)] = "",
        limit: Annotated[int, Query(ge=1, le=100)] = 25,
        offset: Annotated[int, Query(ge=0, le=10_000)] = 0,
    ) -> dict[str, object]:
        permission = scope_for(access, scope)
        items = access.session.client.applications(
            admin=permission is None,
            search=search,
            limit=limit,
            offset=offset,
        )
        return {
            "applications": [item.model_dump(mode="json") for item in items],
            "next_offset": offset + limit if len(items) == limit else None,
        }

    @app.get("/platform/users")
    def users(
        access: Annotated[Access, Depends(administrator)],
        search: Annotated[str, Query(max_length=200)] = "",
        limit: Annotated[int, Query(ge=1, le=100)] = 25,
        offset: Annotated[int, Query(ge=0, le=10_000)] = 0,
    ) -> dict[str, object]:
        items = access.session.client.users(search=search, limit=limit, offset=offset)
        return {
            "users": [item.model_dump(mode="json") for item in items],
            "next_offset": offset + limit if len(items) == limit else None,
        }

    @app.get("/platform/applications/{application_id}/members")
    def members(
        application_id: SourceID,
        access: Annotated[Access, Depends(administrator)],
        limit: Annotated[int, Query(ge=1, le=100)] = 25,
        offset: Annotated[int, Query(ge=0, le=10_000)] = 0,
    ) -> MemberPage:
        require_application(access, application_id)
        return access.session.client.application_members(application_id, limit=limit, offset=offset)

    @app.post("/platform/applications/{application_id}/members")
    @app.put("/platform/applications/{application_id}/members")
    def grant_application(
        application_id: SourceID,
        body: ApplicationGrant,
        request: Request,
        access: Annotated[Access, Depends(administrator)],
    ) -> dict[str, bool]:
        require_application(access, application_id)
        access.session.client.change_application_member(
            application_id,
            body.identity,
            "add" if request.method == "POST" else "edit",
            body,
        )
        return {"success": True}

    @app.delete("/platform/applications/{application_id}/members")
    def revoke_application(
        application_id: SourceID,
        body: SemossIdentity,
        access: Annotated[Access, Depends(administrator)],
    ) -> dict[str, bool]:
        require_application(access, application_id)
        access.session.client.change_application_member(application_id, body, "remove")
        return {"success": True}

    @app.get("/platform/signin")
    def signin_help() -> dict[str, str | None]:
        """Where a signed-out visitor goes to sign in: SEMOSS, never this add-on."""
        return {"login_url": config.login_url}

    @app.get("/platform/session")
    def session(access: Annotated[Access, Depends(authenticated)]) -> dict[str, object]:
        return {
            **access.principal.model_dump(mode="json"),
            "csrf": csrf_for(access.token),
            "semoss_url": config.base_url,
            "timezone": config.timezone,
        }

    def cloud_setup_status(cloud: CloudId, access: Access) -> dict[str, object]:
        stored, priced = ledger.line_totals(cloud)
        return {**cloud_status(cloud, access), "stored_lines": stored, "stored_priced": priced}

    @app.get("/platform/setup")
    def setup(access: Annotated[Access, Depends(administrator)]) -> SetupReport:
        """Per value: working, or exactly what an administrator must change. Built only from what
        the syncs already recorded, so opening it makes no call to SEMOSS and reads nothing from a
        cloud (AWS may ask STS which partition the credentials are in, until that is confirmed)."""
        kinds: tuple[Kind, Kind] = ("model", "database")
        overview: dict[str, list[dict[str, object]]] = {
            kind: ledger.resource_overview(SOURCE, kind) for kind in kinds
        }
        resources = {str(item["resource"]) for item in overview["model"]}
        semoss = SemossFacts(
            login_url_set=config.login_url is not None,
            autosync_days=lookback,
            last_sync=dict[str, dict[str, object] | None](
                (kind, ledger.last_sync_result(SOURCE, kind)) for kind in kinds
            ),
            failures=ledger.sync_failures(SOURCE),
            overview=overview,
            rated=frozenset(
                (rate.kind, rate.resource_id) for rate in ledger.controls().definition.rates
            ),
            names=ledger.names(SOURCE, "engine", resources),
            application_names=ledger.name_count(SOURCE, "application"),
            engine_names=ledger.name_count(SOURCE, "engine"),
        )
        facts = SetupFacts(
            semoss=semoss,
            clouds=[
                CloudFacts(
                    id=cloud,
                    label=CLOUD_LABELS[cloud],
                    enabled=(provider := clouds.get(cloud)) is not None and provider.enabled,
                    status=cloud_setup_status(cloud, access)
                    if provider and provider.enabled
                    else {},
                )
                for cloud in CLOUD_LABELS
            ],
            others={
                "databricks": databricks_status(access),
                "snowflake": snowflake_status(access),
                "bigquery": bigquery_status(access),
                "providers": providers_status(access),
                "functions": functions_status(access),
            },
        )
        return build_setup(facts)

    @app.get("/platform/status")
    def status(access: Annotated[Access, Depends(authenticated)]) -> dict[str, object]:
        return {
            "source": SOURCE,
            "timezone": config.timezone,
            "connection": "authenticated",
            "synthetic": False,
            "syncs": ledger.sync_status(SOURCE),
            "autosync": {"lookback_days": lookback, **autosync_state},
            "completeness": "unknown",
            "memory": {
                "read_pool_mb": read_pool.capacity // (1024 * 1024),
                "malloc_arena_cap": arena_cap,
                "malloc_trim": trimmer is not None,
            },
            "notes": [
                "Real model-response and database-query metadata; no invoice or cloud calls.",
                f"Days, report dates, day groups and budget windows are calendar days in the "
                f"SEMOSS timezone ({config.timezone}). AWS estimates are bucketed by UTC day.",
                "Database query tracking has no application ID, CPU usage or per-query bill. "
                "A model call has an application ID only when SEMOSS logged one.",
                "An empty read does not prove logging is enabled or the source is complete.",
                "Current-day reads are provisional; rerun after the day closes.",
            ],
        }

    def cloud_extra(window: SyncWindow) -> tuple[list[ExtraPool], list[str]]:
        """Shared-cost pools measured from each cloud's usage for the window, with caveats."""
        pools: list[ExtraPool] = []
        warnings: list[str] = []
        for provider in clouds.values():
            if not provider.enabled:
                continue
            lines = ledger.cloud_lines(provider.id, window, provider.line_type)
            found, notes = estimate_pools(
                lines, provider.id, provider.label, provider.pool_excluded
            )
            covered = len({line.day for line in lines})
            wanted = len(days_in(window))
            if found and covered < wanted:
                notes.append(
                    f"{provider.label} usage estimates cover {covered} of {wanted} days in this "
                    f"window; sync {provider.label} usage for the remaining days."
                )
            pools.extend(found)
            warnings.extend(notes)
        return pools, warnings

    def refresh_names(client: PlatformClient) -> None:
        """Best effort: names are display-only, so a failed read never fails a sync."""
        dimensions: tuple[tuple[Literal["app", "engine"], str], ...] = (
            ("app", "application"),
            ("engine", "engine"),
        )
        for dimension, label in dimensions:
            try:
                found = client.entity_names(dimension)
            except ConnectorError:
                continue
            ledger.save_names(SOURCE, label, found)

    def names_for(
        access: Access, applications: Iterable[str | None], engines: Iterable[str | None]
    ) -> dict[str, str]:
        """Display names for IDs already present in rows the caller may see.

        Application names follow the same access rule as application rows; an
        application the caller cannot open is never named.
        """
        allowed = allowed_applications(access)
        app_ids = {
            item
            for item in applications
            if item is not None and (allowed is None or item in allowed)
        }
        engine_ids = {item for item in engines if item is not None}
        return {
            **ledger.names(SOURCE, "engine", engine_ids),
            **ledger.names(SOURCE, "application", app_ids),
        }

    def collect(
        client: PlatformClient, kind: Kind, window: SyncWindow, include_open_day: bool
    ) -> dict[str, int | str]:
        try:
            result = read_semoss(client, kind, window, include_open_day)
        except ConnectorError as exc:
            ledger.record_sync_failure(SOURCE, kind, exc.code, str(exc))
            exc.kind = kind
            raise
        ledger.clear_sync_failure(SOURCE, kind)
        return result

    def read_semoss(
        client: PlatformClient, kind: Kind, window: SyncWindow, include_open_day: bool
    ) -> dict[str, int | str]:
        source = client.source()
        revision = ledger.operation_revision(SOURCE, kind)
        controls = ledger.controls()
        if kind == "model":
            native_revision = ledger.semoss_revision(SOURCE)
            fetched = SemossConnector(source, transport=transport).fetch(
                window, now=now(), include_open_day=include_open_day
            )
            ledger.import_semoss_usage(
                SOURCE,
                config.pixel_url,
                config.timezone,
                window,
                fetched,
                expected_sync=native_revision,
            )
            events = model_events(fetched.rows)
        else:
            events = QueryConnector(source, transport=transport).fetch_queries(
                window, now=now(), include_open_day=include_open_day
            )
        result = ledger.import_events(
            SOURCE,
            config.pixel_url,
            config.timezone,
            kind,
            window,
            events,
            controls,
            expected_revision=revision,
        )
        refresh_names(client)
        if kind == "model":
            # inserted, corrected and unchanged count cost events (one per model call, which
            # SEMOSS logs as an input row and a response row); log_rows is what was read.
            result = {
                **result,
                "log_rows": len(fetched.rows),
                "dst_adjusted": fetched.dst_adjusted,
            }
        return result

    @app.post("/platform/sync/{kind}")
    def sync(
        kind: Kind, body: SyncRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, int | str]:
        result = collect(access.session.client, kind, body.window, body.include_open_day)
        announce_in_background()
        return result

    autosync_state: dict[str, object] = {
        "state": "idle" if lookback else "disabled",
        "last_run_at": None,
        "windows_synced": 0,
        "error": None,
    }
    autosync_lock = threading.Lock()

    def catch_up(token: str) -> None:
        """Read closed days no past sync covered, using the admin's own live session."""
        if not autosync_lock.acquire(blocking=False):
            return
        try:
            zone = ZoneInfo(config.timezone)
            autosync_state.update(state="running", error=None, windows_synced=0)
            done = 0
            kinds: tuple[Kind, Kind] = ("model", "database")
            for kind in kinds:
                covered = covered_days(ledger.sync_windows(SOURCE, kind), zone)
                for window in plan_catchup(covered, now(), zone, lookback):
                    with sessions.use(token) as session:
                        collect(session.client, kind, window, False)
                    done += 1
                    autosync_state["windows_synced"] = done
            if done:
                announce_in_background()
            autosync_state["state"] = "idle"
        except HTTPException:
            autosync_state.update(state="stopped", error="Administrator session ended")
        except (ConnectorError, ImportConflict) as exc:
            autosync_state.update(state="failed", error=str(exc))
        except Exception:
            autosync_state.update(state="failed", error="Unexpected catch-up failure")
        finally:
            autosync_state["last_run_at"] = now().isoformat()
            autosync_lock.release()

    def authorized_stream(
        body: UsageQuery,
        access: Access,
        scope: AccessScope,
        hidden: list[int] | None = None,
    ) -> Generator[CostedEvent, None, None]:
        """Checks run now; rows are then produced one at a time, never all at once.

        `hidden` counts the caller's own events left out because they are in applications
        the caller can no longer open."""
        permission = scope_for(access, scope)
        if not ledger.sync_status(SOURCE):
            raise HTTPException(
                status_code=409, detail="No successful metadata sync; ask an administrator"
            )
        if body.filter.kind == "application":
            assert body.filter.id is not None
            require_application(access, body.filter.id)
        allowed = allowed_applications(access)

        def visible() -> Generator[CostedEvent, None, None]:
            for row in ledger.iter_cost_events(SOURCE, body.window, permission):
                if not body.filter.matches(row.event) or (
                    body.kind is not None and row.event.kind != body.kind
                ):
                    continue
                application = row.event.application_id
                if allowed is not None and application is not None and application not in allowed:
                    if hidden is not None:
                        hidden[0] += 1
                    continue
                yield row

        return visible()

    def authorized_rows(
        body: UsageQuery,
        access: Access,
        scope: AccessScope,
        hidden: list[int] | None = None,
    ) -> list[CostedEvent]:
        return list(authorized_stream(body, access, scope, hidden))

    def hidden_note(count: int) -> str:
        return (
            f"{count} of your logged operations are in applications you can no longer open. "
            "They are not shown or counted here."
        )

    @app.post("/platform/workspace")
    def workspace(
        body: UsageQuery,
        access: Annotated[Access, Depends(authenticated)],
        scope: AccessScope = "personal",
    ) -> dict[str, object]:
        permission = scope_for(access, scope)
        controls = ledger.controls()
        applicable = [
            item
            for item in controls.definition.budgets
            if permission is None or item.scope == permission
        ]
        needed = max(
            events_bytes(body.window, EVENT_LIST_BYTES, permission), budgets_bytes(applicable)
        )
        with heavy_read(needed):
            syncs = ledger.sync_status(SOURCE)
            hidden = [0]
            overview = (
                build_overview(
                    authorized_rows(body, access, scope, hidden),
                    body.window,
                    controls,
                    permission,
                    selection=body.filter,
                    zone=day_zone,
                )
                if syncs
                else None
            )
            summaries = []
            for budget in applicable:
                rows = ledger.cost_events(SOURCE, budget.window)
                shares = allocate(
                    controls,
                    budget.window,
                    [row.event for row in rows],
                    cloud_extra(budget.window)[0],
                    day_zone,
                ).shares
                summaries.append(summarize_budget(budget, rows, shares, now=now(), zone=day_zone))
            driver_groups = named_drivers(access, [item.drivers for item in summaries])
            progress = [
                item.model_copy(update={"drivers": group}).model_dump(mode="json")
                for item, group in zip(summaries, driver_groups, strict=True)
            ]
            insights = overview.insights if overview else []
            return {
                "names": names_for(
                    access,
                    [],
                    [item.resource_id for item in insights if item.kind in ("model", "database")],
                ),
                "usage": overview.model_dump(mode="json") if overview else None,
                "hidden_by_access": hidden[0],
                "source": {
                    "state": "imported" if syncs else "not_synced",
                    "syncs": syncs,
                    "completeness": "unknown",
                    "billing": "not_implemented",
                },
                "budgets": progress,
                "commitments": [
                    commitment_summary(item, body.window, local_day(now(), day_zone)).model_dump(
                        mode="json"
                    )
                    for item in controls.definition.commitments
                ]
                if access.principal.is_admin
                else [],
                "security": [
                    item.model_dump(mode="json")
                    for item in governance_checks(config.public_url, config.base_url)
                ],
            }

    @app.post("/platform/model-comparison")
    def model_comparison(
        body: UsageQuery,
        access: Annotated[Access, Depends(authenticated)],
        scope: AccessScope = "personal",
    ) -> ModelComparison:
        permission = scope_for(access, scope)
        identity = access.principal.identity if permission is not None else None
        needed = events_bytes(body.window, EVENT_LIST_BYTES, permission) + native_bytes(
            body.window, identity
        )
        with heavy_read(needed):
            query = body.model_copy(update={"kind": "model", "issue": None})
            rows = authorized_rows(query, access, scope)
            try:
                native, _ = ledger.read_semoss_usage(SOURCE, body.window, identity)
            except MissingEntity:
                native = []
            allowed = allowed_applications(access)
            selection = body.filter
            native = [
                row
                for row in native
                if (allowed is None or row.application_id is None or row.application_id in allowed)
                and (
                    selection.kind == "deployment"
                    or (
                        selection.kind == "user"
                        and (row.user_id, row.user_type) == (selection.id, selection.login_type)
                    )
                    or (selection.kind == "application" and row.application_id == selection.id)
                    or (selection.kind == "resource" and row.model_id == selection.id)
                )
            ]
            comparison = compare_models(rows, native)
            comparison.names = names_for(access, [], [item.model_id for item in comparison.models])
            return comparison

    @app.post("/platform/usage")
    def usage(
        body: UsageQuery,
        access: Annotated[Access, Depends(authenticated)],
        scope: AccessScope = "personal",
    ) -> dict[str, object]:
        with heavy_read():
            hidden = [0]
            stream = authorized_stream(body, access, scope, hidden)
            totals = CostAccumulator()
            groups: dict[tuple[str | None, ...], CostAccumulator] = {}
            shown: list[CostedEvent] = []
            applications: set[str | None] = set()
            resources: set[str | None] = set()
            matched = 0
            for row in stream:
                if body.issue is not None and not has_issue(row, body.issue):
                    continue
                event = row.event
                key = (
                    (event.user_id, event.login_type)
                    if body.group_by == "user"
                    else (event.application_id,)
                    if body.group_by == "application"
                    else (event.resource_id, event.kind)
                    if body.group_by == "resource"
                    else (event.kind,)
                    if body.group_by == "kind"
                    else (local_day(event.occurred_at, day_zone).isoformat(),)
                )
                totals.add(row)
                groups.setdefault(key, CostAccumulator()).add(row)
                if body.offset <= matched < body.offset + body.limit:
                    shown.append(row)
                matched += 1
                applications.add(event.application_id)
                if event.kind in ("model", "database"):
                    resources.add(event.resource_id)
        ordered = sorted(groups, key=lambda key: tuple(value or "" for value in key))
        names = names_for(access, list(applications), list(resources))
        by_name = body.group_by in ("application", "resource")
        return {
            "source": SOURCE,
            "names": names,
            "synthetic": False,
            "completeness": "unknown",
            "totals": totals.result().model_dump(mode="json"),
            "total_groups": len(groups),
            "groups": [
                {
                    "label": " / ".join(
                        (names.get(value, value) if by_name and position == 0 else value)
                        if value is not None
                        else "[unassigned]"
                        for position, value in enumerate(key)
                    ),
                    "key": list(key),
                    "totals": groups[key].result().model_dump(mode="json"),
                }
                for key in ordered[: body.limit]
            ],
            "total_events": matched,
            "next_offset": (
                body.offset + body.limit if body.offset + body.limit < matched else None
            ),
            "events": [row.model_dump(mode="json") for row in shown],
            "notes": [
                "Recorded costs, estimated usage and shared allocations are separate cost views.",
                "Model events are logged responses; "
                "open or failed requests without a response are not priced.",
                "No SQL text, prompt or response content is collected.",
                "Missing amounts remain unavailable, not zero. Totals cover all matching events.",
                "Personal line items require current application access, or no application ID. "
                "Grants never expose others' line items. Pagination is not a frozen snapshot.",
                *([hidden_note(hidden[0])] if hidden[0] else []),
            ],
            "hidden_by_access": hidden[0],
        }

    @app.post("/platform/usage/applications")
    def application_usage(
        body: ApplicationUsageQuery,
        access: Annotated[Access, Depends(authenticated)],
        scope: AccessScope = "personal",
    ) -> dict[str, object]:
        """Usage by application, each with the users behind it.

        A SEMOSS administrator asking for the shared scope sees every application and every
        user; anyone else sees only their own usage in applications they can still open."""
        query = UsageQuery(window=body.window, kind=body.kind, group_by="application")
        with heavy_read():
            hidden = [0]
            totals = CostAccumulator()
            per_application: dict[str | None, CostAccumulator] = {}
            per_user: dict[tuple[str | None, str | None, str | None], CostAccumulator] = {}
            # closing() ends the database cursor here, in this thread, if a report is refused midway
            with closing(authorized_stream(query, access, scope, hidden)) as rows:
                for row in rows:
                    event = row.event
                    totals.add(row)
                    per_application.setdefault(event.application_id, CostAccumulator()).add(row)
                    key = (event.application_id, event.user_id, event.login_type)
                    found = per_user.get(key)
                    if found is None:
                        if len(per_user) >= MAX_APPLICATION_USER_PAIRS:
                            raise HTTPException(
                                status_code=422,
                                detail="Too many application and user combinations for one report; "
                                "choose a shorter date range",
                            )
                        found = per_user[key] = CostAccumulator()
                    found.add(row)
        summaries = {key: value.result() for key, value in per_application.items()}
        people: dict[str | None, list[tuple[tuple[str | None, str | None], CostSummary]]] = {}
        for (application, user, login), accumulator in per_user.items():
            people.setdefault(application, []).append(((user, login), accumulator.result()))

        def spend(summary: CostSummary) -> Decimal:
            return max(summary.recorded_usd or Decimal(0), summary.estimated_usd or Decimal(0))

        ranked = sorted(summaries, key=lambda key: (-spend(summaries[key]), key or ""))
        shown = ranked[: body.limit]
        names = names_for(access, [key for key in shown if key is not None], [])
        return {
            "source": SOURCE,
            "scope": scope,
            "timezone": config.timezone,
            "kind": body.kind,
            "synthetic": False,
            "completeness": "unknown",
            "totals": totals.result().model_dump(mode="json"),
            "total_applications": len(summaries),
            "total_users": len({(user, login) for (_, user, login) in per_user}),
            "applications": [
                {
                    "application_id": key,
                    "label": names.get(key, key) if key is not None else "[unassigned]",
                    "totals": summaries[key].model_dump(mode="json"),
                    "total_users": len(people[key]),
                    "users": [
                        {
                            "user_id": user,
                            "login_type": login,
                            "totals": summary.model_dump(mode="json"),
                        }
                        for (user, login), summary in sorted(
                            people[key],
                            key=lambda item: (-spend(item[1]), item[0][0] or "", item[0][1] or ""),
                        )[: body.users_per_application]
                    ],
                }
                for key in shown
            ],
            "names": names,
            "notes": [
                "Applications and users are sorted by the larger of recorded cost and usage "
                "estimate; the two are separate views and are never added together.",
                "Missing amounts remain unavailable, not zero. Totals cover every matching event.",
                "No SQL text, prompt or response content is collected.",
                *([hidden_note(hidden[0])] if hidden[0] else []),
            ],
            "hidden_by_access": hidden[0],
        }

    @app.get("/platform/owned/summary")
    def owned_summary(
        query: Annotated[OwnedSummaryQuery, Query()],
        access: Annotated[Access, Depends(authenticated)],
    ) -> dict[str, object]:
        """Usage of the applications the caller owns, for the owner to read and no one else.

        A GET, so a page served from the SEMOSS origin can call it with the login it already
        holds. An application counts only when SEMOSS says the caller's own role on it is
        Owner. Each application shows totals, days, kinds and resources, summed over everyone
        who used it; it never lists a user or an individual operation. Recorded cost and usage
        estimate stay separate, and an amount nobody could price is unavailable, not zero."""
        window = query.window
        limit, resources_per_application = query.limit, query.resources_per_application
        owned = access.session.client.owned_applications()
        days = days_in(window)
        synced = bool(ledger.sync_status(SOURCE))
        per_application: dict[str, CostAccumulator] = {key: CostAccumulator() for key in owned}
        per_day: dict[str, dict[date, CostAccumulator]] = {key: {} for key in owned}
        per_kind: dict[str, dict[str, CostAccumulator]] = {key: {} for key in owned}
        per_resource: dict[str, dict[tuple[str | None, str], CostAccumulator]] = {
            key: {} for key in owned
        }
        capped: set[str] = set()
        if synced and owned:
            with heavy_read():
                with closing(ledger.iter_cost_events(SOURCE, window)) as rows:
                    for row in rows:
                        event = row.event
                        application = event.application_id
                        if application is None or application not in owned:
                            continue
                        day = local_day(event.occurred_at, day_zone)
                        per_application[application].add(row)
                        per_day[application].setdefault(day, CostAccumulator()).add(row)
                        per_kind[application].setdefault(event.kind, CostAccumulator()).add(row)
                        slot = (event.resource_id, event.kind)
                        kept = per_resource[application]
                        if slot in kept or len(kept) < MAX_OWNED_RESOURCES:
                            kept.setdefault(slot, CostAccumulator()).add(row)
                        else:
                            capped.add(application)

        def figures(summary: CostSummary) -> dict[str, object]:
            return {
                "events": summary.events,
                "recorded_usd": None
                if summary.recorded_usd is None
                else str(money(summary.recorded_usd)),
                "estimated_usd": None
                if summary.estimated_usd is None
                else str(money(summary.estimated_usd)),
                "unpriced_events": summary.unpriced_events,
                "failures": summary.failures,
            }

        def spend(summary: CostSummary) -> Decimal:
            return max(summary.recorded_usd or Decimal(0), summary.estimated_usd or Decimal(0))

        empty = CostAccumulator()
        results = {key: value.result() for key, value in per_application.items()}
        ranked = sorted(owned, key=lambda key: (-spend(results[key]), owned[key], key))
        shown = ranked[:limit]
        engines = {
            resource for key in shown for resource, _ in per_resource[key] if resource is not None
        }
        names = ledger.names(SOURCE, "engine", engines)
        entries: list[dict[str, object]] = []
        for key in shown:
            resources = sorted(
                per_resource[key].items(),
                key=lambda item: (
                    -spend(item[1].result()),
                    item[0][0] or "",
                    item[0][1],
                ),
            )
            entries.append(
                {
                    "application_id": key,
                    "label": owned[key],
                    "totals": figures(results[key]),
                    "days": [
                        {
                            "day": day.isoformat(),
                            **figures(per_day[key].get(day, empty).result()),
                            "has_usage": day in per_day[key],
                        }
                        for day in days
                    ],
                    "kinds": [
                        {"kind": kind, **figures(accumulator.result())}
                        for kind, accumulator in sorted(per_kind[key].items())
                    ],
                    "resources": [
                        {
                            "resource_id": resource,
                            "label": names.get(resource, resource)
                            if resource is not None
                            else "[unassigned]",
                            "kind": kind,
                            **figures(accumulator.result()),
                        }
                        for (resource, kind), accumulator in resources[:resources_per_application]
                    ],
                    "total_resources": len(per_resource[key]),
                    "resources_truncated": key in capped,
                }
            )
        return {
            "window": {"start": window.start.isoformat(), "end": window.end.isoformat()},
            "timezone": config.timezone,
            "synced": synced,
            "total_applications": len(owned),
            "applications": entries,
            "notes": [
                "Shows the applications where SEMOSS gives you the Owner role, directly or "
                "through a group. Edit and read-only roles are not shown.",
                "Each figure is summed over everyone who used the application; no user or "
                "individual operation is listed.",
                "Recorded cost and usage estimate are separate views and are never added "
                "together. An amount nobody could price is unavailable, not zero.",
                "Cloud-account cost is not split by application and is shown to administrators "
                "only.",
                "No SQL text, prompt or response content is collected.",
            ],
        }

    @app.get("/platform/trace/{kind}/{event_id}")
    def trace(
        kind: Kind,
        event_id: str,
        access: Annotated[Access, Depends(authenticated)],
    ) -> CostedEvent:
        item = ledger.trace(SOURCE, kind, event_id)
        if not access.principal.is_admin and not access.principal.scope.matches(item.event):
            raise MissingEntity("Cost event not found")
        if not access.principal.is_admin and item.event.application_id is not None:
            require_application(access, item.event.application_id)
        return item

    @app.get("/platform/controls")
    def controls(
        access: Annotated[Access, Depends(administrator)],
        version: Annotated[int | None, Query(ge=0)] = None,
    ) -> StoredControls:
        return ledger.controls(version)

    @app.put("/platform/controls")
    def save_controls(
        body: ControlSettings,
        access: Annotated[Access, Depends(administrator)],
        expected_version: Annotated[int, Query(ge=0)] = 0,
    ) -> StoredControls:
        return ledger.save_controls(body, expected_version, access.principal.owner)

    @app.post("/platform/reprice")
    def reprice(
        body: RepriceRequest, access: Annotated[Access, Depends(administrator)]
    ) -> RepriceResult:
        """Price stored operations again with the saved rates.

        Rates normally apply only when an operation is first imported. This previews (the
        default) or, with `apply` and the `controls_version` that was previewed, applies the
        current rates to one window of up to 31 days. It is recorded with who ran it."""
        controls = ledger.controls()
        if body.apply and body.controls_version != controls.version:
            raise HTTPException(
                status_code=409,
                detail=f"Saved rates are now version {controls.version}, not "
                f"{body.controls_version}; preview again before applying",
            )
        with heavy_read():
            try:
                result = ledger.reprice(
                    SOURCE,
                    body.window,
                    body.kind,
                    body.mode,
                    controls,
                    apply=body.apply,
                    # an administrator reads this list, so name the person rather than a hash
                    run_by=f"{access.principal.identity.user_id} "
                    f"({access.principal.identity.login_type})",
                )
            except ImportConflict as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from None
        if controls.version == 0:
            result.notes.append("No rates are saved yet, so nothing can be priced.")
        if result.still_unpriced:
            result.notes.append(
                f"{result.still_unpriced} operations in the window still have no rate; "
                "they stay unavailable, not zero."
            )
        if result.kept_without_rate:
            result.notes.append(
                f"{result.kept_without_rate} priced operations have no rate in the saved rates; "
                "they keep the price they already had."
            )
        if result.run_id:
            result.notes.append(
                "Budgets and allocations use the new prices; evaluate budgets again. "
                "Each changed operation's earlier price is kept in the ledger under the run id."
            )
            announce_in_background()
        elif result.applied:
            result.notes.append(
                "Nothing needed changing, so nothing was written and no run was recorded."
            )
        return result

    @app.get("/platform/reprice/runs")
    def reprice_runs(access: Annotated[Access, Depends(administrator)]) -> list[dict[str, object]]:
        return ledger.reprice_runs(SOURCE)

    @app.post("/platform/allocations")
    def allocations(
        window: SyncWindow,
        access: Annotated[Access, Depends(authenticated)],
        scope: AccessScope = "personal",
    ) -> dict[str, object]:
        with heavy_read(events_bytes(window, EVENT_LIST_BYTES)):
            permission = scope_for(access, scope)
            controls = ledger.controls()
            events = [row.event for row in ledger.cost_events(SOURCE, window)]
            extra, cloud_warnings = cloud_extra(window)
            result = allocate(controls, window, events, extra, day_zone)
            result.warnings.extend(cloud_warnings)
            run_id = ledger.save_allocation(controls, window, events, result, extra)
            if permission is not None:
                return {
                    "shares": [
                        row.model_dump(mode="json")
                        for row in result.shares
                        if row.scope == permission
                    ],
                    "note": "Only your user-scoped shares. Other users and pool totals are hidden.",
                }
            return {**result.model_dump(mode="json"), "run_id": run_id}

    @app.get("/platform/allocation-runs/{run_id}")
    def allocation_run(
        run_id: str, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        return ledger.allocation_run(run_id)

    def named_drivers(access: Access | None, groups: list[list[Driver]]) -> list[list[Driver]]:
        """Fill in display names. `access` None means an administrator-wide outbound message."""
        flat = [item for group in groups for item in group if item.id is not None]
        apps = {item.id for item in flat if item.dimension == "application" and item.id}
        resources = {item.id for item in flat if item.dimension == "resource" and item.id}
        names = (
            {
                **ledger.names(SOURCE, "engine", resources),
                **ledger.names(SOURCE, "application", apps),
            }
            if access is None
            else names_for(access, apps, resources)
        )
        return [
            [
                item.model_copy(
                    update={"name": item.name or (names.get(item.id) if item.id else None)}
                )
                for item in group
            ]
            for group in groups
        ]

    def evaluate_all() -> list[BudgetAlert]:
        controls = ledger.controls()
        alerts: list[BudgetAlert] = []
        for budget in controls.definition.budgets:
            rows = ledger.cost_events(SOURCE, budget.window)
            shares = allocate(
                controls,
                budget.window,
                [row.event for row in rows],
                cloud_extra(budget.window)[0],
                day_zone,
            ).shares
            one = controls.model_copy(
                update={"definition": controls.definition.model_copy(update={"budgets": [budget]})}
            )
            alerts.extend(evaluate_budgets(one, rows, shares, now=now(), zone=day_zone))
        ledger.save_alerts(alerts, evaluated_version=controls.version)
        return alerts

    def notify(alerts: list[BudgetAlert]) -> None:
        """Announce each alert condition once per channel; a failed send is retried later."""
        if not notifier.channels:
            return
        with notify_lock:
            try:
                budgets = {item.id: item for item in ledger.controls().definition.budgets}
                saved = {item.id: item for item in ledger.alerts()}
                eligible = [
                    item
                    for item in due([saved.get(alert.id, alert) for alert in alerts])
                    if item.budget_id in budgets
                ]
                if not eligible:
                    return
                named = named_drivers(None, [item.drivers for item in eligible])
                eligible = [
                    item.model_copy(update={"drivers": group})
                    for item, group in zip(eligible, named, strict=True)
                ]
                link = f"{config.public_url.rstrip('/')}/admin"
                plans: list[tuple[Channel, list[str], AlertMessage]] = []
                for channel in notifier.channels:
                    sent = ledger.delivered_keys(channel)
                    pending = [
                        (item, delivery_key(item, budgets[item.budget_id].window.model_dump_json()))
                        for item in eligible
                    ]
                    pending = [(item, key) for item, key in pending if key not in sent]
                    if not pending:
                        continue
                    message = build_message(
                        [
                            AlertItem(
                                alert=item,
                                budget_name=budgets[item.budget_id].name,
                                limit_usd=budgets[item.budget_id].amount_usd,
                            )
                            for item, _ in pending
                        ],
                        link=link,
                        include_users=notifier.settings.include_users,
                    )
                    plans.append((channel, [key for _, key in pending], message))
                if not plans:
                    return
                # One thread per channel, so a dead webhook and a dead mail server cost one
                # timeout together, not two in a row.
                with ThreadPoolExecutor(max_workers=len(plans)) as pool:
                    results = list(pool.map(lambda plan: notifier.send(plan[0], plan[2]), plans))
                for (channel, keys, _), result in zip(plans, results, strict=True):
                    ledger.record_delivery(
                        channel, keys, ok=result.ok, detail=result.detail, at=now()
                    )
            except Exception as exc:
                logger.warning("Alert delivery stopped (%s)", type(exc).__name__)

    def announce_in_background() -> None:
        """After new data arrives, re-check budgets and announce anything new."""
        if not notifier.channels:
            return

        def job() -> None:
            try:
                # Nobody is waiting on this, so it may queue behind people's own reports.
                with heavy_read(
                    budgets_bytes(ledger.controls().definition.budgets), BACKGROUND_WAIT_SECONDS
                ):
                    alerts = evaluate_all()
                notify(alerts)
            except Exception as exc:
                logger.warning("Budget check after sync stopped (%s)", type(exc).__name__)

        spawn(job)

    @app.post("/platform/budgets/evaluate")
    def budgets(access: Annotated[Access, Depends(administrator)]) -> list[BudgetAlert]:
        with heavy_read(budgets_bytes(ledger.controls().definition.budgets)):
            alerts = evaluate_all()
        # Sending can take as long as a slow receiver allows, so it happens after this
        # answer is on its way; the Alert delivery panel shows the outcome.
        if notifier.channels:
            spawn(lambda: notify(alerts))
        return alerts

    @app.get("/platform/alerts")
    def alerts(
        access: Annotated[Access, Depends(authenticated)],
        scope: AccessScope = "personal",
    ) -> list[BudgetAlert]:
        found = ledger.alerts(scope_for(access, scope))
        groups = named_drivers(access, [item.drivers for item in found])
        return [
            item.model_copy(update={"drivers": group})
            for item, group in zip(found, groups, strict=True)
        ]

    @app.get("/platform/alerts/delivery")
    def alert_delivery(access: Annotated[Access, Depends(administrator)]) -> dict[str, object]:
        last = ledger.last_delivery_attempts()
        return {
            "channels": [
                {"channel": channel, "destination": where, "last": last.get(channel)}
                for channel, where in notifier.destinations().items()
            ],
            "sends": list(NOTIFY_KINDS),
            "includes_users": notifier.settings.include_users,
        }

    @app.post("/platform/alerts/delivery/test")
    def alert_delivery_test(
        access: Annotated[Access, Depends(administrator)],
    ) -> dict[str, object]:
        if not notifier.channels:
            raise HTTPException(status_code=404, detail="Alert delivery is not configured")
        message = probe_message(f"{config.public_url.rstrip('/')}/admin")
        # No lock: the probe names no budget alert, so it cannot repeat or hide an
        # announcement, and it must not wait behind a background send that is stuck on a
        # slow receiver. One thread per channel, so a dead webhook and a dead mail server
        # cost one timeout together, not two in a row.
        with ThreadPoolExecutor(max_workers=len(notifier.channels)) as pool:
            outcomes = list(pool.map(lambda c: notifier.send(c, message), notifier.channels))
        results = []
        for channel, result in zip(notifier.channels, outcomes, strict=True):
            ledger.record_delivery(channel, [], ok=result.ok, detail=result.detail, at=now())
            results.append(result.model_dump())
        return {"results": results}

    @app.post("/platform/alerts/{alert_id}/acknowledge")
    def acknowledge(
        alert_id: str, access: Annotated[Access, Depends(authenticated)]
    ) -> dict[str, bool]:
        allowed = ledger.alerts(None if access.principal.is_admin else access.principal.scope)
        if not any(row.id == alert_id for row in allowed):
            raise MissingEntity("Alert not found")
        ledger.acknowledge_alert(alert_id)
        return {"acknowledged": True}

    @app.post("/platform/forecast")
    def forecast(
        body: WorkloadPlan,
        access: Annotated[Access, Depends(administrator)],
    ) -> dict[str, object]:
        today = local_day(now(), day_zone)
        recent = SyncWindow(start=today - timedelta(days=31), end=today)
        with heavy_read(events_bytes(recent, EVENT_LIST_BYTES)):
            history = ledger.cost_events(SOURCE, recent)
            return {
                "projection": project_workload(ledger.controls(), body).model_dump(mode="json"),
                "backtest": backtest(history, "usage_estimate", day_zone).model_dump(mode="json"),
            }

    @app.post("/platform/forecast/series")
    def forecast_series_route(
        body: SeriesForecastRequest,
        access: Annotated[Access, Depends(administrator)],
    ) -> dict[str, object]:
        """One forecast per cost series, each with its own range, backtest and basis.

        The series are kept apart on purpose: recorded SEMOSS cost, rate-based estimates and
        AWS estimates are different kinds of number and are never added into one total."""
        today = local_day(now(), day_zone)
        first = today - timedelta(days=MAX_HISTORY_DAYS)
        # a window is at most 31 days, so read the history in pieces
        pieces = [
            SyncWindow(start=start, end=min(start + timedelta(days=31), today))
            for start in (first + timedelta(days=31 * n) for n in range(4))
            if start < today
        ]
        results: list[SeriesResult] = []
        notes: list[str] = []
        names = {"model": "Model calls", "database": "Database queries"}
        rated = {(rate.kind, rate.resource_id) for rate in ledger.controls().definition.rates}
        # two series can describe the same kind of operation, so the label says which number it is
        basis_label = {
            "semoss_recorded": "cost SEMOSS recorded",
            "usage_estimate": "priced with your rates",
        }
        for kind in ("model", "database"):
            covered = {
                day
                for day in covered_days(ledger.sync_windows(SOURCE, kind), day_zone)
                if first <= day < today
            }
            if not covered:
                continue
            series: dict[tuple[Kind, SeriesBasis], dict[date, Decimal]] = {}
            unpriced = open_day = 0
            waiting = [0]
            for piece in pieces:
                with heavy_read(events_bytes(piece, EVENT_LIST_BYTES)):
                    skipped, early = add_events(
                        series,
                        count_waiting_for_reprice(
                            (
                                item
                                for item in ledger.iter_cost_events(SOURCE, piece)
                                if item.event.kind == kind
                            ),
                            rated,
                            covered,
                            day_zone,
                            waiting,
                        ),
                        covered,
                        day_zone,
                    )
                unpriced += skipped
                open_day += early
            fill_covered_days(series, covered)
            for (series_kind, basis), daily in sorted(series.items()):
                results.append(
                    SeriesResult(
                        id=f"{series_kind}:{basis}",
                        label=f"{names[series_kind]}, {basis_label[basis]}",
                        basis=basis,
                        basis_text=BASIS_TEXT[basis],
                        forecast=forecast_series(daily, body.horizon_days),
                    )
                )
            if unpriced:
                notes.append(
                    f"{unpriced} {names[kind].lower()} had no price and are left out of "
                    "their series, not counted as zero."
                )
            if waiting[0]:
                notes.append(
                    f"{waiting[0]} of those {names[kind].lower()} have a saved rate now but "
                    "were imported before it existed, so they are still unpriced. Price past "
                    "usage again (Integrations, Managed pricing) prices them; until then the "
                    "series built from your rates is short or missing."
                )
            if open_day:
                notes.append(
                    f"{open_day} {names[kind].lower()} were read while their day was still "
                    "open and are not used."
                )
        for provider in clouds.values():
            if not provider.enabled:
                continue
            by_service = cloud_day_series(
                [
                    line
                    for piece in pieces
                    for line in ledger.cloud_lines(provider.id, piece, provider.line_type)
                ]
            )
            for service, part in sorted(by_service.items()):
                if not part.priced_lines:
                    notes.append(
                        f"{provider.label} {service}: none of its {sum(part.lines.values()):,} "
                        "lines has a list price, so there is nothing to forecast."
                    )
                    continue
                forecast = mark_priced_part(forecast_series(part.daily, body.horizon_days), part)
                results.append(
                    SeriesResult(
                        id=f"{provider.id}:{service}",
                        label=f"{provider.label} {service}"
                        + (" (priced part only)" if forecast.priced_part_only else ""),
                        basis=provider.basis,
                        basis_text=provider.basis_text
                        + (
                            " Lines without a list price are not in this figure."
                            if forecast.priced_part_only
                            else ""
                        ),
                        forecast=forecast,
                    )
                )

        if databricks_config.enabled:
            by_product, dbx_holes = databricks_day_series(
                [line for piece in pieces for line in ledger.databricks_lines(piece)]
            )
            for product, daily in sorted(by_product.items()):
                results.append(
                    SeriesResult(
                        id=f"databricks:{product}",
                        label=f"Databricks {product}",
                        basis="databricks_usage_estimate",
                        basis_text=BASIS_TEXT["databricks_usage_estimate"],
                        forecast=forecast_series(daily, body.horizon_days),
                    )
                )
            if dbx_holes:
                notes.append(
                    f"{dbx_holes} Databricks product-days had a line without a price and are "
                    "left out of their series, not counted as zero."
                )
        if snowflake_config.enabled:
            by_warehouse, sf_holes = snowflake_day_series(
                [line for piece in pieces for line in ledger.snowflake_lines(piece)]
            )
            for warehouse_name, daily in sorted(by_warehouse.items()):
                results.append(
                    SeriesResult(
                        id=f"snowflake:{warehouse_name}",
                        label=f"Snowflake {warehouse_name}",
                        basis="snowflake_usage_estimate",
                        basis_text=BASIS_TEXT["snowflake_usage_estimate"],
                        forecast=forecast_series(daily, body.horizon_days),
                    )
                )
            if sf_holes:
                notes.append(
                    f"{sf_holes} Snowflake warehouse-days have no dollar figure (no price per "
                    "credit is set) and are left out of their series, not counted as zero."
                )
        if bigquery_config.enabled:
            by_project, bq_holes = bigquery_day_series(
                [line for piece in pieces for line in ledger.bigquery_lines(piece)]
            )
            for project_name, daily in sorted(by_project.items()):
                results.append(
                    SeriesResult(
                        id=f"bigquery:{project_name}",
                        label=f"BigQuery {project_name}",
                        basis="bigquery_usage_estimate",
                        basis_text=BASIS_TEXT["bigquery_usage_estimate"],
                        forecast=forecast_series(daily, body.horizon_days),
                    )
                )
            if bq_holes:
                notes.append(
                    f"{bq_holes} BigQuery project-days have no dollar figure (no price per TiB "
                    "is set) and are left out of their series, not counted as zero."
                )
        if aws_config.enabled:
            function_names: dict[str, str] = {k: v for k, v in FUNCTION_LABELS.items()}
            by_function, function_holes = function_day_series(
                [line for piece in pieces for line in ledger.function_lines(piece)]
            )
            for function_name, daily in sorted(by_function.items()):
                results.append(
                    SeriesResult(
                        id=f"function:{function_name}",
                        label=f"AWS {function_names[function_name]} (recorded calls)",
                        basis="function_usage_estimate",
                        basis_text=BASIS_TEXT["function_usage_estimate"],
                        forecast=forecast_series(daily, body.horizon_days),
                    )
                )
            if function_holes:
                notes.append(
                    f"{function_holes} Textract or Transcribe days have no dollar figure (no "
                    "recorded quantity or no price) and are left out of their series, not "
                    "counted as zero."
                )
        for provider_name, provider_settings in provider_config.items():
            if not provider_settings.enabled:
                continue
            by_provider, provider_holes = provider_day_series(
                [line for piece in pieces for line in ledger.provider_lines(piece, provider_name)]
            )
            for series_name, daily in sorted(by_provider.items()):
                results.append(
                    SeriesResult(
                        id=f"provider:{series_name}",
                        label=f"{PROVIDER_LABELS[provider_name]} (provider report)",
                        basis="provider_reported",
                        basis_text=BASIS_TEXT["provider_reported"],
                        forecast=forecast_series(daily, body.horizon_days),
                    )
                )
            if provider_holes:
                notes.append(
                    f"{provider_holes} {PROVIDER_LABELS[provider_name]} days have no reported "
                    "dollars and are left out of their series, not counted as zero."
                )
        if not results:
            notes.append("No synced usage yet, so there is nothing to forecast.")
        notes.append(
            "Each series is forecast on its own. They are different kinds of number, so no "
            "grand total is given."
        )
        return {
            "horizon_days": body.horizon_days,
            "history_through": (today - timedelta(days=1)).isoformat(),
            "series": [item.model_dump(mode="json") for item in results],
            "notes": notes,
        }

    def model_rows(
        access: Access,
        definition: ReportDefinition,
        scope: AccessScope,
    ) -> tuple[list[NativeUsageRow], datetime]:
        source_is_local(definition)
        permission = scope_for(access, scope)
        rows, synced_at = ledger.read_semoss_usage(
            SOURCE,
            definition.window,
            access.principal.identity if permission is not None else None,
        )
        allowed = allowed_applications(access)
        return [
            row
            for row in rows
            if allowed is None or row.application_id is None or row.application_id in allowed
        ], synced_at

    def aws_catalog_for_use() -> PriceCatalog | None:
        return ledger.aws_catalog()

    def enabled_cloud(cloud: CloudId) -> CloudProvider:
        provider = clouds.get(cloud)
        if provider is None or not provider.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled(
                    f"{CLOUD_LABELS[cloud]} estimates",
                    f"SEMOSS_COST_{cloud.upper()}_ENABLED",
                    "are",
                ),
            )
        return provider

    @app.get("/platform/cloud")
    def cloud_list(access: Annotated[Access, Depends(administrator)]) -> list[dict[str, object]]:
        """The clouds this deployment can read, so one page can serve them all."""
        return [
            {"id": provider.id, "label": provider.label}
            for provider in clouds.values()
            if provider.enabled
        ]

    @app.get("/platform/cloud/{cloud}/status")
    def cloud_status(
        cloud: CloudId, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        provider = clouds.get(cloud)
        if provider is None or not provider.enabled:
            return {"enabled": False}
        return {
            "enabled": True,
            "cloud": provider.id,
            "label": provider.label,
            **provider.status(),
            **ledger.cloud_status(provider.id),
            "basis": f"{provider.label} usage estimate at {provider.price_basis}; not an invoice.",
        }

    @app.get("/platform/aws/status")
    def aws_status(access: Annotated[Access, Depends(administrator)]) -> dict[str, object]:
        return cloud_status("aws", access)

    @app.post("/platform/aws/prices")
    def aws_prices(
        body: PriceCatalog, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        enabled_cloud("aws")
        existing = ledger.aws_catalog()
        ledger.save_aws_catalog(body if existing is None else existing.merged(body))
        return {"entries": len(body.entries), "sources": len(body.sources)}

    def sync_cloud(provider: CloudProvider, body: SyncRequest) -> dict[str, object]:
        collection = provider.sync(body.window, now)
        ledger.save_cloud_lines(provider.id, body.window, collection)
        priced = sum(line.amount_usd is not None for line in collection.lines)
        return {
            "lines": len(collection.lines),
            "priced_lines": priced,
            "unpriced_lines": len(collection.lines) - priced,
            "complete": collection.complete,
            "not_reached": collection.not_reached,
            "steps": [item.model_dump(mode="json", exclude_none=True) for item in collection.steps],
            "notes": cap_notes(collection.notes),
        }

    @app.post("/platform/cloud/{cloud}/sync")
    def cloud_sync(
        cloud: CloudId, body: SyncRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        provider = enabled_cloud(cloud)
        validate_sync_window(body.window, now(), ZoneInfo("UTC"), body.include_open_day)
        try:
            return sync_cloud(provider, body)
        except CloudSyncRefused as exc:
            raise HTTPException(status_code=exc.status_code, detail=exc.detail) from None

    @app.post("/platform/cloud/sync")
    def cloud_sync_all(
        body: SyncRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        """Sync every enabled cloud for the dates. One cloud failing never hides the others."""
        providers = [provider for provider in clouds.values() if provider.enabled]
        if not providers:
            raise HTTPException(status_code=404, detail=NO_CLOUD_ENABLED)
        validate_sync_window(body.window, now(), ZoneInfo("UTC"), body.include_open_day)
        results: dict[str, object] = {}
        for provider in providers:
            try:
                results[provider.id] = sync_cloud(provider, body)
            except CloudSyncRefused as exc:
                results[provider.id] = {"error": exc.detail, "status_code": exc.status_code}
        return {"results": results}

    @app.post("/platform/aws/sync")
    def aws_sync(
        body: SyncRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        return cloud_sync("aws", body, access)

    def databricks_required() -> None:
        if not databricks_config.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled("Databricks usage", "SEMOSS_COST_DATABRICKS_ENABLED"),
            )

    @app.get("/platform/databricks/status")
    def databricks_status(
        access: Annotated[Access, Depends(administrator)],
    ) -> dict[str, object]:
        if not databricks_config.enabled:
            return {"enabled": False}
        return {
            "enabled": True,
            "host": urlsplit(databricks_config.base_url).hostname,
            "workspace_filter": databricks_config.workspace_ids,
            **ledger.databricks_status(),
            "basis": (
                "Databricks DBUs at list price from the account's billing system tables; "
                "not an invoice."
            ),
        }

    @app.post("/platform/databricks/sync")
    def databricks_sync(
        body: SyncRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        databricks_required()
        validate_sync_window(body.window, now(), ZoneInfo("UTC"), body.include_open_day)
        client = SqlStatementClient(databricks_config, databricks_transport)
        try:
            collection = DatabricksCollector(databricks_config, client).collect(body.window)
        except DatabricksError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None
        finally:
            client.close()
        ledger.save_databricks_lines(body.window, collection)
        priced = sum(line.amount_usd is not None for line in collection.lines)
        return {
            "lines": len(collection.lines),
            "priced_lines": priced,
            "unpriced_lines": len(collection.lines) - priced,
            "notes": cap_notes(collection.notes),
        }

    @app.post("/platform/databricks/queries")
    def databricks_queries(
        body: QueryCompareRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        """Match each SEMOSS database query to the Databricks statement tagged with its id."""
        databricks_required()
        before = SyncWindow(start=body.window.start - timedelta(days=1), end=body.window.start)
        after = SyncWindow(start=body.window.end, end=body.window.end + timedelta(days=1))
        events: list[CostEvent] = []
        for piece in (before, body.window, after):
            with heavy_read(events_bytes(piece, EVENT_LIST_BYTES)):
                events.extend(
                    item.event
                    for item in ledger.iter_cost_events(SOURCE, piece)
                    if item.event.kind == "database"
                )
        client = SqlStatementClient(databricks_config, databricks_transport)
        try:
            fetch = HistoryReader(databricks_config, client).read(body.window)
        except DatabricksError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None
        finally:
            client.close()
        costs = warehouse_day_costs(
            (line.warehouse_id, line.day, line.amount_usd)
            for line in ledger.databricks_lines(body.window)
        )
        result = compare_queries(
            events,
            fetch,
            window=body.window,
            engine_ids=set(databricks_config.engine_ids),
            costs=costs,
            tolerance_seconds=body.tolerance_seconds,
        )
        if not events:
            result.notes.append(
                "No SEMOSS database queries are synced for these dates. Sync database queries "
                "first to compare."
            )
        return result.model_dump(mode="json")

    def snowflake_required() -> None:
        if not snowflake_config.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled("Snowflake usage", "SEMOSS_COST_SNOWFLAKE_ENABLED"),
            )

    @app.get("/platform/snowflake/status")
    def snowflake_status(
        access: Annotated[Access, Depends(administrator)],
    ) -> dict[str, object]:
        if not snowflake_config.enabled:
            return {"enabled": False}
        return {
            "enabled": True,
            "host": urlsplit(snowflake_config.base_url).hostname,
            "warehouse": snowflake_config.warehouse,
            "credit_price_set": snowflake_config.credit_usd is not None,
            **ledger.snowflake_status(),
            "basis": (
                "Snowflake credits from the account usage views, in dollars at the price per "
                "credit you set; not an invoice."
            ),
        }

    @app.post("/platform/snowflake/sync")
    def snowflake_sync(
        body: SyncRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        snowflake_required()
        validate_sync_window(body.window, now(), ZoneInfo("UTC"), body.include_open_day)
        client = SqlApiClient(snowflake_config, snowflake_transport)
        try:
            collection = SnowflakeCollector(snowflake_config, client).collect(body.window)
        except SnowflakeError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None
        finally:
            client.close()
        ledger.save_snowflake_lines(body.window, collection)
        priced = sum(line.amount_usd is not None for line in collection.lines)
        return {
            "lines": len(collection.lines),
            "priced_lines": priced,
            "unpriced_lines": len(collection.lines) - priced,
            "notes": cap_notes(collection.notes),
        }

    @app.post("/platform/snowflake/estimates")
    def snowflake_estimates(
        window: LinesRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        snowflake_required()
        lines = ledger.snowflake_lines(window)
        return {
            **page_lines(lines, window.offset),
            "totals": {
                name: {
                    "credits": str(credits),
                    "known_usd": None if usd is None else str(usd),
                    "hours_metered": hours,
                }
                for name, (credits, usd, hours) in totals_by_warehouse(lines).items()
            },
            "days_with_usage": len({line.day for line in lines}),
            "days_in_window": len(days_in(window)),
            "notes": [
                "Snowflake credits are metered by Snowflake. Dollars are credits times the "
                "price per credit you set: not an invoice.",
                "Storage, data transfer and serverless features are not included.",
                *(
                    []
                    if snowflake_config.credit_usd is not None
                    else ["No price per credit is set, so dollars are unavailable, not zero."]
                ),
            ],
        }

    @app.post("/platform/snowflake/queries")
    def snowflake_queries(
        body: QueryCompareRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        """Match each SEMOSS database query to the Snowflake statement tagged with its id."""
        snowflake_required()
        before = SyncWindow(start=body.window.start - timedelta(days=1), end=body.window.start)
        after = SyncWindow(start=body.window.end, end=body.window.end + timedelta(days=1))
        events: list[CostEvent] = []
        for piece in (before, body.window, after):
            with heavy_read(events_bytes(piece, EVENT_LIST_BYTES)):
                events.extend(
                    item.event
                    for item in ledger.iter_cost_events(SOURCE, piece)
                    if item.event.kind == "database"
                )
        client = SqlApiClient(snowflake_config, snowflake_transport)
        try:
            statements, fetch_notes = SnowflakeCollector(snowflake_config, client).statements(
                body.window
            )
        except SnowflakeError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None
        finally:
            client.close()
        result = compare_snowflake_queries(
            events,
            statements,
            window=body.window,
            engine_ids=set(snowflake_config.engine_ids),
            credit_usd=snowflake_config.credit_usd,
            tolerance_seconds=body.tolerance_seconds,
            notes=fetch_notes,
        )
        if not events:
            result.notes.append(
                "No SEMOSS database queries are synced for these dates. Sync database queries "
                "first to compare."
            )
        return result.model_dump(mode="json")

    def bigquery_required() -> None:
        if not bigquery_config.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled("BigQuery usage", "SEMOSS_COST_BIGQUERY_ENABLED"),
            )

    def bigquery_client() -> QueryClient:
        try:
            if bigquery_adc is None:
                return QueryClient(bigquery_config, bigquery_transport)
            return QueryClient(bigquery_config, bigquery_transport, adc=bigquery_adc)
        except BigQueryError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None

    @app.get("/platform/bigquery/status")
    def bigquery_status(
        access: Annotated[Access, Depends(administrator)],
    ) -> dict[str, object]:
        if not bigquery_config.enabled:
            return {"enabled": False}
        return {
            "enabled": True,
            "projects": bigquery_config.projects,
            "locations": bigquery_config.locations,
            "price_set": bigquery_config.tib_usd is not None,
            **ledger.bigquery_status(),
            "basis": (
                "BigQuery on-demand bytes billed, from the project's job history, in dollars at "
                "the price per TiB you set; not an invoice."
            ),
        }

    @app.post("/platform/bigquery/sync")
    def bigquery_sync(
        body: SyncRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        bigquery_required()
        validate_sync_window(body.window, now(), ZoneInfo("UTC"), body.include_open_day)
        client = bigquery_client()
        try:
            collection = BigQueryCollector(bigquery_config, client).collect(body.window)
        except BigQueryError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None
        finally:
            client.close()
        ledger.save_bigquery_lines(body.window, collection)
        priced = sum(line.amount_usd is not None for line in collection.lines)
        return {
            "lines": len(collection.lines),
            "priced_lines": priced,
            "unpriced_lines": len(collection.lines) - priced,
            "notes": cap_notes(collection.notes),
        }

    @app.post("/platform/bigquery/estimates")
    def bigquery_estimates(
        window: LinesRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        bigquery_required()
        lines = ledger.bigquery_lines(window)
        return {
            **page_lines(lines, window.offset),
            "totals": {
                name: {
                    "bytes_billed": billed,
                    "known_usd": None if usd is None else str(usd),
                    "jobs": jobs,
                }
                for name, (billed, usd, jobs) in totals_by_project(lines).items()
            },
            "days_with_usage": len({line.day for line in lines}),
            "days_in_window": len(days_in(window)),
            "notes": [
                "Bytes are what BigQuery billed for on-demand queries. Dollars are those bytes "
                "times the price per TiB you set, before the monthly free TiB: not an invoice.",
                "Reservations (billed by slots), storage, streaming and other services are not "
                "included.",
                *(
                    []
                    if bigquery_config.tib_usd is not None
                    else ["No price per TiB is set, so dollars are unavailable, not zero."]
                ),
            ],
        }

    @app.post("/platform/bigquery/queries")
    def bigquery_queries(
        body: QueryCompareRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        """Match each SEMOSS database query to the BigQuery job labelled with its id."""
        bigquery_required()
        before = SyncWindow(start=body.window.start - timedelta(days=1), end=body.window.start)
        after = SyncWindow(start=body.window.end, end=body.window.end + timedelta(days=1))
        events: list[CostEvent] = []
        for piece in (before, body.window, after):
            with heavy_read(events_bytes(piece, EVENT_LIST_BYTES)):
                events.extend(
                    item.event
                    for item in ledger.iter_cost_events(SOURCE, piece)
                    if item.event.kind == "database"
                )
        client = bigquery_client()
        try:
            jobs, fetch_notes = BigQueryCollector(bigquery_config, client).jobs(body.window)
        except BigQueryError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None
        finally:
            client.close()
        result = compare_bigquery_queries(
            events,
            jobs,
            window=body.window,
            engine_ids=set(bigquery_config.engine_ids),
            tib_usd=bigquery_config.tib_usd,
            tolerance_seconds=body.tolerance_seconds,
            notes=fetch_notes,
        )
        if not events:
            result.notes.append(
                "No SEMOSS database queries are synced for these dates. Sync database queries "
                "first to compare."
            )
        return result.model_dump(mode="json")

    @app.post("/platform/databricks/estimates")
    def databricks_estimates(
        window: LinesRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        databricks_required()
        lines = ledger.databricks_lines(window)
        return {
            **page_lines(lines, window.offset),
            "totals": {
                product: {"known_usd": str(amount), "dbus": str(dbus), "unpriced_lines": unpriced}
                for product, (amount, dbus, unpriced) in totals_by_product(lines).items()
            },
            "days_with_usage": len({line.day for line in lines}),
            "days_in_window": len(days_in(window)),
            "notes": [
                "Databricks DBUs at list price: not an invoice and not billed cost.",
                "Discounts, commitments, promotions and the cloud provider's own charges for "
                "the machines and storage underneath are excluded.",
                "A line with no price is unavailable, not zero, and is left out of totals.",
            ],
        }

    @app.get("/platform/cloud/summary")
    def cloud_summary(
        window: Annotated[SyncWindow, Query()], access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        """A display-ready read of every enabled cloud for another page to draw.

        Read-only and a GET, so a page served from the same origin as SEMOSS can call it with
        the SEMOSS login it already holds. Each cloud is its own series (a day with no priced
        line is unavailable, never zero) and nothing is added across clouds. With no cloud
        enabled it answers with an empty list, not an error, so a page can say so."""
        providers = [provider for provider in clouds.values() if provider.enabled]
        days = days_in(window)
        summary: list[dict[str, object]] = []
        for provider in providers:
            lines = ledger.cloud_lines(provider.id, window, provider.line_type)
            known: dict[date, Decimal] = {}
            unpriced: dict[date, int] = {}
            for line in lines:
                unpriced.setdefault(line.day, 0)
                if line.amount_usd is None:
                    unpriced[line.day] += 1
                else:
                    known[line.day] = known.get(line.day, Decimal(0)) + line.amount_usd
            summary.append(
                {
                    "id": provider.id,
                    "label": provider.label,
                    "basis": f"{provider.label} usage estimate at {provider.price_basis}; "
                    "not an invoice.",
                    "days": [
                        {
                            "day": day.isoformat(),
                            "known_usd": str(money(known[day])) if day in known else None,
                            "unpriced_lines": unpriced.get(day, 0),
                        }
                        for day in days
                    ],
                    "services": [
                        {
                            "service": service,
                            "known_usd": str(money(amount)),
                            "unpriced_lines": missing,
                        }
                        for service, (amount, missing) in totals_by_service(lines).items()
                    ],
                    "days_with_estimates": len(unpriced),
                    "notes": [
                        provider.exclusions,
                        *provider.service_notes({line.service for line in lines}),
                    ],
                }
            )
        return {
            "window": {"start": window.start.isoformat(), "end": window.end.isoformat()},
            "clouds": summary,
            "notes": [
                "A line with no price is unavailable, not zero, and is left out of totals.",
                "Each cloud is its own figure; they are not added together.",
            ],
        }

    @app.post("/platform/cloud/estimates")
    def cloud_estimates_all(
        window: LinesRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        """Every enabled cloud's estimate for the dates, kept as separate rows per cloud."""
        providers = [provider for provider in clouds.values() if provider.enabled]
        if not providers:
            raise HTTPException(status_code=404, detail=NO_CLOUD_ENABLED)
        lines = sorted(
            (
                line
                for provider in providers
                for line in ledger.cloud_lines(provider.id, window, provider.line_type)
            ),
            key=lambda line: (line.day, line.cloud, line.service, line.component, line.resource_id),
        )
        totals: list[dict[str, object]] = []
        for provider in providers:
            mine = [line for line in lines if line.cloud == provider.id]
            totals.extend(
                {
                    "cloud": provider.id,
                    "label": provider.label,
                    "service": service,
                    "known_usd": str(amount),
                    "unpriced_lines": unpriced,
                }
                for service, (amount, unpriced) in totals_by_service(mine).items()
            )
        notes: list[str] = []
        for provider in providers:
            mine = [line for line in lines if line.cloud == provider.id]
            notes.extend(
                [
                    f"{provider.label} usage estimate at {provider.price_basis}: not an invoice "
                    "and not billed cost.",
                    provider.exclusions,
                    *provider.service_notes({line.service for line in mine}),
                ]
            )
        notes.append("A line with no price is unavailable, not zero, and is left out of totals.")
        if len(providers) > 1:
            notes.append("Each cloud is its own figure; they are not added together.")
        return {
            **page_lines(lines, window.offset),
            "clouds": [{"id": provider.id, "label": provider.label} for provider in providers],
            "totals": totals,
            "days_with_estimates": len({line.day for line in lines}),
            "days_in_window": len(days_in(window)),
            "notes": notes,
        }

    @app.post("/platform/cloud/{cloud}/estimates")
    def cloud_estimates(
        cloud: CloudId, window: LinesRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        provider = enabled_cloud(cloud)
        lines = ledger.cloud_lines(provider.id, window, provider.line_type)
        return {
            **page_lines(lines, window.offset),
            "totals": {
                service: {"known_usd": str(amount), "unpriced_lines": unpriced}
                for service, (amount, unpriced) in totals_by_service(lines).items()
            },
            "days_with_estimates": len({line.day for line in lines}),
            "days_in_window": len(days_in(window)),
            "notes": [
                f"{provider.label} usage estimate at {provider.price_basis}: not an invoice "
                "and not billed cost.",
                provider.exclusions,
                "A line with no price is unavailable, not zero, and is left out of totals.",
                *provider.service_notes({line.service for line in lines}),
            ],
        }

    @app.post("/platform/aws/estimates")
    def aws_estimates(
        window: LinesRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        return cloud_estimates("aws", window, access)

    def semoss_rows_by_utc_day(window: SyncWindow) -> list[NativeUsageRow]:
        """SEMOSS rows whose UTC date is in the window.

        Bedrock's token metrics and invocation log are bucketed by UTC day, so comparing
        them with SEMOSS means counting SEMOSS by UTC day too, whatever zone reports use.
        Raises MissingEntity when nothing has been synced."""
        before = SyncWindow(start=window.start - timedelta(days=1), end=window.start)
        after = SyncWindow(start=window.end, end=window.end + timedelta(days=1))
        rows: list[NativeUsageRow] = []
        for part in (before, window, after):
            rows.extend(ledger.read_semoss_usage(SOURCE, part, None)[0])
        return [
            row
            for row in rows
            if window.start <= row.occurred_at.astimezone(UTC).date() < window.end
        ]

    @app.post("/platform/aws/bedrock-reconciliation")
    def bedrock_reconciliation(
        body: ReconcileRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        if not aws_config.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled("AWS estimates", "SEMOSS_COST_AWS_ENABLED", "are"),
            )
        try:
            rows = semoss_rows_by_utc_day(body.window)
        except MissingEntity:
            raise HTTPException(
                status_code=409,
                detail="Sync SEMOSS model usage first: there is nothing to compare Bedrock with.",
            ) from None
        names = ledger.names(SOURCE, "engine", {row.model_id for row in rows})
        result = reconcile(
            rows,
            ledger.aws_lines(body.window),
            window=body.window,
            names=names,
            settings=aws_config,
            tolerance_percent=body.tolerance_percent,
        )
        return result.model_dump(mode="json")

    def provider_required(provider: Provider) -> ProviderSettings:
        found = provider_config[provider]
        if not found.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled(
                    f"{PROVIDER_LABELS[provider]} usage", f"SEMOSS_COST_{provider.upper()}_ENABLED"
                ),
            )
        return found

    @app.get("/platform/providers/status")
    def providers_status(
        access: Annotated[Access, Depends(administrator)],
    ) -> dict[str, object]:
        enabled = {name: item for name, item in provider_config.items() if item.enabled}
        if not enabled:
            return {"enabled": False}
        return {
            "enabled": True,
            "providers": {
                name: {
                    "label": PROVIDER_LABELS[name],
                    "scope_ids": item.scope_ids,
                    "mapped_models": len(item.models),
                    "compares_models": name in MODEL_PROVIDERS,
                    **ledger.provider_status(name),
                }
                for name, item in enabled.items()
            },
            "basis": (
                "Usage and dollars from each provider's own organization report; not an invoice."
            ),
        }

    @app.post("/platform/providers/sync")
    def providers_sync(
        body: ProviderSyncRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        settings_for = provider_required(body.provider)
        validate_sync_window(body.window, now(), ZoneInfo("UTC"), body.include_open_day)
        try:
            client = ProviderClient(settings_for, provider_transport)
        except ProviderError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None
        try:
            collection = ProviderCollector(settings_for, client).collect(body.window)
        except ProviderError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None
        finally:
            client.close()
        ledger.save_provider_lines(body.window, collection)
        return {
            "provider": body.provider,
            "lines": len(collection.lines),
            "token_lines": sum(line.kind == "tokens" for line in collection.lines),
            "cost_lines": sum(line.kind == "cost" for line in collection.lines),
            "notes": cap_notes(collection.notes),
        }

    @app.post("/platform/providers/estimates")
    def providers_estimates(
        window: ProviderLinesRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        provider_required(window.provider)
        lines = ledger.provider_lines(window, window.provider)
        models: dict[str, dict[str, object]] = {}
        for model_name in sorted({line.model for line in lines if line.model}):
            mine = [line for line in lines if line.model == model_name]
            costs = [line.amount_usd for line in mine if line.amount_usd is not None]
            models[model_name] = {
                "requests": sum(line.requests or 0 for line in mine),
                "input_tokens": sum(line.input_tokens or 0 for line in mine),
                "output_tokens": sum(line.output_tokens or 0 for line in mine),
                "cached_input_tokens": sum(line.cached_input_tokens or 0 for line in mine),
                "reported_usd": str(sum(costs, Decimal(0))) if costs else None,
            }
        by_item: dict[str, Decimal] = {}
        for line in lines:
            if line.kind == "cost" and line.amount_usd is not None:
                by_item[line.item] = by_item.get(line.item, Decimal(0)) + line.amount_usd
        paid = [line.amount_usd for line in lines if line.kind == "cost" and line.amount_usd]
        loose = [line.amount_usd for line in lines if line.kind == "cost" and not line.model]
        return {
            **page_lines(lines, window.offset),
            "models": models,
            "items": {name: str(total) for name, total in sorted(by_item.items())},
            "reported_usd": str(sum(paid, Decimal(0)))
            if lines and any(line.kind == "cost" for line in lines)
            else None,
            "unattributed_usd": str(sum((x for x in loose if x is not None), Decimal(0)))
            if loose
            else None,
            "days_with_usage": len({line.day for line in lines}),
            "days_in_window": len(days_in(window)),
            "notes": [
                f"{PROVIDER_LABELS[window.provider]}'s own organization report, for every caller "
                "of its keys. Dollars are its report, not an invoice.",
                COST_NOTES[window.provider],
            ],
        }

    @app.post("/platform/providers/reconciliation")
    def providers_reconciliation(
        body: ProviderReconcileRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        settings_for = provider_required(body.provider)
        try:
            rows = semoss_rows_by_utc_day(body.window)
        except MissingEntity:
            raise HTTPException(
                status_code=409,
                detail="Sync SEMOSS model usage first: there is nothing to compare with.",
            ) from None
        names = ledger.names(SOURCE, "engine", {row.model_id for row in rows})
        result = reconcile_provider(
            body.provider,
            rows,
            ledger.provider_lines(body.window, body.provider),
            window=body.window,
            names=names,
            settings=settings_for,
            tolerance_percent=body.tolerance_percent,
        )
        return result.model_dump(mode="json")

    @app.post("/platform/aws/bedrock-calls")
    def bedrock_calls(
        body: CallCompareRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        if not aws_config.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled("AWS estimates", "SEMOSS_COST_AWS_ENABLED", "are"),
            )
        if not aws_config.bedrock_log_group:
            raise HTTPException(
                status_code=404,
                detail="Bedrock invocation-log matching is not configured. Set "
                "SEMOSS_COST_AWS_BEDROCK_LOG_GROUP to the log group that holds the invocation "
                "log and restart the add-on; Integrations, Setup and access says what it needs.",
            )
        try:
            rows = semoss_rows_by_utc_day(body.window)
        except MissingEntity:
            raise HTTPException(
                status_code=409,
                detail="Sync SEMOSS model usage first: there are no SEMOSS calls to match.",
            ) from None
        try:
            fetched = InvocationLogReader(aws_config, aws_session).read(body.window)
        except InvocationLogError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from None
        names = ledger.names(SOURCE, "engine", {row.model_id for row in rows})
        result = compare_calls(
            model_events(rows),
            fetched.calls,
            window=body.window,
            names=names,
            settings=aws_config,
            tolerance_seconds=body.tolerance_seconds,
            truncated_days=fetched.truncated_days,
            skipped_records=fetched.skipped_records,
        )
        return result.model_dump(mode="json")

    @app.post("/platform/aws/athena-queries")
    def athena_queries(
        body: QueryCompareRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        """Match each SEMOSS database query to the Athena query tagged with its id, with the
        dollars Athena bills for that query."""
        if not aws_config.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled("AWS estimates", "SEMOSS_COST_AWS_ENABLED", "are"),
            )
        before = SyncWindow(start=body.window.start - timedelta(days=1), end=body.window.start)
        after = SyncWindow(start=body.window.end, end=body.window.end + timedelta(days=1))
        events: list[CostEvent] = []
        for piece in (before, body.window, after):
            with heavy_read(events_bytes(piece, EVENT_LIST_BYTES)):
                events.extend(
                    item.event
                    for item in ledger.iter_cost_events(SOURCE, piece)
                    if item.event.kind == "database"
                )
        session = aws_session
        if session is None:
            from semoss_cost.aws_usage import default_session

            session = default_session()
        reader = AthenaReader(aws_config.tag, session.client, now=now)
        notes: list[str] = []
        queries = []
        try:
            for region in aws_config.regions:
                read = reader.read_region(region, body.window)
                queries.extend(read.queries)
                notes.extend(read.notes)
        except Exception as exc:
            code = getattr(exc, "response", {}).get("Error", {}).get("Code")
            raise HTTPException(
                status_code=502,
                detail=f"Athena could not be read: {code or type(exc).__name__}",
            ) from None
        catalog = aws_catalog_for_use()
        prices = {}
        for region in aws_config.regions:
            entry = (
                IndexedCatalog(catalog).get("athena_tb", "standard", region) if catalog else None
            )
            if entry is not None:
                prices[region] = entry.tiers[0].usd
        if not prices:
            notes.append(
                "There is no Athena price in the price catalog, so dollars are unavailable. "
                "Sync AWS estimates with prices first."
            )
        result = compare_athena_queries(
            events,
            queries,
            window=body.window,
            engine_ids=set(aws_config.athena_engines),
            usd_per_tb=prices,
            tolerance_seconds=body.tolerance_seconds,
            notes=notes,
        )
        if not events:
            result.notes.append(
                "No SEMOSS database queries are synced for these dates. Sync database queries "
                "first to compare."
            )
        return result.model_dump(mode="json")

    def function_prices() -> PriceLookup:
        catalog = aws_catalog_for_use()
        indexed = IndexedCatalog(catalog) if catalog else None

        def price_of(service: str, key: str, region: str) -> Decimal | None:
            entry = indexed.get(service, key, region) if indexed else None  # type: ignore[arg-type]
            return entry.tiers[0].usd if entry is not None else None

        return price_of

    @app.get("/platform/functions/status")
    def functions_status(access: Annotated[Access, Depends(administrator)]) -> dict[str, object]:
        if not aws_config.enabled:
            return {"enabled": False}
        return {
            "enabled": True,
            **ledger.function_status(),
            "last_failure": ledger.sync_failures(SOURCE).get("function"),
            "basis": (
                "Pages and audio SEMOSS recorded for its Textract and Transcribe engines, at "
                "AWS on-demand list price; an estimate, not an invoice."
            ),
        }

    @app.post("/platform/functions/sync")
    def functions_sync(
        body: SyncRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        if not aws_config.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled("AWS estimates", "SEMOSS_COST_AWS_ENABLED", "are"),
            )
        try:
            calls = FunctionConnector(
                access.session.client.source(), transport=transport
            ).fetch_calls(body.window, now=now(), include_open_day=body.include_open_day)
        except ConnectorError as exc:
            ledger.record_sync_failure(SOURCE, "function", exc.code, str(exc))
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from None
        ledger.clear_sync_failure(SOURCE, "function")
        collection = collect_function_usage(calls, body.window, function_prices())
        ledger.save_function_lines(body.window, collection)
        return {
            "calls": collection.calls_read,
            "lines": len(collection.lines),
            "notes": cap_notes(collection.notes),
        }

    @app.post("/platform/functions/estimates")
    def functions_estimates(
        window: LinesRequest, access: Annotated[Access, Depends(administrator)]
    ) -> dict[str, object]:
        if not aws_config.enabled:
            raise HTTPException(
                status_code=404,
                detail=not_enabled("AWS estimates", "SEMOSS_COST_AWS_ENABLED", "are"),
            )
        lines = ledger.function_lines(window)
        totals: dict[str, dict[str, object]] = {}
        for name in sorted({line.kind for line in lines}):
            mine = [line for line in lines if line.kind == name]
            known = [line.usd for line in mine if line.usd is not None]
            totals[name] = {
                "calls": sum(line.calls for line in mine),
                "failed_calls": sum(line.failed_calls for line in mine),
                "unpriced_calls": sum(line.unpriced_calls for line in mine),
                "pages": sum(line.pages or 0 for line in mine) if name == "TEXTRACT" else None,
                "audio_seconds": sum(line.audio_seconds or 0 for line in mine)
                if name == "TRANSCRIBE"
                else None,
                "usd": str(sum(known, Decimal(0))) if known else None,
            }
        return {
            **page_lines(lines, window.offset),
            "totals": totals,
            "days_with_usage": len({line.day for line in lines}),
            "days_in_window": len(days_in(window)),
            "notes": collect_notes(lines, sum(line.calls for line in lines)),
        }

    @app.get("/platform/report-options")
    def report_options(
        access: Annotated[Access, Depends(authenticated)],
        scope: AccessScope = "personal",
    ) -> dict[str, object]:
        today = local_day(now(), day_zone)
        definition = ReportDefinition(
            name="My native AI usage" if scope == "personal" else "Native AI usage, all users",
            source_id=SOURCE,
            window=SyncWindow(start=today.replace(day=1), end=today + timedelta(days=1)),
        )
        try:
            rows, _ = model_rows(access, definition, scope)
        except MissingEntity:
            # nothing has been synced yet: the report page still opens, with nothing to pick
            rows = []
        return {
            "groups": {**GROUP_LABELS, "day": f"Day ({config.timezone})"},
            "metrics": METRIC_LABELS,
            "default": definition.model_dump(mode="json"),
            "names": names_for(
                access, [row.application_id for row in rows], [row.model_id for row in rows]
            ),
            "applications": sorted({row.application_id for row in rows if row.application_id}),
            "models": sorted({row.model_id for row in rows}),
            "users": sorted(
                {
                    json.dumps(
                        {"user_id": row.user_id, "login_type": row.user_type},
                        separators=(",", ":"),
                    )
                    for row in rows
                    if row.user_id is not None and row.user_type is not None
                }
            ),
            "source_status": "Connected model metadata. Completeness unknown; not a cloud invoice.",
        }

    @app.post("/platform/reports/run")
    def run_report(
        definition: ReportDefinition,
        access: Annotated[Access, Depends(authenticated)],
        scope: AccessScope = "personal",
    ) -> CustomReport:
        permission = scope_for(access, scope)
        identity = access.principal.identity if permission is not None else None
        with heavy_read(native_bytes(definition.window, identity)):
            rows, synced_at = model_rows(access, definition, scope)
            result = build_report(definition, rows, zone=day_zone)
            result.last_sync_at = synced_at
            result.names = names_for(
                access,
                [row.application_id for row in rows],
                [row.model_id for row in rows],
            )
            if definition.group_by in ("application", "model"):
                for group in result.groups:
                    group.label = " / ".join(
                        result.names.get(value, value) if value is not None else "[unassigned]"
                        for value in group.key
                    )
            return result

    @app.get("/platform/report-views")
    def views(access: Annotated[Access, Depends(authenticated)]) -> list[StoredReportView]:
        return ledger.report_views(access.principal.owner)

    def view_owner(access: Access, visibility: Visibility) -> str:
        if visibility == "shared":
            if not access.principal.is_admin:
                raise HTTPException(status_code=403, detail="Publishing requires SEMOSS admin")
            return "shared"
        return access.principal.owner

    @app.put("/platform/report-views/{visibility}/{view_id}")
    def save_view(
        visibility: Visibility,
        view_id: Identifier,
        definition: ReportDefinition,
        access: Annotated[Access, Depends(authenticated)],
        expected_version: Annotated[int, Query(ge=0)] = 0,
    ) -> StoredReportView:
        source_is_local(definition)
        return ledger.save_report_view(
            view_owner(access, visibility), view_id, definition, expected_version
        )

    @app.delete("/platform/report-views/{visibility}/{view_id}")
    def delete_view(
        visibility: Visibility,
        view_id: Identifier,
        access: Annotated[Access, Depends(authenticated)],
        expected_version: Annotated[int, Query(ge=1)],
    ) -> dict[str, bool]:
        ledger.delete_report_view(view_owner(access, visibility), view_id, expected_version)
        return {"deleted": True}

    def page(name: str) -> Response:
        return HTMLResponse(through_proxy((STATIC / name).read_text(encoding="utf-8"), prefix))

    @app.get("/", include_in_schema=False)
    def index() -> Response:
        return page("platform-login.html")

    @app.get("/admin", include_in_schema=False)
    def admin_page(access: Annotated[Access, Depends(authenticated)]) -> Response:
        if not access.principal.is_admin:
            # a page, not an API: send a person who is not an administrator to their own view
            return RedirectResponse(f"{prefix}/my-costs", status_code=303)
        return page("platform.html")

    @app.get("/my-costs", include_in_schema=False)
    def personal_page(access: Annotated[Access, Depends(authenticated)]) -> Response:
        return page("platform-user.html")

    @app.get("/embed/applications", include_in_schema=False)
    def embedded_applications() -> Response:
        # The page signs in and loads data itself, so the cost view can sit in a frame.
        return page("platform-embed.html")

    @app.get("/native-reports", include_in_schema=False)
    def reports(access: Annotated[Access, Depends(authenticated)]) -> Response:
        return page("reports.html")

    @app.get("/{asset}", include_in_schema=False)
    def static_file(asset: str) -> FileResponse:
        if asset not in {
            "platform.js",
            "platform.css",
            "demo.css",
            "shared.js",
            "reports.js",
            "platform-login.js",
            "platform-user.js",
            "platform-ui.js",
            "platform-workspace.js",
            "platform-embed.js",
        }:
            raise HTTPException(status_code=404, detail="Not found")
        return FileResponse(STATIC / asset)

    return app
