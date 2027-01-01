import html
import logging
import os
import secrets
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import TypeAdapter, ValidationError

from semoss_cost.adapters import ADAPTERS
from semoss_cost.attribution import attribute
from semoss_cost.forecasting import ForecastRequest, ForecastResult, ForecastUnavailable, forecast
from semoss_cost.identity import resolve_person, validate_personal_tokens
from semoss_cost.ledger import ImportConflict, Ledger, MissingEntity
from semoss_cost.models import (
    BillingBatch,
    Connection,
    CostReport,
    Deployment,
    Identifier,
    ImportResult,
    SelectionPreview,
    StoredConnection,
    StoredDeployment,
)
from semoss_cost.people import PersonalAccess, PersonalUsageReport, personal_usage
from semoss_cost.pricing import (
    PricedUsage,
    PricingPreview,
    PricingProfile,
    PricingUnavailable,
    StoredPricingProfile,
    preview_pricing,
)
from semoss_cost.reports import CustomReport, ReportDefinition, StoredReportView, build_report
from semoss_cost.selection import select_records
from semoss_cost.semoss_connector import (
    ConnectorError,
    SemossConnector,
    SemossSource,
    load_semoss_sources,
)
from semoss_cost.semoss_usage import NativeSyncResult, NativeUsageReport, SemossIdentity, SyncWindow
from semoss_cost.setup_guide import fix_for
from semoss_cost.usage import UsageEstimate, UsageEvent, UsageSummary, estimate, summarize_usage

logger = logging.getLogger(__name__)
bearer = HTTPBearer(auto_error=False)


def validate_period(start: date, end: date) -> None:
    if start >= end:
        raise HTTPException(status_code=422, detail="end must be later than start (exclusive)")


def create_app(
    *,
    database_path: Path | None = None,
    api_token: str | None = None,
    personal_tokens: dict[str, PersonalAccess] | None = None,
    personal_cookie: str | None = None,
    semoss_sources: dict[str, SemossSource] | None = None,
    semoss_transport: httpx.BaseTransport | None = None,
    interactive_docs: bool = True,
) -> FastAPI:
    token = api_token if api_token is not None else os.environ.get("SEMOSS_COST_API_TOKEN", "")
    if len(token) < 32 or any(character.isspace() for character in token):
        raise ValueError("SEMOSS_COST_API_TOKEN must contain at least 32 non-whitespace characters")
    readers = validate_personal_tokens(token, personal_tokens or {})
    path = (
        database_path
        if database_path is not None
        else Path(os.environ.get("SEMOSS_COST_DB", "data/cost.db"))
    )
    ledger = Ledger(path)
    local_sources = TypeAdapter(dict[Identifier, SemossSource]).validate_python(
        load_semoss_sources() if semoss_sources is None else semoss_sources
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        ledger.initialize()
        yield

    app = FastAPI(
        title="SEMOSS Cost",
        version="0.1.0",
        lifespan=lifespan,
        docs_url="/docs" if interactive_docs else None,
        redoc_url="/redoc" if interactive_docs else None,
        openapi_url="/openapi.json" if interactive_docs else None,
        description="Fixture billing and read-only SEMOSS usage metadata; not provider billing.",
    )

    def authorize(
        credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
    ) -> None:
        if credentials is None or not secrets.compare_digest(
            credentials.credentials.encode(), token.encode()
        ):
            raise HTTPException(
                status_code=401,
                detail="Valid bearer token required",
                headers={"WWW-Authenticate": "Bearer"},
            )

    def authorize_person(
        request: Request,
        credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
    ) -> PersonalAccess:
        supplied: str | None = None
        if request.headers.get("authorization") is not None:
            supplied = credentials.credentials if credentials is not None else None
        elif personal_cookie is not None:
            supplied = request.cookies.get(personal_cookie)
        access = resolve_person(supplied, readers)
        if access is None:
            raise HTTPException(
                status_code=401,
                detail="Valid personal credential required",
                headers={"WWW-Authenticate": "Bearer"},
            )
        return access

    @app.exception_handler(MissingEntity)
    async def missing_entity(request: Request, exc: MissingEntity) -> JSONResponse:
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    @app.exception_handler(ImportConflict)
    async def import_conflict(request: Request, exc: ImportConflict) -> JSONResponse:
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.exception_handler(ForecastUnavailable)
    async def forecast_unavailable(request: Request, exc: ForecastUnavailable) -> JSONResponse:
        return JSONResponse(status_code=422, content={"detail": str(exc)})

    @app.exception_handler(PricingUnavailable)
    async def pricing_unavailable(request: Request, exc: PricingUnavailable) -> JSONResponse:
        return JSONResponse(status_code=422, content={"detail": str(exc)})

    @app.exception_handler(sqlite3.Error)
    async def storage_failure(request: Request, exc: sqlite3.Error) -> JSONResponse:
        logger.error("Cost ledger storage operation failed", exc_info=exc)
        return JSONResponse(status_code=503, content={"detail": "Cost ledger storage unavailable"})

    @app.exception_handler(ConnectorError)
    async def connector_failure(request: Request, exc: ConnectorError) -> Response:
        logger.warning("SEMOSS connector failed: %s", exc.code)
        fix = fix_for(exc.code, exc.kind)
        if request.method == "GET" and "text/html" in request.headers.get("accept", ""):
            # a person opening a page sees words, not a JSON body
            steps = "".join(f"<li>{html.escape(step)}</li>" for step in fix)
            return HTMLResponse(
                status_code=exc.status_code,
                content=(
                    '<!doctype html><html lang="en"><head><meta charset="utf-8">'
                    "<title>SEMOSS cost: cannot reach SEMOSS</title></head><body>"
                    "<h1>The cost pages cannot get what they need from SEMOSS</h1>"
                    f"<p>{html.escape(str(exc))}</p>"
                    + (f"<h2>To fix</h2><ol>{steps}</ol>" if steps else "")
                    + "<p>Reload this page once it is fixed.</p></body></html>"
                ),
            )
        return JSONResponse(
            status_code=exc.status_code,
            content={"code": exc.code, "detail": str(exc), "fix": fix},
        )

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/connections", dependencies=[Depends(authorize)])
    def connections(
        limit: Annotated[int, Query(ge=1, le=100)] = 100,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> list[StoredConnection]:
        return ledger.list_connections(limit, offset)

    @app.put("/connections/{connection_id}", dependencies=[Depends(authorize)])
    def put_connection(connection_id: Identifier, definition: Connection) -> StoredConnection:
        return ledger.put_connection(connection_id, definition)

    @app.post("/connections/{connection_id}/imports", dependencies=[Depends(authorize)])
    def import_batch(connection_id: Identifier, batch: BillingBatch) -> ImportResult:
        connection = ledger.get_connection(connection_id)
        return ledger.import_batch(connection_id, ADAPTERS[connection.provider].normalize(batch))

    @app.put("/deployments/{deployment_id}", dependencies=[Depends(authorize)])
    def put_deployment(deployment_id: Identifier, definition: Deployment) -> StoredDeployment:
        return ledger.put_deployment(deployment_id, definition)

    @app.get("/deployments/{deployment_id}", dependencies=[Depends(authorize)])
    def get_deployment(deployment_id: Identifier) -> StoredDeployment:
        return ledger.get_deployment(deployment_id)

    @app.post("/deployments/preview", dependencies=[Depends(authorize)])
    def preview(
        definition: Deployment,
        start: date,
        end: date,
        limit: Annotated[int, Query(ge=1, le=1000)] = 100,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> SelectionPreview:
        validate_period(start, end)
        for connection_id in definition.connection_ids:
            ledger.get_connection(connection_id)
        records, sources = ledger.read_period(definition.connection_ids, start, end)
        selected = select_records(definition, records)
        excluded = sum(item.status == "excluded" for item in selected)
        return SelectionPreview(
            start=start,
            end=end,
            required_tags=definition.required_tags,
            sources=sources,
            total_records=len(selected),
            included_record_count=len(selected) - excluded,
            excluded_record_count=excluded,
            ambiguous_record_count=sum(item.status == "ambiguous" for item in selected),
            limit=limit,
            offset=offset,
            records=selected[offset : offset + limit],
        )

    @app.get("/deployments/{deployment_id}/costs", dependencies=[Depends(authorize)])
    def costs(deployment_id: Identifier, start: date, end: date) -> CostReport:
        validate_period(start, end)
        deployment = ledger.get_deployment(deployment_id)
        records, sources = ledger.read_period(deployment.definition.connection_ids, start, end)
        return attribute(deployment, records, sources, start, end)

    @app.post("/deployments/{deployment_id}/forecast", dependencies=[Depends(authorize)])
    def cost_forecast(deployment_id: Identifier, settings: ForecastRequest) -> ForecastResult:
        deployment = ledger.get_deployment(deployment_id)
        records, _ = ledger.read_period(
            deployment.definition.connection_ids, settings.history_start, settings.history_end
        )
        return forecast(deployment, records, settings)

    @app.post("/usage", dependencies=[Depends(authorize)])
    def record_usage(event: UsageEvent) -> UsageEstimate:
        return ledger.save_usage(estimate(event))

    @app.get("/pricing/profiles", dependencies=[Depends(authorize)])
    def pricing_profiles(
        limit: Annotated[int, Query(ge=1, le=100)] = 100,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> list[StoredPricingProfile]:
        return ledger.list_pricing_profiles(limit, offset)

    @app.post("/pricing/preview", dependencies=[Depends(authorize)])
    def pricing_preview(definition: PricingProfile) -> PricingPreview:
        return preview_pricing(definition)

    @app.put("/pricing/profiles/{profile_id}", dependencies=[Depends(authorize)])
    def put_pricing_profile(
        profile_id: Identifier,
        definition: PricingProfile,
        expected_version: Annotated[int, Query(ge=0)] = 0,
    ) -> StoredPricingProfile:
        return ledger.put_pricing_profile(profile_id, definition, expected_version)

    @app.get("/pricing/profiles/{profile_id}", dependencies=[Depends(authorize)])
    def pricing_profile(
        profile_id: Identifier,
        version: Annotated[int | None, Query(ge=1)] = None,
    ) -> StoredPricingProfile:
        return ledger.get_pricing_profile(profile_id, version)

    @app.post("/usage/priced", dependencies=[Depends(authorize)])
    def record_priced_usage(request: PricedUsage) -> UsageEstimate:
        return ledger.save_priced_usage(request)

    @app.get("/deployments/{deployment_id}/estimates", dependencies=[Depends(authorize)])
    def usage_estimates(deployment_id: Identifier, start: date, end: date) -> UsageSummary:
        validate_period(start, end)
        deployment = ledger.get_deployment(deployment_id)
        events = ledger.read_usage(deployment.definition.connection_ids, start, end)
        return summarize_usage(deployment, events, start, end)

    @app.get("/me/deployments/{deployment_id}/estimates")
    def my_estimates(
        deployment_id: Identifier,
        start: date,
        end: date,
        access: Annotated[PersonalAccess, Depends(authorize_person)],
        response: Response,
    ) -> PersonalUsageReport:
        if deployment_id not in access.deployment_ids:
            raise HTTPException(status_code=403, detail="Deployment access is not granted")
        validate_period(start, end)
        deployment = ledger.get_deployment(deployment_id)
        events = ledger.read_usage(deployment.definition.connection_ids, start, end)
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["Vary"] = "Authorization, Cookie"
        return personal_usage(access, deployment, events, start, end)

    def semoss_source(source_id: str) -> SemossSource:
        source = local_sources.get(source_id)
        if source is None:
            raise MissingEntity("SEMOSS source is not configured")
        ledger.check_semoss_binding(source_id, source.pixel_url, source.timezone)
        return source

    def native_window(start: date, end: date) -> SyncWindow:
        try:
            return SyncWindow(start=start, end=end)
        except ValidationError as exc:
            raise HTTPException(
                status_code=422,
                detail="Window must span 1-31 days with an exclusive end",
            ) from exc

    @app.get("/semoss/sources", dependencies=[Depends(authorize)])
    def semoss_source_status(response: Response) -> list[dict[str, object]]:
        response.headers["Cache-Control"] = "private, no-store"
        return [
            {
                "id": source_id,
                **semoss_source(source_id).public_config(),
                "last_sync_at": ledger.last_semoss_sync(source_id),
            }
            for source_id in sorted(local_sources)
        ]

    @app.post("/semoss/sources/{source_id}/sync", dependencies=[Depends(authorize)])
    def sync_semoss(source_id: Identifier, window: SyncWindow) -> NativeSyncResult:
        source = semoss_source(source_id)
        revision = ledger.semoss_revision(source_id)
        fetched = SemossConnector(source, transport=semoss_transport).fetch(
            window,
            now=datetime.now(UTC),
        )
        return ledger.import_semoss_usage(
            source_id,
            source.pixel_url,
            source.timezone,
            window,
            fetched,
            expected_sync=revision,
        )

    @app.get("/semoss/sources/{source_id}/usage", dependencies=[Depends(authorize)])
    def semoss_usage(
        source_id: Identifier,
        start: date,
        end: date,
        response: Response,
    ) -> NativeUsageReport:
        semoss_source(source_id)
        response.headers["Cache-Control"] = "private, no-store"
        return ledger.semoss_report(source_id, native_window(start, end))

    @app.get("/me/semoss/sources/{source_id}/usage")
    def my_semoss_usage(
        source_id: Identifier,
        start: date,
        end: date,
        access: Annotated[PersonalAccess, Depends(authorize_person)],
        response: Response,
    ) -> NativeUsageReport:
        identity = access.semoss_identities.get(source_id)
        if identity is None:
            raise HTTPException(status_code=403, detail="SEMOSS source identity is not granted")
        semoss_source(source_id)
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["Vary"] = "Authorization, Cookie"
        return ledger.semoss_report(source_id, native_window(start, end), identity)

    def report_identity(access: PersonalAccess, source_id: str) -> SemossIdentity:
        identity = access.semoss_identities.get(source_id)
        if identity is None:
            raise HTTPException(status_code=403, detail="SEMOSS source identity is not granted")
        return identity

    def run_report(definition: ReportDefinition, identity: SemossIdentity | None) -> CustomReport:
        semoss_source(definition.source_id)
        rows, synced_at = ledger.read_semoss_usage(
            definition.source_id, definition.window, identity
        )
        result = build_report(definition, rows)
        result.last_sync_at = synced_at
        return result

    @app.post("/reports/run", dependencies=[Depends(authorize)])
    def operator_report(definition: ReportDefinition, response: Response) -> CustomReport:
        response.headers["Cache-Control"] = "private, no-store"
        return run_report(definition, None)

    @app.post("/me/reports/run")
    def personal_report(
        definition: ReportDefinition,
        response: Response,
        access: Annotated[PersonalAccess, Depends(authorize_person)],
    ) -> CustomReport:
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["Vary"] = "Authorization, Cookie"
        return run_report(definition, report_identity(access, definition.source_id))

    @app.get("/report-views", dependencies=[Depends(authorize)])
    def shared_views() -> list[StoredReportView]:
        return ledger.report_views("shared")

    @app.put("/report-views/{view_id}", dependencies=[Depends(authorize)])
    def save_shared_view(
        view_id: Identifier,
        definition: ReportDefinition,
        expected_version: Annotated[int, Query(ge=0)] = 0,
    ) -> StoredReportView:
        semoss_source(definition.source_id)
        return ledger.save_report_view("shared", view_id, definition, expected_version)

    @app.delete("/report-views/{view_id}", dependencies=[Depends(authorize)])
    def delete_shared_view(
        view_id: Identifier,
        expected_version: Annotated[int, Query(ge=1)],
    ) -> dict[str, bool]:
        ledger.delete_report_view("shared", view_id, expected_version)
        return {"deleted": True}

    @app.get("/me/report-views")
    def my_views(
        response: Response,
        access: Annotated[PersonalAccess, Depends(authorize_person)],
    ) -> list[StoredReportView]:
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["Vary"] = "Authorization, Cookie"
        return [
            view
            for view in ledger.report_views(f"person:{access.person_id}")
            if view.definition.source_id in access.semoss_identities
        ]

    @app.put("/me/report-views/{view_id}")
    def save_my_view(
        view_id: Identifier,
        definition: ReportDefinition,
        access: Annotated[PersonalAccess, Depends(authorize_person)],
        expected_version: Annotated[int, Query(ge=0)] = 0,
    ) -> StoredReportView:
        report_identity(access, definition.source_id)
        semoss_source(definition.source_id)
        return ledger.save_report_view(
            f"person:{access.person_id}", view_id, definition, expected_version
        )

    @app.delete("/me/report-views/{view_id}")
    def delete_my_view(
        view_id: Identifier,
        expected_version: Annotated[int, Query(ge=1)],
        access: Annotated[PersonalAccess, Depends(authorize_person)],
    ) -> dict[str, bool]:
        ledger.delete_report_view(f"person:{access.person_id}", view_id, expected_version)
        return {"deleted": True}

    return app
