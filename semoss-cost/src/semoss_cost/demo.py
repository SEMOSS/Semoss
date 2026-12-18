import secrets
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal
from uuid import uuid4

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse
from starlette.middleware.trustedhost import TrustedHostMiddleware

from semoss_cost.api import create_app
from semoss_cost.attribution import attribute
from semoss_cost.forecasting import ForecastRequest, ForecastResult, forecast
from semoss_cost.identity import resolve_person
from semoss_cost.ledger import Ledger, MissingEntity
from semoss_cost.models import (
    BillingBatch,
    BillingRecord,
    Component,
    Connection,
    CostReport,
    Deployment,
    Identifier,
    Model,
    StoredDeployment,
    TagSelector,
    Text,
)
from semoss_cost.people import PersonalAccess
from semoss_cost.pricing import (
    PricedUsage,
    PricingPreview,
    PricingProfile,
    StoredPricingProfile,
    preview_pricing,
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
from semoss_cost.semoss_usage import NativeUsageRow, SemossIdentity, SyncWindow
from semoss_cost.usage import (
    Activity,
    UsageEstimate,
    UsageSummary,
    summarize_usage,
)

START = date(2026, 12, 1)
AS_OF = date(2026, 12, 15)
Scope = Literal["semoss", "all"]
STATIC = Path(__file__).with_name("static")
PERSONAL_COOKIE = "semoss_cost_demo_person"
PRICING_COOKIE = "semoss_cost_demo_pricing"
PRICING_ID = "synthetic-pricing"
Person = Literal["alice", "bob"]
Application = Literal["playground", "assistant"]
APPLICATION_OWNERS: dict[Application, Person] = {"playground": "alice", "assistant": "bob"}


class DemoSimulation(Model):
    application_id: Application = "playground"
    activity: Activity = "application_use"
    model: Text = "Synthetic text model"


def validate_demo_origin(request: Request) -> None:
    origin = request.headers.get("origin")
    if origin is not None and origin != str(request.base_url).rstrip("/"):
        raise HTTPException(status_code=403, detail="Cross-origin demo writes are not allowed")


class DemoState(Model):
    scope: Scope
    as_of: date
    history: CostReport
    forecast: ForecastResult
    usage: UsageSummary
    pricing: StoredPricingProfile


def demo_manifest(scope: Scope) -> StoredDeployment:
    return StoredDeployment(
        id="synthetic-demo",
        version=1,
        definition=Deployment(
            name="SEMOSS production",
            connection_ids=["synthetic"],
            required_tags={"application": "semoss", "environment": "production"}
            if scope == "semoss"
            else {},
            components=[
                Component(
                    id=component,
                    name=component.title(),
                    tag_selectors=[
                        TagSelector(connection_id="synthetic", tags={"component": component})
                    ],
                )
                for component in ("application", "inference")
            ],
        ),
    )


def demo_report_rows() -> list[NativeUsageRow]:
    rows: list[NativeUsageRow] = []
    for index, (person, application, model, cost) in enumerate(
        [
            ("alice", "playground", "text-model", 6000),
            ("alice", "assistant", "text-model", 12000),
            ("alice", "playground", "embedding-model", None),
            ("bob", "assistant", "text-model", 9000),
            ("bob", None, "embedding-model", 0),
        ]
    ):
        for kind in ("INPUT", "RESPONSE"):
            rows.append(
                NativeUsageRow.model_validate(
                    {
                        "message_id": f"report-{index}-{kind}",
                        "transaction_id": f"report-{index}",
                        "message_type": kind,
                        "occurred_at": datetime.combine(
                            AS_OF - timedelta(days=index % 3 + 1), time(12), UTC
                        ),
                        "model_id": model,
                        "application_id": application,
                        "user_id": person,
                        "user_type": "SYNTHETIC",
                        "method": "ask",
                        "tokens": 1000 if kind == "INPUT" else 200,
                        "cache_read_tokens": 100 if kind == "INPUT" else None,
                        "thinking_tokens": 20 if kind == "RESPONSE" else None,
                        "cost_micros": cost if kind == "RESPONSE" else None,
                    }
                )
            )
    return rows


def prepare_demo_database(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    try:
        with db:
            tables = {
                row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if tables and "synthetic_demo_marker" not in tables:
                raise ValueError("Refusing to use a non-demo database")
            db.execute("CREATE TABLE IF NOT EXISTS synthetic_demo_marker (version INTEGER)")
    finally:
        db.close()


def seed(ledger: Ledger) -> None:
    ledger.put_connection(
        "synthetic", Connection(name="Synthetic cloud billing", provider="fixture")
    )
    deployment = demo_manifest("semoss")
    ledger.put_deployment(deployment.id, deployment.definition)
    try:
        ledger.get_pricing_profile(PRICING_ID)
    except MissingEntity:
        ledger.put_pricing_profile(
            PRICING_ID,
            PricingProfile.model_validate(
                {
                    "name": "SEMOSS synthetic deployment",
                    "connection_id": "synthetic",
                    "currency": "USD",
                    "hosting": {
                        "provider": "aws",
                        "scope_id": "synthetic-account",
                        "region": "us-east-1",
                    },
                    "model_rates": [
                        {
                            "model": "Synthetic text model",
                            "input_per_million": "3.00",
                            "output_per_million": "15.00",
                        }
                    ],
                    "change_note": "Illustrative demo rates, not verified provider prices",
                }
            ),
        )
    existing, _ = ledger.read_period(["synthetic"], START, AS_OF)
    if existing:
        return
    records: list[BillingRecord] = []
    for day in range(14):
        for component, amount, application in [
            ("application", "10.00", "semoss"),
            ("inference", "2.00", "semoss"),
            ("shared", "1.00", "semoss"),
            ("unrelated", "90.00", "other"),
        ]:
            records.append(
                BillingRecord(
                    record_id=f"{day}-{component}",
                    billing_date=START + timedelta(days=day),
                    service=f"Synthetic {component}",
                    amount=Decimal(amount),
                    currency="USD",
                    tags={
                        "application": application,
                        "environment": "production",
                        "component": component,
                    },
                )
            )
    records.append(
        BillingRecord(
            record_id="credit",
            billing_date=AS_OF - timedelta(days=1),
            service="Synthetic credit",
            amount=Decimal("-0.50"),
            currency="USD",
            tags={"application": "semoss", "environment": "production", "component": "application"},
        )
    )
    ledger.import_batch("synthetic", BillingBatch(records=records))


def create_demo_app(*, database_path: Path | None = None) -> FastAPI:
    path = database_path if database_path is not None else Path("data/synthetic-demo.db")
    persona_tokens = {person: secrets.token_urlsafe(32) for person in ("alice", "bob")}
    pricing_token = secrets.token_urlsafe(32)
    readers = {
        token: PersonalAccess(
            person_id=person,
            deployment_ids=["synthetic-demo"],
            owned_application_ids=[
                application for application, owner in APPLICATION_OWNERS.items() if owner == person
            ],
        )
        for person, token in persona_tokens.items()
    }
    app = create_app(
        database_path=path,
        api_token=secrets.token_urlsafe(32),
        personal_tokens=readers,
        personal_cookie=PERSONAL_COOKIE,
        semoss_sources={},
    )
    app.add_middleware(
        TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost", "testserver"]
    )
    ledger = Ledger(path)
    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        prepare_demo_database(path)
        async with original_lifespan(application):
            seed(ledger)
            yield

    app.router.lifespan_context = lifespan

    def page(filename: str) -> FileResponse:
        return FileResponse(
            STATIC / filename,
            headers={
                "Content-Security-Policy": "default-src 'self'; script-src 'self'; "
                "style-src 'self'; "
                "connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
                "Cache-Control": "no-store",
            },
        )

    @app.get("/", include_in_schema=False)
    def index() -> FileResponse:
        return page("demo.html")

    @app.get("/pricing", include_in_schema=False)
    def pricing_page() -> FileResponse:
        return page("pricing.html")

    @app.get("/reports", include_in_schema=False)
    def reports_page() -> FileResponse:
        return page("reports.html")

    @app.get("/reports.js", include_in_schema=False)
    def reports_script() -> FileResponse:
        return FileResponse(STATIC / "reports.js")

    @app.get("/pricing.js", include_in_schema=False)
    def pricing_script() -> FileResponse:
        return FileResponse(STATIC / "pricing.js")

    @app.get("/shared.js", include_in_schema=False)
    def shared_script() -> FileResponse:
        return FileResponse(STATIC / "shared.js")

    @app.get("/demo.css", include_in_schema=False)
    def styles() -> FileResponse:
        return FileResponse(STATIC / "demo.css")

    @app.get("/demo.js", include_in_schema=False)
    def script() -> FileResponse:
        return FileResponse(STATIC / "demo.js")

    @app.get("/demo/state")
    def state(
        scope: Scope = "semoss",
        growth: Annotated[int, Query(ge=-100, le=500)] = 0,
    ) -> DemoState:
        deployment = demo_manifest(scope)
        records, sources = ledger.read_period(["synthetic"], START, AS_OF)
        events = ledger.read_usage(["synthetic"], AS_OF, AS_OF + timedelta(days=1))
        return DemoState(
            scope=scope,
            as_of=AS_OF,
            history=attribute(deployment, records, sources, START, AS_OF),
            forecast=forecast(
                deployment,
                records,
                ForecastRequest(
                    history_start=START,
                    history_end=AS_OF,
                    forecast_days=30,
                    spend_change_percent=Decimal(growth),
                ),
            ),
            usage=summarize_usage(deployment, events, AS_OF, AS_OF + timedelta(days=1)),
            pricing=ledger.get_pricing_profile(PRICING_ID),
        )

    @app.post("/demo/pricing/session")
    def pricing_session(request: Request, response: Response) -> dict[str, str]:
        validate_demo_origin(request)
        response.set_cookie(
            PRICING_COOKIE,
            pricing_token,
            httponly=True,
            samesite="strict",
            secure=request.url.scheme == "https",
        )
        response.headers["Cache-Control"] = "no-store"
        return {"authentication": "public-synthetic-pricing-demo-only"}

    @app.delete("/demo/pricing/session")
    def leave_pricing_session(request: Request, response: Response) -> dict[str, str]:
        validate_demo_origin(request)
        response.delete_cookie(PRICING_COOKIE)
        return {"status": "synthetic-pricing-session-cleared"}

    def authorize_pricing(request: Request) -> None:
        validate_demo_origin(request)
        if not secrets.compare_digest(
            request.cookies.get(PRICING_COOKIE, "").encode(),
            pricing_token.encode(),
        ):
            raise HTTPException(status_code=401, detail="Enter synthetic pricing admin first")

    @app.get("/demo/pricing")
    def demo_pricing(response: Response) -> StoredPricingProfile:
        response.headers["Cache-Control"] = "no-store"
        return ledger.get_pricing_profile(PRICING_ID)

    def validate_demo_profile(definition: PricingProfile) -> None:
        if definition.connection_id != "synthetic":
            raise HTTPException(
                status_code=422, detail="Demo pricing requires the synthetic connection"
            )

    @app.post("/demo/pricing/preview", dependencies=[Depends(authorize_pricing)])
    def demo_pricing_preview(definition: PricingProfile) -> PricingPreview:
        validate_demo_profile(definition)
        return preview_pricing(definition)

    @app.put("/demo/pricing", dependencies=[Depends(authorize_pricing)])
    def save_demo_pricing(
        definition: PricingProfile,
        expected_version: Annotated[int, Query(ge=1)],
    ) -> StoredPricingProfile:
        validate_demo_profile(definition)
        return ledger.put_pricing_profile(PRICING_ID, definition, expected_version)

    @app.post("/demo/persona/{person}")
    def persona(person: Person, request: Request, response: Response) -> dict[str, str]:
        validate_demo_origin(request)
        response.set_cookie(
            PERSONAL_COOKIE,
            persona_tokens[person],
            httponly=True,
            samesite="strict",
            secure=request.url.scheme == "https",
        )
        response.headers["Cache-Control"] = "no-store"
        return {"person_id": person, "authentication": "synthetic-demo-only"}

    @app.post("/demo/simulate")
    def simulate(request: Request, settings: DemoSimulation) -> UsageEstimate:
        validate_demo_origin(request)
        person = resolve_person(request.cookies.get(PERSONAL_COOKIE), readers)
        if person is None:
            raise HTTPException(status_code=401, detail="Select a synthetic demo person first")
        return ledger.save_priced_usage(
            PricedUsage.model_validate(
                {
                    "event_id": str(uuid4()),
                    "connection_id": "synthetic",
                    "occurred_at": "2026-12-15T12:00:00Z",
                    "model": settings.model,
                    "input_tokens": 1000,
                    "output_tokens": 200,
                    "profile_id": PRICING_ID,
                    "attribution": {
                        "actor_id": person.person_id,
                        "application_id": settings.application_id,
                        "application_owner_id": APPLICATION_OWNERS[settings.application_id],
                        "activity": settings.activity,
                    },
                    "tags": {
                        "application": "semoss",
                        "environment": "production",
                        "component": "inference",
                    },
                }
            )
        )

    def report_person(request: Request, response: Response) -> PersonalAccess:
        validate_demo_origin(request)
        person = resolve_person(request.cookies.get(PERSONAL_COOKIE), readers)
        if person is None:
            raise HTTPException(status_code=401, detail="Select a synthetic demo person first")
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["Vary"] = "Cookie"
        return person

    def report_rows(
        request: Request, person: PersonalAccess, scope: Visibility
    ) -> list[NativeUsageRow]:
        rows = demo_report_rows()
        if scope == "shared":
            authorize_pricing(request)
            return rows
        identity = SemossIdentity(user_id=person.person_id, login_type="SYNTHETIC")
        return [row for row in rows if row.matches(identity)]

    def demo_report_definition(definition: ReportDefinition) -> None:
        if definition.source_id != "synthetic":
            raise HTTPException(
                status_code=422, detail="Only the synthetic report source is available"
            )
        if any(identity.login_type != "SYNTHETIC" for identity in definition.identities):
            raise HTTPException(
                status_code=422, detail="Demo filters require SYNTHETIC login types"
            )

    @app.get("/demo/report-options")
    def report_options(
        request: Request, response: Response, scope: Visibility = "personal"
    ) -> dict[str, object]:
        person = report_person(request, response)
        rows = report_rows(request, person, scope)
        return {
            "metrics": METRIC_LABELS,
            "groups": GROUP_LABELS,
            "applications": sorted(
                {row.application_id for row in rows if row.application_id is not None}
            ),
            "models": sorted({row.model_id for row in rows}),
            "users": sorted({row.user_id for row in rows if row.user_id is not None}),
            "default": ReportDefinition(
                name="My application costs",
                source_id="synthetic",
                window=SyncWindow(start=START, end=AS_OF),
            ).model_dump(mode="json"),
            "source_status": (
                "Synthetic sample; independent of live simulation and pricing. "
                "Native SEMOSS: not connected here. "
                "Database, storage and GPU collectors: unavailable."
            ),
        }

    @app.post("/demo/reports/run")
    def demo_custom_report(
        definition: ReportDefinition,
        request: Request,
        response: Response,
        scope: Visibility = "personal",
    ) -> CustomReport:
        person = report_person(request, response)
        demo_report_definition(definition)
        return build_report(definition, report_rows(request, person, scope), synthetic=True)

    @app.get("/demo/report-views")
    def demo_views(request: Request, response: Response) -> list[StoredReportView]:
        person = report_person(request, response)
        return ledger.report_views(f"person:{person.person_id}")

    def view_owner(request: Request, person: PersonalAccess, visibility: Visibility) -> str:
        if visibility == "shared":
            authorize_pricing(request)
            return "shared"
        return f"person:{person.person_id}"

    @app.put("/demo/report-views/{visibility}/{view_id}")
    def save_demo_view(
        visibility: Visibility,
        view_id: Identifier,
        definition: ReportDefinition,
        request: Request,
        response: Response,
        expected_version: Annotated[int, Query(ge=0)] = 0,
    ) -> StoredReportView:
        person = report_person(request, response)
        demo_report_definition(definition)
        return ledger.save_report_view(
            view_owner(request, person, visibility),
            view_id,
            definition,
            expected_version,
        )

    @app.delete("/demo/report-views/{visibility}/{view_id}")
    def delete_demo_view(
        visibility: Visibility,
        view_id: Identifier,
        request: Request,
        response: Response,
        expected_version: Annotated[int, Query(ge=1)],
    ) -> dict[str, bool]:
        person = report_person(request, response)
        ledger.delete_report_view(
            view_owner(request, person, visibility), view_id, expected_version
        )
        return {"deleted": True}

    return app
