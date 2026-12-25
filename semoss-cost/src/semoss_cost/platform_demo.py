"""The connected workspace with synthetic data: a stand-in SEMOSS and three synthetic clouds.

Run ``python -m semoss_cost.platform_demo`` to see every page of the connected workspace,
including the cloud usage panel with AWS, Azure and GCP side by side, without a SEMOSS
instance, a cloud account or any credentials. Nothing here reads a real system:

* ``DemoSemoss`` answers the few SEMOSS calls the add-on makes (sign-in, who is an
  administrator, applications, the name catalog, model usage and database queries) with
  generated rows. Sign in as ``alice`` (administrator), ``bob`` or ``carol`` with any
  password. It listens on loopback only.
* ``DemoCloud`` is one provider class used three times. It returns generated day lines in the
  same shape the real AWS, Azure and GCP readers return, so the routes, ledger, shared-cost
  pools, forecast and page treat them exactly like real estimates. Every status and note says
  the data is synthetic.

The numbers are made up. They exist to show the interface, not to say anything about cost.
"""

import argparse
import hashlib
import json
import re
import tempfile
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import parse_qs

import httpx
import uvicorn
from fastapi import FastAPI, Query, Response
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.testclient import TestClient

from semoss_cost.aws_usage import AwsSettings
from semoss_cost.cloud import (
    CLOUD_LABELS,
    CloudCollection,
    CloudDayLine,
    CloudId,
    StepOutcome,
    days_in,
    money,
)
from semoss_cost.costing import ControlSettings, ResourceRate
from semoss_cost.embedding import base_path
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.semoss_usage import SyncWindow
from semoss_cost.series_forecast import BASIS_TEXT, SeriesBasis
from semoss_cost.setup_guide import NEEDS

PORT = 8768
USERS = ("alice", "bob", "carol")
ADMIN = "alice"
SYNTHETIC = "Synthetic demo data: no cloud account was contacted and no real cost is shown."

APPLICATIONS = {
    "app-support": "Support assistant",
    "app-research": "Research workbench",
    "app-claims": "Claims triage",
}
ENGINES = {
    "model-fast": ("Synthetic fast model", Decimal(3)),
    "model-large": ("Synthetic large model", Decimal(15)),
}
# who may open which application (an administrator may open all of them); bob owns the
# support assistant and carol owns the research workbench, so each sees an owner's summary
GRANTS = {
    ("app-support", "bob"): "OWNER",
    ("app-research", "bob"): "READ_ONLY",
    ("app-research", "carol"): "OWNER",
    ("app-claims", "carol"): "READ_ONLY",
}
LEVELS = {"OWNER": 1, "EDIT": 2, "READ_ONLY": 3}


def unit_noise(*parts: object) -> Decimal:
    """A repeatable number in [0, 1) for these parts, so the same day always looks the same."""
    digest = hashlib.sha256("|".join(str(part) for part in parts).encode()).digest()
    return Decimal(int.from_bytes(digest[:4], "big")) / Decimal(2**32)


def pick(options: tuple[str, ...], *parts: object) -> str:
    return options[int(unit_noise(*parts) * len(options))]


# --- a stand-in SEMOSS ---------------------------------------------------------------------


def model_rows(start: date, end: date) -> list[dict[str, object]]:
    """Generated model calls for each day from start to end, both included."""
    rows: list[dict[str, object]] = []
    day = start
    while day <= end:
        weekday = day.weekday() < 5
        calls = (
            90 + int(unit_noise("calls", day) * 70)
            if weekday
            else 10 + int(unit_noise("calls", day) * 14)
        )
        for n in range(calls):
            engine = "model-large" if unit_noise("engine", day, n) < 0.3 else "model-fast"
            tokens = 400 + int(unit_noise("tokens", day, n) * 5200)
            hour = 8 + int(unit_noise("hour", day, n) * 10)
            minute = int(unit_noise("minute", day, n) * 60)
            rows.append(
                {
                    "MESSAGE_ID": f"demo-{day.isoformat()}-{n:03d}",
                    "MESSAGE_TYPE": "RESPONSE",
                    "MODEL_ID": engine,
                    "TIME": f"{day.isoformat()} {hour:02d}:{minute:02d}:00",
                    "USER_ID": pick(USERS, "user", day, n),
                    "USER_TYPE": "NATIVE",
                    "APP_ID": pick(tuple(APPLICATIONS), "app", day, n),
                    "TOKENS": tokens,
                    "LATENCY_MS": 600 + int(unit_noise("latency", day, n) * 5400),
                    "COST_MICROS": int(tokens * ENGINES[engine][1]),
                }
            )
        day += timedelta(days=1)
    rows.sort(key=lambda row: str(row["MESSAGE_ID"]))
    return rows


def query_rows(start: date, end: date) -> list[list[object]]:
    """Generated database queries: id, user, type, database, start, end, milliseconds, failed."""
    rows: list[list[object]] = []
    day = start
    while day < end:
        for n in range(3 + int(unit_noise("queries", day) * 5)):
            hour = 9 + int(unit_noise("qhour", day, n) * 8)
            rows.append(
                [
                    f"demo-query-{day.isoformat()}-{n}",
                    pick(USERS, "quser", day, n),
                    "NATIVE",
                    "demo-warehouse",
                    f"{day.isoformat()} {hour:02d}:10:00",
                    None,
                    200 + int(unit_noise("ms", day, n) * 9000),
                    unit_noise("fail", day, n) < 0.05,
                ]
            )
        day += timedelta(days=1)
    return rows


def _between(expression: str) -> tuple[date, date]:
    """The first and last day an ``AdminGetEnterpriseUsage`` expression asks for."""
    found = {
        name: re.search(rf'{name}=\["(\d{{4}}-\d{{2}}-\d{{2}})"\]', expression)
        for name in ("startDate", "endDate")
    }
    if found["startDate"] is None or found["endDate"] is None:
        raise ValueError("The demo needs a start and an end date")
    return date.fromisoformat(found["startDate"][1]), date.fromisoformat(found["endDate"][1])


def _number(expression: str, name: str) -> int:
    marker = f"{name}=["
    return int(expression.split(marker)[1].split("]")[0])


def _pixel(output: object) -> httpx.Response:
    return httpx.Response(200, json={"pixelReturn": [{"operationType": ["MAP"], "output": output}]})


@dataclass
class DemoSemoss:
    """An ``httpx`` transport that behaves like the parts of SEMOSS the add-on reads."""

    grants: dict[tuple[str, str], str] = field(default_factory=lambda: dict(GRANTS))

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        cookie = request.headers.get("cookie", "")
        user = cookie.split("monolith=")[-1].split(";")[0] if "monolith=" in cookie else ""
        if user not in USERS:
            user = ""
        admin = user == ADMIN
        if path.endswith("/fetchCsrf"):
            return httpx.Response(
                200,
                json={},
                headers={
                    "X-CSRF-Token": "demo-csrf",
                    "Set-Cookie": f"monolith={user or 'prelogin'}; Path=/Monolith; Secure",
                },
            )
        if path.endswith("/login"):
            name = parse_qs(request.content.decode()).get("username", [""])[0]
            if name not in USERS:
                return httpx.Response(401, json={"success": False})
            return httpx.Response(
                200,
                json={"success": True},
                headers={"Set-Cookie": f"monolith={name}; Path=/Monolith; Secure"},
            )
        if path.endswith("/logout/ALL"):
            return httpx.Response(200, json={"success": True})
        if path.endswith("/isAdminUser"):
            return httpx.Response(200, json=admin)
        if "/auth/admin/" in path and not admin:
            return httpx.Response(403)
        if path.endswith("/getProjects"):
            return self.projects(request, user, "/auth/admin/" in path)
        if path.endswith("/getAllUsers"):
            return httpx.Response(
                200, json=[{"id": name, "type": "NATIVE", "name": name.title()} for name in USERS]
            )
        if path.endswith("/getProjectUsers"):
            project = request.url.params["projectId"]
            members = [
                {"id": member, "type": "NATIVE", "permission": permission}
                for (app, member), permission in self.grants.items()
                if app == project
            ]
            return httpx.Response(200, json={"members": members, "totalMembers": len(members)})
        if path.endswith(
            ("addProjectUserPermission", "editProjectUserPermission", "removeProjectUserPermission")
        ):
            data = {key: values[0] for key, values in parse_qs(request.content.decode()).items()}
            key = (data["projectId"], data["id"])
            if path.endswith("removeProjectUserPermission"):
                self.grants.pop(key, None)
            else:
                self.grants[key] = data["permission"]
            return httpx.Response(200, json={"success": True})
        expression = parse_qs(request.content.decode()).get("expression", [""])[0]
        if expression == "GetUserInfo();":
            return _pixel({"NATIVE": {"id": user}} if user else {})
        if expression.startswith("AdminGetEnterpriseUsageFilterOptions"):
            names = (
                APPLICATIONS
                if 'dimension=["app"]' in expression
                else {engine: name for engine, (name, _) in ENGINES.items()}
            )
            return _pixel(
                {
                    "rows": [
                        {"ENTITY_ID": key, "ENTITY_NAME": value} for key, value in names.items()
                    ],
                    "hasMore": False,
                    "limit": 100,
                    "offset": 0,
                }
            )
        if expression.startswith("AdminGetEnterpriseUsage"):
            start, finish = _between(expression)
            limit, offset = _number(expression, "limit"), _number(expression, "offset")
            rows = model_rows(start, finish)[offset : offset + limit]
            return _pixel({"source": "model", "limit": limit, "rows": rows})
        if expression.startswith("AdminSqlQuery"):
            return self.queries(expression)
        return httpx.Response(400, json={"error": "The demo does not answer this call."})

    def projects(self, request: httpx.Request, user: str, admin: bool) -> httpx.Response:
        listed = [
            {
                "project_id": key,
                "project_name": name,
                "project_global": False,
                # a non-administrator's list says what that person's own role is
                **({} if admin else {"permission": LEVELS[self.grants[(key, user)]]}),
            }
            for key, name in APPLICATIONS.items()
            if admin or (key, user) in self.grants
        ]
        ids = request.url.params.get_list("projectId")
        if ids:
            listed = [item for item in listed if item["project_id"] in ids]
        start = int(request.url.params.get("offset", "0"))
        limit = int(request.url.params.get("limit", "25"))
        return httpx.Response(200, json=listed[start : start + limit])

    def queries(self, expression: str) -> httpx.Response:
        sql = json.loads(expression.split("query=[", 1)[1].rsplit("],limit", 1)[0])
        begin, finish = re.findall(r"TIMESTAMP '([^']+)'", sql)
        size = int(re.search(r"LIMIT (\d+)", sql)[1])  # type: ignore[index]
        offset = int(re.search(r"OFFSET (\d+)", sql)[1])  # type: ignore[index]
        headers = [
            "ID",
            "USERID",
            "USERTYPE",
            "DATABASEID",
            "START_TIME",
            "END_TIME",
            "TOTAL_EXECUTION_TIME",
            "FAILED_EXECUTION",
        ]
        first = date.fromisoformat(begin[:10])
        last = date.fromisoformat(finish[:10]) + timedelta(days=1)
        rows = [row for row in query_rows(first, last) if begin <= str(row[4]) < finish]
        return httpx.Response(
            200,
            json={
                "pixelReturn": [
                    {
                        "operationType": ["TASK_DATA"],
                        "output": {
                            "data": {"headers": headers, "values": rows[offset : offset + size]}
                        },
                    }
                ]
            },
        )


# --- a synthetic cloud ---------------------------------------------------------------------

Shape = Literal["flat", "weekday", "growth", "spiky"]


@dataclass(frozen=True)
class DemoResource:
    service: str
    component: str
    resource_id: str
    name: str
    region: str
    unit: str
    quantity: Decimal
    unit_usd: Decimal | None
    shape: Shape = "flat"


def factor(shape: Shape, day: date, key: str) -> Decimal:
    """How much of its usual quantity a resource uses on this day."""
    wobble = Decimal("0.97") + unit_noise(key, day) * Decimal("0.06")
    if shape == "weekday":
        return (Decimal(1) if day.weekday() < 5 else Decimal("0.25")) * wobble
    if shape == "growth":
        return (Decimal(1) + Decimal((day - date(2026, 1, 1)).days) / Decimal(400)) * wobble
    if shape == "spiky":
        return (Decimal("2.5") if unit_noise("spike", key, day) < 0.1 else Decimal(1)) * wobble
    return wobble


@dataclass(frozen=True)
class DemoProfile:
    id: CloudId
    basis: SeriesBasis
    price_basis: str
    exclusions: str
    region_text: str
    resources: tuple[DemoResource, ...]
    notes: dict[str, str]
    pool_excluded: frozenset[str] = frozenset()


def r(
    service: str,
    component: str,
    resource_id: str,
    name: str,
    region: str,
    unit: str,
    quantity: str,
    unit_usd: str | None,
    shape: Shape = "flat",
) -> DemoResource:
    return DemoResource(
        service,
        component,
        resource_id,
        name,
        region,
        unit,
        Decimal(quantity),
        None if unit_usd is None else Decimal(unit_usd),
        shape,
    )


PROFILES: dict[CloudId, DemoProfile] = {
    "aws": DemoProfile(
        id="aws",
        basis="aws_usage_estimate",
        price_basis="on-demand list price",
        exclusions="Savings plans, reservations, credits, taxes, support and data transfer "
        "are excluded.",
        region_text="Synthetic account, us-east-1.",
        pool_excluded=frozenset({"bedrock"}),
        notes={
            "ec2": "EC2 is priced at on-demand hours.",
            "bedrock": "Bedrock is an account-level cross-check and is not allocated.",
        },
        resources=(
            r(
                "ec2",
                "instance-hours",
                "i-web-fleet",
                "web-fleet (3 x m6i.xlarge)",
                "us-east-1",
                "hour",
                "72",
                "0.192",
                "weekday",
            ),
            r(
                "ec2",
                "instance-hours",
                "i-batch",
                "batch-workers (m6i.2xlarge)",
                "us-east-1",
                "hour",
                "48",
                "0.384",
                "spiky",
            ),
            r(
                "ebs",
                "gp3-storage",
                "vol-data",
                "data volumes (gp3)",
                "us-east-1",
                "GB-day",
                "4200",
                "0.002667",
                "growth",
            ),
            r(
                "rds",
                "instance-hours",
                "db-orders",
                "orders-db (db.r6g.large)",
                "us-east-1",
                "hour",
                "24",
                "0.26",
            ),
            r(
                "s3",
                "standard-storage",
                "bucket-docs",
                "documents bucket",
                "us-east-1",
                "GB-day",
                "18000",
                "0.000767",
                "growth",
            ),
            r(
                "nat",
                "gateway-hours",
                "nat-main",
                "main NAT gateway",
                "us-east-1",
                "hour",
                "24",
                "0.045",
            ),
            r(
                "elb",
                "load-balancer-hours",
                "alb-public",
                "public ALB",
                "us-east-1",
                "hour",
                "24",
                "0.0225",
            ),
            r(
                "logs",
                "ingestion",
                "lg-app",
                "application logs",
                "us-east-1",
                "GB",
                "55",
                "0.5",
                "weekday",
            ),
            r(
                "bedrock",
                "tokens",
                "bedrock-priced",
                "priced foundation model",
                "us-east-1",
                "1K tokens",
                "9000",
                "0.003",
                "weekday",
            ),
            r(
                "bedrock",
                "tokens",
                "bedrock-unpriced",
                "a model with no list price here",
                "us-east-1",
                "1K tokens",
                "1500",
                None,
                "weekday",
            ),
        ),
    ),
    "azure": DemoProfile(
        id="azure",
        basis="azure_usage_estimate",
        price_basis="pay-as-you-go list price",
        exclusions="Reservations, savings plans, credits, taxes, support and software licences "
        "are excluded.",
        region_text="Synthetic subscription, East US.",
        notes={"vm": "Virtual machines are priced as pay-as-you-go hours."},
        resources=(
            r(
                "vm",
                "instance-hours",
                "vm-app",
                "app tier (4 x D4s v5)",
                "eastus",
                "hour",
                "96",
                "0.192",
                "weekday",
            ),
            r(
                "vm",
                "instance-hours",
                "vm-aks",
                "AKS node pool (6 x D8s v5)",
                "eastus",
                "hour",
                "144",
                "0.384",
            ),
            r(
                "disk",
                "premium-ssd",
                "disk-data",
                "data disks (P30)",
                "eastus",
                "disk-day",
                "10",
                "4.93",
            ),
            r(
                "storage",
                "blob-hot",
                "blob-lake",
                "data lake (hot tier)",
                "eastus",
                "GB-day",
                "26000",
                "0.000600",
                "growth",
            ),
            r(
                "postgres",
                "vcore-hours",
                "pg-core",
                "reporting server (8 vCore)",
                "eastus",
                "vCore-hour",
                "192",
                "0.1",
                "weekday",
            ),
        ),
    ),
    "gcp": DemoProfile(
        id="gcp",
        basis="gcp_usage_estimate",
        price_basis="public list price",
        exclusions="Sustained-use and committed-use discounts, credits, taxes, support and "
        "operating-system licences are excluded.",
        region_text="Synthetic project, us-central1.",
        notes={"compute": "Compute Engine instances include GKE nodes."},
        resources=(
            r(
                "compute",
                "vcpu-hours",
                "gce-analytics",
                "analytics nodes (vCPU)",
                "us-central1",
                "vCPU-hour",
                "384",
                "0.0316",
                "weekday",
            ),
            r(
                "compute",
                "memory-hours",
                "gce-analytics",
                "analytics nodes (memory)",
                "us-central1",
                "GiB-hour",
                "1536",
                "0.0042",
                "weekday",
            ),
            r(
                "disk",
                "pd-ssd",
                "pd-analytics",
                "analytics disks (pd-ssd)",
                "us-central1",
                "GiB-day",
                "6000",
                "0.005667",
            ),
            r(
                "storage",
                "standard-storage",
                "bkt-exports",
                "exports bucket",
                "us-central1",
                "GiB-day",
                "30000",
                "0.000667",
                "growth",
            ),
        ),
    ),
}


class DemoCloud:
    """One synthetic cloud. ``cloud`` picks AWS, Azure or GCP; the code is the same for all."""

    line_type = CloudDayLine
    enabled = True

    def __init__(self, cloud: CloudId, now: Callable[[], datetime] | None = None) -> None:
        self.profile = PROFILES[cloud]
        self.id: CloudId = cloud
        self.label = CLOUD_LABELS[cloud]
        self.basis: SeriesBasis = self.profile.basis
        self.basis_text = BASIS_TEXT[self.profile.basis]
        self.price_basis = self.profile.price_basis
        self.exclusions = self.profile.exclusions
        self.pool_excluded = self.profile.pool_excluded
        self.clock = now or (lambda: datetime.now(UTC))

    def load_prices(self) -> None:
        return None

    def status(self) -> dict[str, object]:
        return {
            "summary": self.profile.region_text,
            "details": [SYNTHETIC],
            "prices": {
                "entries": len(self.profile.resources),
                "retrieved_at": self.clock().isoformat(),
            },
        }

    def sync(self, window: SyncWindow, now: Callable[[], datetime]) -> CloudCollection:
        lines: list[CloudDayLine] = []
        unpriced = 0
        for day in days_in(window):
            for item in self.profile.resources:
                quantity = (
                    item.quantity * factor(item.shape, day, f"{self.id}|{item.resource_id}")
                ).quantize(Decimal("0.01"))
                price = item.unit_usd
                if price is None:
                    unpriced += 1
                lines.append(
                    CloudDayLine(
                        cloud=self.id,
                        day=day,
                        service=item.service,
                        component=item.component,
                        resource_id=item.resource_id,
                        resource_name=item.name,
                        region=item.region,
                        quantity=quantity,
                        unit=item.unit,
                        unit_usd=price,
                        amount_usd=None if price is None else money(quantity * price),
                        formula=(
                            f"{quantity} {item.unit} (generated)"
                            if price is None
                            else f"{quantity} {item.unit} at ${price} per {item.unit} (generated)"
                        ),
                        note=None if price is not None else "No price in the synthetic catalog.",
                    )
                )
        notes = [SYNTHETIC]
        if unpriced:
            notes.append(
                f"{unpriced} synthetic lines have no price, to show that a missing price is "
                "unavailable, not zero."
            )
        steps = [StepOutcome(step=name, scope="synthetic", state="read") for name in NEEDS[self.id]]
        return CloudCollection(lines=lines, notes=notes, steps=steps)

    def service_notes(self, services: Iterable[str]) -> list[str]:
        return [text for service, text in self.profile.notes.items() if service in set(services)]


# --- the app and its launcher --------------------------------------------------------------


def create_demo_platform_app(
    database_path: Path,
    *,
    now: Callable[[], datetime] | None = None,
    port: int = PORT,
) -> FastAPI:
    clock = now or (lambda: datetime.now(UTC))
    prefix = base_path()  # where a reverse proxy serves the demo, if it does
    app = create_platform_app(
        enabled=True,
        database_path=database_path,
        settings=PlatformSettings(
            base_url="https://semoss.example/Monolith",
            public_url=f"http://127.0.0.1:{port}",
            login_url=f"http://127.0.0.1:{port}{prefix}/demo/signin",
        ),
        transport=httpx.MockTransport(DemoSemoss()),
        now=clock,
        aws=AwsSettings(),
        cloud_providers=[
            DemoCloud("aws", clock),
            DemoCloud("azure", clock),
            DemoCloud("gcp", clock),
        ],
        # the demo's own settings, so a real deployment's environment cannot leak into it
        autosync_days=0,
    )

    # Stand-in for SEMOSS's own sign-in page. The add-on has no sign-in, so the demo needs
    # something that plays SEMOSS: it sets the session cookie the fake SEMOSS above accepts.
    @app.get("/demo/signin", response_model=None)
    def demo_signin(user: Annotated[str | None, Query(max_length=32)] = None) -> Response:
        if user is None:
            links = "".join(
                f'<li><a href="{prefix}/demo/signin?user={name}">{name}</a></li>' for name in USERS
            )
            return HTMLResponse(
                "<!doctype html><title>Stand-in SEMOSS sign-in</title>"
                "<h1>Stand-in for the SEMOSS sign-in page</h1>"
                "<p>Synthetic demo. Pick a persona; alice is the administrator.</p>"
                f"<ul>{links}</ul>"
            )
        if user not in USERS:
            return HTMLResponse("Unknown demo user", status_code=404)
        reply = RedirectResponse(f"{prefix}/", status_code=303)
        reply.set_cookie("monolith", user, httponly=True, samesite="lax", path="/")
        return reply

    return app


# The one rate the demo saves: the generated database queries record no cost, so without a rate
# every one of them would show as unpriced. Per second of query time, an assumption like any rate.
DEMO_RATES = ControlSettings(
    change_note="Demo rate for the synthetic warehouse; not a real price.",
    rates=[
        ResourceRate(
            resource_id="demo-warehouse",
            kind="database",
            unit="query_second",
            price=Decimal("0.0125"),
            note="Synthetic demo assumption, not a provider invoice",
        )
    ],
)


def prime(app: FastAPI, port: int, days: int) -> dict[str, int]:
    """Sign in as the administrator in-process and load the last ``days`` closed days."""
    today = datetime.now(UTC).date()
    window = {"start": (today - timedelta(days=days)).isoformat(), "end": today.isoformat()}
    origin = f"http://127.0.0.1:{port}"
    counts: dict[str, int] = {}
    with TestClient(app, base_url=origin) as client:
        # the add-on has no sign-in: act as the SEMOSS session of the administrator persona
        client.cookies.set("monolith", ADMIN, domain="127.0.0.1", path="/")
        signed = client.get("/platform/session")
        signed.raise_for_status()
        headers = {"X-Cost-CSRF": signed.json()["csrf"], "Origin": origin}
        # rates apply when usage is imported, so save them before the first sync, and only on a
        # database that has none (a reused database keeps whatever its owner saved)
        if client.get("/platform/controls").json()["version"] == 0:
            saved = client.put(
                "/platform/controls?expected_version=0",
                json=DEMO_RATES.model_dump(mode="json"),
                headers=headers,
            )
            saved.raise_for_status()
        for kind in ("model", "database"):
            reply = client.post(f"/platform/sync/{kind}", json={"window": window}, headers=headers)
            reply.raise_for_status()
            counts[kind] = int(reply.json().get("log_rows", reply.json().get("inserted", 0)))
        reply = client.post("/platform/cloud/sync", json={"window": window}, headers=headers)
        reply.raise_for_status()
        counts["cloud lines"] = sum(
            int(result["lines"]) for result in reply.json()["results"].values()
        )
    return counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0] if __doc__ else None)
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--days", type=int, default=28, help="closed days to load first (1-31)")
    parser.add_argument("--no-prime", action="store_true", help="start empty; sync from the page")
    parser.add_argument("--database", type=Path, help="default: a new temporary file")
    args = parser.parse_args(argv)
    if not 1 <= args.days <= 31:
        parser.error("--days must be 1-31")
    database = args.database or Path(tempfile.mkdtemp(prefix="semoss-cost-demo-")) / "demo.db"
    app = create_demo_platform_app(database, port=args.port)
    if not args.no_prime:
        counts = prime(app, args.port, args.days)
        print("Loaded synthetic data:", ", ".join(f"{k} {v}" for k, v in counts.items()))
    print(f"Synthetic demo (no real SEMOSS or cloud): http://127.0.0.1:{args.port}/")
    print(f"Pick alice (administrator), bob or carol at http://127.0.0.1:{args.port}/demo/signin")
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
