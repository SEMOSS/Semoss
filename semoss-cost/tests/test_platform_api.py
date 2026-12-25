import threading
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import parse_qs

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from test_cost_controls import USER, WINDOW, controls, rate
from test_query_usage import page

from semoss_cost import platform as platform_module
from semoss_cost.costing import Budget, CostPool
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.platform import create_platform_app, heavy_reads_from_env
from semoss_cost.platform_client import PlatformSettings

NOW = datetime(2026, 12, 3, tzinfo=UTC)
ORIGIN = "http://127.0.0.1:8767"


class FakeSemoss:
    # a second administrator lets a test hold two different SEMOSS logins at once
    admins = ("alice", "alice-two")
    admin = True
    unavailable = False
    logout_fails = False

    def __init__(self) -> None:
        self.projects = [
            {"project_id": "app-one", "project_name": "First app", "project_global": False},
            {"project_id": "app-two", "project_name": "Second app", "project_global": False},
        ]
        self.grants = {
            ("app-one", "bob", "NATIVE"): "READ_ONLY",
            ("app-one", "bob", "MICROSOFT"): "EDIT",
        }
        self.model_rows: list[dict[str, object]] = []
        self.mutations: list[dict[str, str]] = []
        self.reject_permissions = False
        self.catalog: dict[str, list[dict[str, str]]] = {"app": [], "engine": []}
        self.catalog_unavailable = False
        self.profile_provider = "NATIVE"
        self.paths: list[str] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.paths.append(request.url.path)
        cookie = request.headers.get("cookie", "")
        user = cookie.split("monolith=")[-1].split(";")[0] if "monolith=" in cookie else ""
        if request.url.path.endswith("/fetchCsrf"):
            return httpx.Response(
                200,
                json={},
                headers={
                    "X-CSRF-Token": "upstream-csrf",
                    "Set-Cookie": f"monolith={user or 'prelogin'}; Path=/Monolith; Secure",
                },
            )
        if request.url.path.endswith("/login"):
            user = parse_qs(request.content.decode())["username"][0]
            return httpx.Response(
                200,
                json={"success": True},
                headers={
                    "Set-Cookie": f"monolith={user}; Path=/Monolith; Secure",
                },
            )
        if request.url.path.endswith("/logout/ALL"):
            if self.logout_fails:
                return httpx.Response(500)
            return httpx.Response(200, json={"success": True})
        if request.url.path.endswith("/isAdminUser"):
            return httpx.Response(200, json=self.admin and user in self.admins)
        if "/auth/admin/" in request.url.path and not (self.admin and user in self.admins):
            return httpx.Response(403)
        if request.url.path.endswith("/getProjects"):
            if self.reject_permissions:
                return httpx.Response(503)
            projects = [
                project
                for project in self.projects
                if "/auth/admin/" in request.url.path
                or project["project_global"]
                or (str(project["project_id"]), user, "NATIVE") in self.grants
            ]
            ids = request.url.params.get_list("projectId")
            if ids:
                projects = [project for project in projects if project["project_id"] in ids]
            if "/auth/admin/" not in request.url.path:
                # a non-administrator's list says what the caller's own role is (1 owner,
                # 2 edit, 3 read only); a global project with no grant carries none
                levels = {"OWNER": 1, "EDIT": 2, "READ_ONLY": 3}
                projects = [
                    {
                        **project,
                        "permission": levels.get(
                            self.grants.get((str(project["project_id"]), user, "NATIVE"), "")
                        ),
                    }
                    for project in projects
                ]
            start = int(request.url.params.get("offset", "0"))
            limit = int(request.url.params.get("limit", "25"))
            return httpx.Response(200, json=projects[start : start + limit])
        if request.url.path.endswith("/getAllUsers"):
            return httpx.Response(
                200,
                json=[
                    {"id": "bob", "type": "NATIVE", "name": "Bob", "email": "omit@example.invalid"},
                    {"id": "bob", "type": "MICROSOFT", "name": "Other login"},
                ],
            )
        if request.url.path.endswith("/getProjectUsers"):
            members = [
                {"id": identity, "type": login_type, "permission": permission}
                for (project, identity, login_type), permission in self.grants.items()
                if project == request.url.params["projectId"]
            ]
            return httpx.Response(200, json={"members": members, "totalMembers": len(members)})
        if request.url.path.endswith(
            ("addProjectUserPermission", "editProjectUserPermission", "removeProjectUserPermission")
        ):
            data = {key: values[0] for key, values in parse_qs(request.content.decode()).items()}
            assert request.headers["x-csrf-token"] == "upstream-csrf"
            self.mutations.append(data)
            key = (data["projectId"], data["id"], data["type"])
            if request.url.path.endswith("removeProjectUserPermission"):
                del self.grants[key]
            else:
                self.grants[key] = data["permission"]
            return httpx.Response(200, json={"success": True})
        expression = parse_qs(request.content.decode())["expression"][0]
        if expression == "GetUserInfo();":
            if self.unavailable:
                return httpx.Response(401)
            output: dict[str, object] = {self.profile_provider: {"id": user}} if user else {}
        elif expression.startswith("AdminGetEnterpriseUsageFilterOptions"):
            if self.catalog_unavailable:
                return httpx.Response(500)
            dimension = "app" if 'dimension=["app"]' in expression else "engine"
            output = {
                "rows": self.catalog[dimension],
                "hasMore": False,
                "limit": 100,
                "offset": 0,
            }
        elif expression.startswith("AdminGetEnterpriseUsage"):
            output = {"source": "model", "limit": 250, "rows": self.model_rows}
        elif expression.startswith("AdminSqlQuery"):
            return httpx.Response(
                200,
                json=page(
                    [
                        [
                            "alice-query",
                            "alice",
                            "NATIVE",
                            "db-1",
                            "2026-12-01 00:00:00",
                            None,
                            100,
                            False,
                        ],
                        [
                            "bob-query",
                            "bob",
                            "NATIVE",
                            "db-1",
                            "2026-12-01 00:00:00",
                            None,
                            200,
                            True,
                        ],
                    ]
                ),
            )
        else:
            pytest.fail("Unexpected upstream expression")
        return httpx.Response(
            200,
            json={
                "pixelReturn": [
                    {"operationType": ["MAP"], "output": output},
                ]
            },
        )


def login(client: TestClient, name: str) -> dict[str, str]:
    """Be signed in to SEMOSS as ``name`` (the add-on has no sign-in of its own) and read the
    token a page sends with a change."""
    client.cookies.set("monolith", name, domain="127.0.0.1", path="/")
    response = client.get("/platform/session")
    assert response.status_code == 200
    assert "upstream-csrf" not in response.text and "monolith" not in response.text
    assert "set-cookie" not in response.headers
    return {"X-Cost-CSRF": response.json()["csrf"], "Origin": ORIGIN}


def sign_out_of_semoss(client: TestClient) -> None:
    client.cookies.delete("monolith", domain="127.0.0.1", path="/")


def app_at(path: Path, upstream: FakeSemoss) -> FastAPI:
    return create_platform_app(
        enabled=True,
        database_path=path,
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(upstream),
        now=lambda: NOW,
    )


def test_real_authority_scopes_controls_trace_and_revocation(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    app = app_at(tmp_path / "ledger.db", upstream)
    with TestClient(app, base_url=ORIGIN) as alice, TestClient(app, base_url=ORIGIN) as bob:
        assert alice.get("/platform/session").status_code == 401
        assert alice.get("/").status_code == 200
        auth = login(alice, "alice")
        definition = controls(rates=[rate()]).definition.model_dump(mode="json")
        assert alice.put("/platform/controls", json=definition).status_code == 403
        assert (
            alice.put(
                "/platform/controls",
                json=definition,
                headers={**auth, "Origin": "https://wrong.example"},
            ).status_code
            == 403
        )
        response = alice.put("/platform/controls?expected_version=0", json=definition, headers=auth)
        assert response.status_code == 200, response.text
        window = {"start": "2026-12-01", "end": "2026-12-02"}
        for kind in ("model", "database"):
            response = alice.post(f"/platform/sync/{kind}", json={"window": window}, headers=auth)
            assert response.status_code == 200, response.text
            # Events are counted per model call; the model sync also says how many log rows
            # (one input row and one response row per call) it read.
            assert ("log_rows" in response.json()) == (kind == "model")
            if kind == "model":
                assert response.json()["log_rows"] >= response.json()["inserted"]
        report = alice.post("/platform/usage?scope=shared", json={"window": window}, headers=auth)
        assert report.status_code == 200, report.text
        assert report.json()["totals"]["events"] == 2
        assert report.json()["totals"]["estimated_usd"] == "0.020000"
        for issue, expected in (("failed", 1), ("unassigned_application", 2), ("unpriced", 0)):
            filtered = alice.post(
                "/platform/usage?scope=shared",
                json={"window": window, "issue": issue},
                headers=auth,
            )
            assert filtered.status_code == 200, filtered.text
            assert filtered.json()["totals"]["events"] == expected, issue
        comparison = alice.post(
            "/platform/model-comparison?scope=shared", json={"window": window}, headers=auth
        )
        assert comparison.status_code == 200, comparison.text
        assert comparison.json()["models"] == []
        assert "not ranked" in " ".join(comparison.json()["notes"])
        invalid = alice.post(
            "/platform/usage?scope=shared",
            json={"window": window, "issue": "anything"},
            headers=auth,
        )
        assert invalid.status_code == 422
        # The overview must keep showing gaps even when Explorer is narrowed to one issue.
        overview = alice.post(
            "/platform/workspace?scope=shared",
            json={"window": window, "issue": "failed"},
            headers=auth,
        )
        assert overview.json()["usage"]["totals"]["events"] == 2
        mine = alice.post("/platform/usage", json={"window": window}, headers=auth)
        assert mine.json()["totals"]["events"] == 1
        reader = login(bob, "bob")
        assert bob.get("/platform/controls").status_code == 403
        assert (
            bob.post("/platform/sync/model", json={"window": window}, headers=reader).status_code
            == 403
        )
        assert (
            bob.post(
                "/platform/usage?scope=shared", json={"window": window}, headers=reader
            ).status_code
            == 403
        )
        assert bob.get("/platform/trace/database/alice-query").status_code == 404
        trace = bob.get("/platform/trace/database/bob-query")
        assert trace.status_code == 200 and trace.json()["valuation"]["controls_version"] == 1
        personal = bob.post("/platform/usage", json={"window": window}, headers=reader).json()
        assert personal["totals"]["events"] == 1 and personal["totals"]["failures"] == 1
        assert "alice" not in str(personal)
        upstream.admin = False
        assert alice.get("/platform/controls").status_code == 403
        sign_out_of_semoss(alice)
        assert alice.get("/platform/session").status_code == 401


def test_budgets_saved_views_and_forecasts_keep_native_scope(tmp_path: Path) -> None:
    app = app_at(tmp_path / "ledger.db", FakeSemoss())
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        budget = Budget(
            id="mine",
            name="Personal",
            scope=USER,
            window=WINDOW,
            amount_usd="0.001",
            basis="usage_estimate",
        )
        settings = controls(rates=[rate()], budgets=[budget])
        assert (
            client.put(
                "/platform/controls", json=settings.definition.model_dump(mode="json"), headers=auth
            ).status_code
            == 200
        )
        assert (
            client.put(
                "/platform/controls", json=settings.definition.model_dump(mode="json"), headers=auth
            ).status_code
            == 409
        )
        for kind in ("model", "database"):
            assert (
                client.post(
                    f"/platform/sync/{kind}",
                    json={
                        "window": {"start": "2026-12-01", "end": "2026-12-02"},
                    },
                    headers=auth,
                ).status_code
                == 200
            )
        evaluated = client.post("/platform/budgets/evaluate", headers=auth)
        assert evaluated.status_code == 200 and evaluated.json()
        alerts = client.get("/platform/alerts").json()
        assert all(row["scope"]["id"] == "alice" for row in alerts)
        assert (
            client.post(f"/platform/alerts/{alerts[0]['id']}/acknowledge", headers=auth).status_code
            == 200
        )
        assert client.get("/platform/alerts").json()[0]["acknowledged"]
        options = client.get("/platform/report-options").json()
        report = options["default"]
        saved = client.put(
            "/platform/report-views/shared/myview?expected_version=0", json=report, headers=auth
        )
        assert saved.status_code == 200
        assert client.get("/platform/report-views").json()[0]["id"] == "myview"
        assert client.post("/platform/reports/run", json=report, headers=auth).status_code == 200
        assert (
            client.delete(
                "/platform/report-views/shared/myview?expected_version=1", headers=auth
            ).status_code
            == 200
        )
        forecast = client.post(
            "/platform/forecast",
            headers=auth,
            json={
                "start": "2026-12-03",
                "days": 10,
                "users": 1,
                "future_users": 2,
                "lines": [
                    {"resource_id": "db-1", "kind": "database", "requests_per_user_day": "2"}
                ],
            },
        )
        assert forecast.status_code == 200, forecast.text
        assert forecast.json()["projection"]["scenario_variable_usd"] == "0.400000"
        assert forecast.json()["backtest"]["status"] == "insufficient_history"


def test_there_is_no_add_on_sign_in_and_the_semoss_cookie_is_never_reflected(
    tmp_path: Path,
) -> None:
    upstream = FakeSemoss()
    app = app_at(tmp_path / "ledger.db", upstream)
    with TestClient(app, base_url=ORIGIN) as client:
        # No route takes a password, so one can never be posted here, let alone stored.
        for path in ("/platform/login", "/platform/logout"):
            response = client.post(path, json={"username": "alice", "password": "private-password"})
            assert response.status_code == 404 and "private-password" not in response.text
        assert client.delete("/platform/session").status_code in (404, 405)
        assert client.get("/data/instance/admin.json").status_code == 404
        # A write from another site is refused before anything else happens.
        client.cookies.set("monolith", "alice", domain="127.0.0.1", path="/")
        assert (
            client.put(
                "/platform/controls",
                headers={"Origin": "http://attacker.example"},
                json={},
            ).status_code
            == 403
        )
        # A cookie SEMOSS does not accept gives a plain 401 that does not echo the cookie.
        upstream.unavailable = True
        client.cookies.set("monolith", "stolen-session-value", domain="127.0.0.1", path="/")
        refused = client.get("/platform/session")
        assert refused.status_code == 401 and "stolen-session-value" not in refused.text
        assert "set-cookie" not in refused.headers


def test_allocations_hide_other_users_and_keep_an_auditable_snapshot(tmp_path: Path) -> None:
    path = tmp_path / "ledger.db"
    app = app_at(path, FakeSemoss())
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        settings = controls(pools=[CostPool(id="pool", name="Local compute", monthly_usd="31")])
        assert (
            client.put(
                "/platform/controls", json=settings.definition.model_dump(mode="json"), headers=auth
            ).status_code
            == 200
        )
        assert (
            client.post(
                "/platform/sync/database",
                headers=auth,
                json={
                    "window": {"start": "2026-12-01", "end": "2026-12-02"},
                },
            ).status_code
            == 200
        )
        result = client.post(
            "/platform/allocations?scope=shared", headers=auth, json=WINDOW.model_dump(mode="json")
        ).json()
        assert result["pool_total_usd"] == "31.000000"
        assert len(result["shares"]) == 2
        saved = client.get(f"/platform/allocation-runs/{result['run_id']}")
        assert saved.status_code == 200
        assert saved.json()["result"]["shares"] == result["shares"]
        reader = login(client, "bob")
        personal = client.post(
            "/platform/allocations", headers=reader, json=WINDOW.model_dump(mode="json")
        ).json()
        assert len(personal["shares"]) == 1
        assert personal["shares"][0]["scope"]["id"] == "bob"
        assert "pool_total_usd" not in personal and "alice" not in str(personal)
        assert client.get(f"/platform/allocation-runs/{result['run_id']}").status_code == 403


def test_an_unavailable_semoss_is_refused_and_signing_out_of_semoss_ends_access(
    tmp_path: Path,
) -> None:
    upstream = FakeSemoss()
    with TestClient(app_at(tmp_path / "ledger.db", upstream), base_url=ORIGIN) as client:
        login(client, "alice")
        # SEMOSS stops accepting the cookie: one plain answer, 401, the first time and after
        upstream.unavailable = True
        first = client.get("/platform/session")
        assert (first.status_code, first.json()["detail"]) == (401, "Sign in with SEMOSS")
        assert client.get("/platform/session").status_code == 401
        upstream.unavailable = False
        # a refused cookie is remembered for a short while; a fresh SEMOSS login is not
        browser_login(client, "alice-two")
        assert client.get("/platform/session").status_code == 200
        sign_out_of_semoss(client)
        assert client.get("/platform/session").status_code == 401


def test_default_off_registers_no_plugin_routes_or_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SEMOSS_COST_ENABLED", raising=False)
    monkeypatch.delenv("SEMOSS_COST_PLATFORM_URL", raising=False)
    database = tmp_path / "not-created" / "cost.db"
    with TestClient(create_platform_app(database_path=database)) as client:
        assert client.get("/health").json()["cost_enabled"] is False
        for path in (
            "/",
            "/admin",
            "/my-costs",
            "/platform.js",
            "/platform-workspace.js",
            "/platform/session",
            "/docs",
        ):
            assert client.get(path).status_code == 404
        assert client.post("/platform/workspace", json={}).status_code == 404
        assert client.get("/platform/signin").status_code == 404
    assert not database.parent.exists()
    monkeypatch.setenv("SEMOSS_COST_ENABLED", "maybe")
    with pytest.raises(ValueError, match="SEMOSS_COST_ENABLED"):
        create_platform_app(database_path=database)


def test_admin_and_personal_pages_and_native_grants(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    with TestClient(app_at(tmp_path / "cost.db", upstream), base_url=ORIGIN) as client:
        for page_path in ("/admin", "/my-costs", "/native-reports"):
            unauthenticated = client.get(page_path, follow_redirects=False)
            assert unauthenticated.status_code == 303
            assert unauthenticated.headers["location"] == "/"
        auth = login(client, "alice")
        assert "Application access" in client.get("/admin").text
        personal_page = client.get("/my-costs")
        assert personal_page.status_code == 200 and "My itemized costs" in personal_page.text
        assert "Save resource rate" not in personal_page.text
        applications = client.get("/platform/applications?scope=shared").json()
        assert len(applications["applications"]) == 2
        users = client.get("/platform/users").json()
        assert users["users"][0]["identity"] == {"user_id": "bob", "login_type": "NATIVE"}
        assert "omit@" not in str(users)
        subject = {"user_id": "bob", "login_type": "NATIVE"}
        grant = {"identity": subject, "permission": "READ_ONLY"}
        path = "/platform/applications/app-two/members"
        assert client.post(path, json=grant).status_code == 403
        assert client.post(path, json=grant, headers=auth).status_code == 200
        assert upstream.mutations[-1] == {
            "id": "bob",
            "type": "NATIVE",
            "projectId": "app-two",
            "permission": "READ_ONLY",
        }
        assert (
            client.put(path, json={**grant, "permission": "EDIT"}, headers=auth).status_code == 200
        )
        members = client.get(path).json()
        assert members["members"][0]["permission"] == "EDIT"
        assert (
            client.post(path, json={**grant, "permission": "ADMIN"}, headers=auth).status_code
            == 422
        )
        assert client.request("DELETE", path, json=subject, headers=auth).status_code == 200
        assert ("app-two", "bob", "NATIVE") not in upstream.grants
        assert upstream.grants[("app-one", "bob", "MICROSOFT")] == "EDIT"
        reader = login(client, "bob")
        # the page sends a person who is not an administrator to their own view; the API says 403
        moved = client.get("/admin", follow_redirects=False)
        assert (moved.status_code, moved.headers["location"]) == (303, "/my-costs")
        assert client.get("/platform/controls").status_code == 403
        assert client.get("/my-costs").status_code == 200
        assert client.get("/platform/users").status_code == 403
        assert client.get(path).status_code == 403
        assert client.post(path, json=grant, headers=reader).status_code == 403
        assert client.get("/platform/applications?scope=shared").status_code == 403
        assert len(client.get("/platform/applications").json()["applications"]) == 1


def test_itemized_reports_apply_current_app_access_before_pagination(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    upstream.model_rows = [
        {
            "MESSAGE_ID": message_id,
            "MESSAGE_TYPE": "RESPONSE",
            "MODEL_ID": "model",
            "TIME": "2026-12-01 01:00:00",
            "USER_ID": user,
            "USER_TYPE": login_type,
            "APP_ID": application,
            "TOKENS": 10,
            "COST_MICROS": 1000,
        }
        for message_id, user, login_type, application in [
            ("visible-one", "bob", "NATIVE", "app-one"),
            ("visible-two", "bob", "NATIVE", "app-one"),
            ("not-granted", "bob", "NATIVE", "app-two"),
            ("other-user", "alice", "NATIVE", "app-one"),
            ("other-login", "bob", "MICROSOFT", "app-one"),
        ]
    ]
    upstream.model_rows.append(
        {
            "MESSAGE_ID": "pending",
            "TRANSACTION_ID": "t-pending",
            "MESSAGE_TYPE": "INPUT",
            "MODEL_ID": "model",
            "TIME": "2026-12-01 01:00:00",
            "USER_ID": "bob",
            "USER_TYPE": "NATIVE",
            "APP_ID": "app-one",
            "TOKENS": 10,
        }
    )
    with TestClient(app_at(tmp_path / "cost.db", upstream), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        window = {"start": "2026-12-01", "end": "2026-12-02"}
        for kind in ("model", "database"):
            assert (
                client.post(
                    f"/platform/sync/{kind}", json={"window": window}, headers=admin
                ).status_code
                == 200
            )
        reader = login(client, "bob")
        upstream.grants[("app-one", "bob", "NATIVE")] = "OWNER"
        request = {"window": window, "limit": 1}
        first = client.post("/platform/usage", json=request, headers=reader).json()
        overview = client.post("/platform/workspace", json=request, headers=reader)
        assert overview.status_code == 200
        assert overview.json()["usage"]["totals"] == first["totals"]
        assert first["totals"]["events"] == first["total_events"] == 3
        compared = client.post("/platform/model-comparison", json=request, headers=reader)
        assert compared.status_code == 200, compared.text
        [row] = compared.json()["models"]
        assert row["model_id"] == "model" and row["responses"] == 2
        assert row["unanswered_requests"] == 1
        assert row["latency"]["known_responses"] == 0 and row["latency"]["mean_ms"] is None
        assert (
            client.post(
                "/platform/model-comparison?scope=shared", json=request, headers=reader
            ).status_code
            == 403
        )
        mine = client.post(
            "/platform/model-comparison",
            json={**request, "filter": {"kind": "application", "id": "app-two"}},
            headers=reader,
        )
        assert mine.status_code == 404
        assert Decimal(first["totals"]["recorded_usd"]) == Decimal("0.002")
        assert first["next_offset"] == 1
        assert len(first["events"]) == 1
        second = client.post(
            "/platform/usage", json={**request, "offset": 1}, headers=reader
        ).json()
        assert second["events"][0]["event"]["event_id"] != first["events"][0]["event"]["event_id"]
        report = client.get("/platform/report-options").json()
        assert report["applications"] == ["app-one"]
        saved = report["default"]
        assert (
            client.post("/platform/reports/run", json=saved, headers=reader).json()["coverage"][
                "response_rows"
            ]
            == 2
        )
        rows = client.post("/platform/usage", json={"window": window}, headers=reader).json()[
            "events"
        ]
        model_id = next(row["event"]["event_id"] for row in rows if row["event"]["kind"] == "model")
        assert client.get(f"/platform/trace/model/{model_id}").status_code == 200
        del upstream.grants[("app-one", "bob", "NATIVE")]
        revoked = client.post("/platform/usage", json=request, headers=reader).json()
        overview = client.post("/platform/workspace", json=request, headers=reader).json()
        assert overview["usage"]["totals"] == revoked["totals"]
        assert revoked["total_events"] == 1  # Own query has no application attribution.
        assert revoked["totals"]["recorded_usd"] is None
        assert client.get(f"/platform/trace/model/{model_id}").status_code == 404
        assert client.get("/platform/report-options").json()["applications"] == []
        assert (
            client.post("/platform/reports/run", json=saved, headers=reader).json()["coverage"][
                "response_rows"
            ]
            == 0
        )
        denied = {**request, "filter": {"kind": "application", "id": "app-one"}}
        assert client.post("/platform/usage", json=denied, headers=reader).status_code == 404
        upstream.reject_permissions = True
        assert client.post("/platform/usage", json=request, headers=reader).status_code == 502
        assert client.post("/platform/workspace", json=request, headers=reader).status_code == 502


def test_workspace_is_explicit_when_empty_and_preserves_role_boundaries(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    with TestClient(app_at(tmp_path / "workspace.db", upstream), base_url=ORIGIN) as client:
        window = {"start": "2026-12-01", "end": "2026-12-02"}
        auth = login(client, "alice")
        request = {"window": window}
        assert client.post("/platform/workspace", json=request).status_code == 403
        empty = client.post("/platform/workspace?scope=shared", json=request, headers=auth)
        assert empty.status_code == 200
        assert empty.json()["usage"] is None
        assert empty.json()["source"]["state"] == "not_synced"
        assert empty.json()["source"]["billing"] == "not_implemented"
        definition = controls(
            rates=[rate()],
            commitments=[
                {
                    "id": "test-contract",
                    "name": "Private contract",
                    "provider": "local",
                    "start": "2026-12-01",
                    "end": "2027-01-01",
                    "monthly_usd": "31",
                    "note": "TEST ONLY",
                }
            ],
            budgets=[
                Budget(
                    id="admin-budget",
                    name="Admin only",
                    scope=USER,
                    window=WINDOW,
                    amount_usd="10",
                    basis="usage_estimate",
                ),
                Budget(
                    id="reader-budget",
                    name="Reader budget",
                    scope={"kind": "user", "id": "bob", "login_type": "NATIVE"},
                    window=WINDOW,
                    amount_usd="10",
                    basis="usage_estimate",
                ),
            ],
        ).definition.model_dump(mode="json")
        saved = client.put("/platform/controls", json=definition, headers=auth)
        assert saved.status_code == 200
        client.post("/platform/sync/database", json={"window": window}, headers=auth)
        admin = client.post("/platform/workspace?scope=shared", json=request, headers=auth).json()
        assert admin["usage"]["totals"]["events"] == 2
        assert Decimal(admin["commitments"][0]["period_usd"]) == Decimal("1")
        assert len(admin["budgets"]) == 2
        outside = client.post(
            "/platform/workspace?scope=shared",
            json={"window": {"start": "2026-12-02", "end": "2026-12-03"}},
            headers=auth,
        ).json()
        assert outside["usage"]["totals"]["events"] == 0
        assert [Decimal(budget["known_usd"]) for budget in outside["budgets"]] == [
            Decimal("0.01"),
            Decimal("0.01"),
        ]
        assert outside["budgets"] == admin["budgets"]
        review = {
            "id": admin["usage"]["insights"][0]["id"],
            "status": "planned",
            "note": "Check evidence",
        }
        definition["reviews"] = [review]
        version = saved.json()["version"]
        path = f"/platform/controls?expected_version={version}"
        assert client.put(path, json=definition, headers=auth).status_code == 200
        assert client.put(path, json=definition, headers=auth).status_code == 409
        reviewed = client.post(
            "/platform/workspace?scope=shared", json=request, headers=auth
        ).json()
        assert reviewed["usage"]["insights"][0]["review"] == {
            **review,
            "owner": None,
            "verification": None,
        }
        reader_auth = login(client, "bob")
        mine = client.post("/platform/workspace", json=request, headers=reader_auth).json()
        assert mine["usage"]["totals"]["events"] == 1
        assert mine["commitments"] == []
        assert all(item["review"] is None for item in mine["usage"]["insights"])
        assert [budget["id"] for budget in mine["budgets"]] == ["reader-budget"]
        assert "Private contract" not in str(mine) and "Admin only" not in str(mine)
        assert (
            client.post(
                "/platform/workspace?scope=shared", json=request, headers=reader_auth
            ).status_code
            == 403
        )
        assert (
            client.put("/platform/controls", json=definition, headers=reader_auth).status_code
            == 403
        )
    with TestClient(app_at(tmp_path / "workspace.db", upstream), base_url=ORIGIN) as restarted:
        auth = login(restarted, "alice")
        restored = restarted.post(
            "/platform/workspace?scope=shared", json=request, headers=auth
        ).json()
        assert restored["commitments"] == reviewed["commitments"]
        assert restored["usage"]["insights"][0]["review"] == {
            **review,
            "owner": None,
            "verification": None,
        }
        assert restarted.get("/platform-workspace.js").status_code == 200


def named_usage_upstream() -> FakeSemoss:
    upstream = FakeSemoss()
    upstream.catalog = {
        "app": [
            {"ENTITY_ID": "app-one", "ENTITY_NAME": "First app"},
            {"ENTITY_ID": "app-two", "ENTITY_NAME": "Second app"},
        ],
        "engine": [{"ENTITY_ID": "model", "ENTITY_NAME": "Demo model"}],
    }
    upstream.model_rows = [
        {
            "MESSAGE_ID": message_id,
            "MESSAGE_TYPE": "RESPONSE",
            "MODEL_ID": "model",
            "TIME": "2026-12-01 01:00:00",
            "USER_ID": "bob",
            "USER_TYPE": "NATIVE",
            "APP_ID": application,
            "TOKENS": 10,
            "COST_MICROS": 1000,
        }
        for message_id, application in [("granted", "app-one"), ("not-granted", "app-two")]
    ]
    return upstream


def test_names_replace_raw_ids_without_naming_apps_a_user_cannot_open(tmp_path: Path) -> None:
    upstream = named_usage_upstream()
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    with TestClient(app_at(tmp_path / "cost.db", upstream), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        synced = {
            kind: client.post(f"/platform/sync/{kind}", json={"window": window}, headers=admin)
            for kind in ("model", "database")
        }
        assert all(response.status_code == 200 for response in synced.values())
        # Two response rows are two model calls: inserted counts events, log_rows what was read.
        assert synced["model"].json()["log_rows"] == 2 and synced["model"].json()["inserted"] == 2
        shared_options = client.get("/platform/report-options?scope=shared").json()
        assert shared_options["default"]["name"] == "Native AI usage, all users"
        by_app = {"window": window, "group_by": "application"}
        everyone = client.post("/platform/usage?scope=shared", json=by_app, headers=admin).json()
        assert everyone["names"] == {
            "model": "Demo model",
            "app-one": "First app",
            "app-two": "Second app",
        }
        assert {(g["label"], tuple(g["key"])) for g in everyone["groups"]} == {
            ("First app", ("app-one",)),
            ("Second app", ("app-two",)),
            ("[unassigned]", (None,)),
        }
        by_model = client.post(
            "/platform/usage?scope=shared",
            json={**by_app, "group_by": "resource"},
            headers=admin,
        ).json()
        assert {g["label"]: g["key"] for g in by_model["groups"]} == {
            "Demo model / model": ["model", "model"],
            "db-1 / database": ["db-1", "database"],
        }

        reader = login(client, "bob")
        mine = client.post("/platform/usage", json=by_app, headers=reader).json()
        assert mine["names"] == {"model": "Demo model", "app-one": "First app"}
        assert {g["label"] for g in mine["groups"]} == {"First app", "[unassigned]"}
        assert "Second app" not in str(mine)
        compared = client.post("/platform/model-comparison", json=by_app, headers=reader).json()
        assert compared["names"] == {"model": "Demo model"}
        options = client.get("/platform/report-options").json()
        assert options["names"] == {"model": "Demo model", "app-one": "First app"}
        assert options["default"]["name"] == "My native AI usage"
        report = client.post(
            "/platform/reports/run",
            json={**options["default"], "window": window, "group_by": "application"},
            headers=reader,
        ).json()
        assert [(g["label"], g["key"]) for g in report["groups"]] == [("First app", ["app-one"])]
        assert report["names"] == {"model": "Demo model", "app-one": "First app"}
        workspace = client.post("/platform/workspace", json=by_app, headers=reader).json()
        assert "Second app" not in str(workspace)


def test_a_failed_name_lookup_never_fails_the_sync_and_ids_still_show(tmp_path: Path) -> None:
    upstream = named_usage_upstream()
    upstream.catalog_unavailable = True
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    with TestClient(app_at(tmp_path / "cost.db", upstream), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        for kind in ("model", "database"):
            response = client.post(f"/platform/sync/{kind}", json={"window": window}, headers=admin)
            assert response.status_code == 200, response.text
        result = client.post(
            "/platform/usage?scope=shared",
            json={"window": window, "group_by": "application"},
            headers=admin,
        ).json()
        assert result["names"] == {}
        assert {g["label"] for g in result["groups"]} == {"app-one", "app-two", "[unassigned]"}


def synced_admin(client: TestClient) -> tuple[dict[str, str], dict[str, str]]:
    auth = login(client, "alice")
    definition = controls(rates=[rate()]).definition.model_dump(mode="json")
    assert (
        client.put("/platform/controls?expected_version=0", json=definition, headers=auth)
    ).status_code == 200
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    for kind in ("model", "database"):
        assert (
            client.post(f"/platform/sync/{kind}", json={"window": window}, headers=auth)
        ).status_code == 200
    return auth, window


def test_the_usage_table_streams_rows_and_matches_the_list_based_totals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = app_at(tmp_path / "ledger.db", FakeSemoss())
    with TestClient(app, base_url=ORIGIN) as client:
        auth, window = synced_admin(client)
        expected = client.post(
            "/platform/usage?scope=shared", json={"window": window, "limit": 1}, headers=auth
        ).json()

        def never_list(*_: object, **__: object) -> None:
            raise AssertionError("usage must not load every event into a list")

        monkeypatch.setattr(OperationsLedger, "cost_events", never_list)
        for group_by in ("user", "application", "resource", "day", "kind"):
            response = client.post(
                "/platform/usage?scope=shared",
                json={"window": window, "limit": 1, "group_by": group_by},
                headers=auth,
            )
            assert response.status_code == 200, response.text
            body = response.json()
            assert body["totals"] == expected["totals"]
            assert body["total_events"] == expected["total_events"] == 2
            assert len(body["events"]) == 1
            assert body["next_offset"] == 1
            assert len(body["groups"]) == 1  # the group list obeys the same limit
            full = client.post(
                "/platform/usage?scope=shared",
                json={"window": window, "group_by": group_by},
                headers=auth,
            ).json()
            assert sum(group["totals"]["events"] for group in full["groups"]) == 2
        second = client.post(
            "/platform/usage?scope=shared",
            json={"window": window, "limit": 1, "offset": 1},
            headers=auth,
        ).json()
        assert second["next_offset"] is None
        assert (
            second["events"][0]["event"]["event_id"] != expected["events"][0]["event"]["event_id"]
        )


def test_extra_large_reads_wait_then_get_a_retry_later_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        max_heavy_reads=1,
    )
    monkeypatch.setattr(platform_module, "HEAVY_READ_WAIT_SECONDS", 0.2)
    entered, release = threading.Event(), threading.Event()
    real = OperationsLedger.iter_cost_events

    def slow(self: OperationsLedger, *args: object, **kwargs: object) -> object:
        entered.set()
        assert release.wait(10)
        return real(self, *args, **kwargs)  # type: ignore[arg-type]

    with TestClient(app, base_url=ORIGIN) as first, TestClient(app, base_url=ORIGIN) as second:
        auth, window = synced_admin(first)
        # another person: one SEMOSS login shares one connection, so it would wait its turn
        other = login(second, "bob")
        monkeypatch.setattr(OperationsLedger, "iter_cost_events", slow)
        results: list[int] = []
        worker = threading.Thread(
            target=lambda: results.append(
                first.post(
                    "/platform/usage?scope=shared", json={"window": window}, headers=auth
                ).status_code
            )
        )
        worker.start()
        assert entered.wait(10)
        busy = second.post("/platform/usage", json={"window": window}, headers=other)
        assert busy.status_code == 503
        assert busy.headers["retry-after"] == "5"
        # A cheap request is not blocked by the busy slot.
        assert second.get("/platform/session").status_code == 200
        release.set()
        worker.join(10)
        assert results == [200]
        monkeypatch.setattr(OperationsLedger, "iter_cost_events", real)
        assert (
            second.post("/platform/usage", json={"window": window}, headers=other).status_code
            == 200
        )


def test_the_heavy_read_cap_must_be_a_sane_number(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for bad in (0, 65):
        with pytest.raises(ValueError, match="max_heavy_reads"):
            create_platform_app(
                enabled=True,
                database_path=tmp_path / "x.db",
                settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
                max_heavy_reads=bad,
            )
    for raw in ("0", "65", "many", "-1"):
        monkeypatch.setenv("SEMOSS_COST_MAX_HEAVY_READS", raw)
        with pytest.raises(ValueError, match="SEMOSS_COST_MAX_HEAVY_READS"):
            heavy_reads_from_env()
    monkeypatch.setenv("SEMOSS_COST_MAX_HEAVY_READS", "8")
    assert heavy_reads_from_env() == 8
    monkeypatch.delenv("SEMOSS_COST_MAX_HEAVY_READS")
    assert heavy_reads_from_env() == 4


def window_json() -> dict[str, str]:
    return {"start": "2026-12-01", "end": "2026-12-02"}


def test_a_cookie_under_another_name_is_a_plain_401_that_names_the_setting(tmp_path: Path) -> None:
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(
            base_url="https://semoss.example/Monolith", session_cookie_name="JSESSIONID"
        ),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
    )
    with TestClient(app, base_url=ORIGIN) as client:
        # The browser holds SEMOSS's cookie under another name than the one configured, so the
        # add-on never sees it: a plain 401 that names the setting to check.
        client.cookies.set("monolith", "alice", domain="127.0.0.1", path="/")
        response = client.get("/platform/session")
        assert response.status_code == 401
        assert "SEMOSS_COST_PLATFORM_COOKIE_NAME" in response.json()["detail"]
        assert "monolith=" not in response.text
        # Under the configured name it works.
        client.cookies.clear()
        client.cookies.set("JSESSIONID", "alice", domain="127.0.0.1", path="/")
        assert client.get("/platform/session").status_code == 200


class _Closable:
    closed = False

    def close(self) -> None:
        self.closed = True


def test_the_total_session_limit_still_applies_but_one_owner_replaces_their_own_oldest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from semoss_cost import platform_sessions

    monkeypatch.setattr(platform_sessions, "TOTAL_LIMIT", 2)
    sessions = platform_sessions.Sessions(lambda: NOW)
    one, two = _Closable(), _Closable()
    sessions.add(one, "a", "digest-1")  # type: ignore[arg-type]
    sessions.add(two, "b", "digest-2")  # type: ignore[arg-type]
    with pytest.raises(Exception, match="capacity"):
        sessions.add(_Closable(), "c", "digest-3")  # type: ignore[arg-type]
    monkeypatch.setattr(platform_sessions, "PER_OWNER_LIMIT", 1)
    sessions.add(_Closable(), "a", "digest-4")  # type: ignore[arg-type]
    assert one.closed and not two.closed
    # Someone holding many SEMOSS sessions only ever replaces their own oldest.
    assert sessions.find("digest-2") == "digest-2" and sessions.find("digest-1") is None


def test_the_connected_app_does_not_publish_its_schema_to_anonymous_callers(
    tmp_path: Path,
) -> None:
    with TestClient(app_at(tmp_path / "ledger.db", FakeSemoss()), base_url=ORIGIN) as client:
        for path in ("/docs", "/redoc", "/openapi.json"):
            assert client.get(path).status_code in (401, 404), path
            assert "paths" not in client.get(path).text


def test_the_ledger_file_is_private_and_an_older_open_file_is_tightened(tmp_path: Path) -> None:
    import os
    import stat

    path = tmp_path / "ledger.db"
    path.write_bytes(b"")
    os.chmod(path, 0o644)
    with TestClient(app_at(path, FakeSemoss()), base_url=ORIGIN):
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    fresh = tmp_path / "fresh.db"
    with TestClient(app_at(fresh, FakeSemoss()), base_url=ORIGIN):
        assert stat.S_IMODE(fresh.stat().st_mode) == 0o600


def test_a_ledger_bound_to_another_semoss_fails_on_the_first_request_not_later(
    tmp_path: Path,
) -> None:
    path = tmp_path / "ledger.db"
    with TestClient(app_at(path, FakeSemoss()), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        assert (
            client.post(
                "/platform/sync/model", json={"window": window_json()}, headers=auth
            ).status_code
            == 200
        )
    other = create_platform_app(
        enabled=True,
        database_path=path,
        settings=PlatformSettings(base_url="https://other-semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
    )
    with TestClient(other, base_url=ORIGIN) as client:
        browser_login(client, "alice")
        response = client.get("/platform/session")
        assert response.status_code == 409
        detail = response.json()["detail"]
        # it says which setting to change, and does not echo either address
        assert "different SEMOSS URL" in detail and "SEMOSS_COST_DB" in detail
        assert "SEMOSS_COST_PLATFORM_URL" in detail and "other-semoss" not in detail
        assert client.get("/platform/session").status_code == 409


def test_the_preflight_says_before_the_start_that_the_ledger_belongs_to_another_semoss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from semoss_cost.preflight import run_checks

    path = tmp_path / "ledger.db"
    with TestClient(app_at(path, FakeSemoss()), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        client.post("/platform/sync/model", json={"window": window_json()}, headers=auth)
    monkeypatch.setenv("SEMOSS_COST_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_DB", str(path))
    base = PlatformSettings(base_url="https://semoss.example/Monolith")
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_URL", base.base_url)

    def database_findings() -> list[str]:
        return [
            f.message
            for f in run_checks()
            if f.area == "Database" and f.level == "error" and "different SEMOSS" in f.message
        ]

    # the same address and timezone as the ledger was made with: nothing to say
    assert database_findings() == []
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_TIMEZONE", "America/New_York")
    (timezone,) = database_findings()
    assert "different SEMOSS timezone" in timezone and "SEMOSS_COST_DB" in timezone
    monkeypatch.delenv("SEMOSS_COST_PLATFORM_TIMEZONE")
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_URL", "https://other-semoss.example/Monolith")
    (url,) = database_findings()
    assert "different SEMOSS URL" in url and "other-semoss" not in url


def test_the_personal_view_says_when_its_own_calls_are_hidden_by_lost_app_access(
    tmp_path: Path,
) -> None:
    upstream = FakeSemoss()
    upstream.model_rows = [
        {
            "MESSAGE_ID": message_id,
            "MESSAGE_TYPE": "RESPONSE",
            "MODEL_ID": "model",
            "TIME": "2026-12-01 01:00:00",
            "USER_ID": "bob",
            "USER_TYPE": "NATIVE",
            "APP_ID": application,
            "TOKENS": 10,
            "COST_MICROS": 1000,
        }
        for message_id, application in [("a", "app-one"), ("b", "app-two"), ("c", "app-two")]
    ]
    with TestClient(app_at(tmp_path / "ledger.db", upstream), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert (
            client.post(
                "/platform/sync/model", json={"window": window_json()}, headers=admin
            ).status_code
            == 200
        )
        shared = client.post(
            "/platform/usage?scope=shared", json={"window": window_json()}, headers=admin
        ).json()
        assert shared["hidden_by_access"] == 0
        assert shared["totals"]["events"] == 3
        reader = login(client, "bob")
        mine = client.post("/platform/usage", json={"window": window_json()}, headers=reader).json()
        assert mine["totals"]["events"] == 1 and mine["hidden_by_access"] == 2
        assert any("2 of your logged operations" in note for note in mine["notes"])
        home = client.post("/platform/workspace", json={"window": window_json()}, headers=reader)
        assert home.json()["hidden_by_access"] == 2
        # Nothing about another person's calls appears: the count covers only bob's own rows.
        assert "alice" not in mine["notes"].__repr__()


@pytest.mark.parametrize("amount", ["0", "-1", "-0.01"])
def test_a_budget_amount_must_be_greater_than_zero_and_says_so(amount: str) -> None:
    with pytest.raises(ValueError, match="greater than 0") as raised:
        Budget(
            id="b",
            name="Budget",
            scope=USER,
            window=WINDOW,
            amount_usd=amount,  # type: ignore[arg-type]
            basis="usage_estimate",
        )
    assert "greater than or equal" not in str(raised.value)


def browser_login(client: TestClient, name: str) -> None:
    """Hold the SEMOSS session cookie a browser would send to this add-on."""
    client.cookies.set("monolith", name, domain="127.0.0.1", path="/")


def test_the_semoss_login_is_the_only_login_and_the_add_on_sets_no_cookie(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    app = app_at(tmp_path / "ledger.db", upstream)
    with TestClient(app, base_url=ORIGIN) as alice, TestClient(app, base_url=ORIGIN) as bob:
        assert alice.get("/platform/session").status_code == 401
        browser_login(alice, "alice")
        browser_login(bob, "bob")
        first = alice.get("/platform/session")
        assert first.status_code == 200
        body = first.json()
        assert body["identity"] == {"user_id": "alice", "login_type": "NATIVE"}
        assert body["is_admin"] is True and "shared_login" not in body
        # The add-on sets no cookie of its own and leaks neither SEMOSS's token nor its cookie.
        assert "set-cookie" not in first.headers
        assert "upstream-csrf" not in first.text and "monolith" not in first.text
        again = alice.get("/platform/session")
        assert again.json()["csrf"] == body["csrf"] and "set-cookie" not in again.headers
        assert alice.get("/admin", follow_redirects=False).status_code == 200
        other = bob.get("/platform/session").json()
        assert other["identity"]["user_id"] == "bob" and other["is_admin"] is False
        assert other["csrf"] != body["csrf"]
        assert alice.get("/platform/applications").status_code == 200
        # Nothing here ever signs the user out of SEMOSS.
        assert not any(
            path.endswith("/logout/ALL") or "/auth/login" in path for path in upstream.paths
        )


def test_a_change_needs_the_token_derived_from_the_semoss_session(tmp_path: Path) -> None:
    app = app_at(tmp_path / "ledger.db", FakeSemoss())
    with TestClient(app, base_url=ORIGIN) as client, TestClient(app, base_url=ORIGIN) as bob:
        auth = login(client, "alice")
        window = {"window": {"start": "2026-12-01", "end": "2026-12-02"}}
        sync = "/platform/sync/model"
        # A page on another site can make the browser send the cookie but cannot read the token.
        assert client.post(sync, json=window, headers={"Origin": ORIGIN}).status_code == 403
        wrong = {"X-Cost-CSRF": "0" * 64, "Origin": ORIGIN}
        assert client.post(sync, json=window, headers=wrong).status_code == 403
        # Another user's token does not work for this one.
        elsewhere = login(bob, "bob")
        assert client.post(sync, json=window, headers=elsewhere).status_code == 403
        assert client.post(sync, json=window, headers=auth).status_code == 200


def test_the_session_follows_the_semoss_login(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    app = app_at(tmp_path / "ledger.db", upstream)
    with TestClient(app, base_url=ORIGIN) as client:
        browser_login(client, "alice")
        assert client.get("/platform/session").status_code == 200
        # Another SEMOSS account in the same browser must not inherit alice's session.
        browser_login(client, "bob")
        switched = client.get("/platform/session").json()
        assert switched["identity"]["user_id"] == "bob"
        # Signing out of SEMOSS ends access at the next request.
        sign_out_of_semoss(client)
        assert client.get("/platform/session").status_code == 401
        # A write needs the SEMOSS cookie too, and adopts it without a prior read.
        browser_login(client, "alice")
        assert (
            client.put("/platform/controls", json={}, headers={"Origin": ORIGIN}).status_code == 403
        )


def test_a_login_semoss_ended_stops_working_on_the_very_next_request(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    app = app_at(tmp_path / "ledger.db", upstream)
    with TestClient(app, base_url=ORIGIN) as client:
        browser_login(client, "alice")
        assert client.get("/platform/session").status_code == 200
        # SEMOSS stops accepting the cookie (its own sign-out or timeout) while the add-on
        # still holds the session it made from it.
        upstream.unavailable = True
        assert client.get("/platform/session").status_code == 401
        upstream.unavailable = False
        assert client.get("/platform/session").status_code == 200


def test_where_to_sign_in_is_semoss_never_the_add_on(tmp_path: Path) -> None:
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(
            base_url="https://semoss.example/Monolith", login_url="https://semoss.example/"
        ),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
    )
    with TestClient(app, base_url=ORIGIN) as client:
        assert client.get("/platform/signin").json() == {"login_url": "https://semoss.example/"}
    with TestClient(app_at(tmp_path / "plain.db", FakeSemoss()), base_url=ORIGIN) as client:
        assert client.get("/platform/signin").json() == {"login_url": None}


def test_refused_semoss_cookie_is_not_retried_for_a_while(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    upstream.unavailable = True
    app = app_at(tmp_path / "ledger.db", upstream)
    with TestClient(app, base_url=ORIGIN) as client:
        browser_login(client, "alice")
        assert client.get("/platform/session").status_code == 401
        calls = len(upstream.paths)
        for _ in range(3):
            assert client.get("/platform/session").status_code == 401
        assert len(upstream.paths) == calls
        browser_login(client, "carol")
        upstream.unavailable = False
        assert client.get("/platform/session").status_code == 200


def test_an_unusable_cookie_is_refused_without_asking_semoss(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    with TestClient(app_at(tmp_path / "on.db", upstream), base_url=ORIGIN) as client:
        browser_login(client, "a" * 5000)
        assert client.get("/platform/session").status_code == 401
        assert upstream.paths == []


def test_other_login_providers_are_accepted(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    upstream.profile_provider = "MICROSOFT"
    app = app_at(tmp_path / "ledger.db", upstream)
    with TestClient(app, base_url=ORIGIN) as client:
        browser_login(client, "alice")
        body = client.get("/platform/session").json()
        assert body["identity"] == {"user_id": "alice", "login_type": "MICROSOFT"}


def test_a_page_says_why_when_semoss_cannot_be_reached_and_the_api_still_answers_json(
    tmp_path: Path,
) -> None:
    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(down),
        now=lambda: NOW,
    )
    with TestClient(app, base_url=ORIGIN) as client:
        browser_login(client, "alice")
        for path in ("/admin", "/my-costs"):
            page = client.get(path, headers={"Accept": "text/html"})
            assert page.status_code == 502, path
            assert page.headers["content-type"].startswith("text/html")
            assert "cannot get what they need from SEMOSS" in page.text and "To fix" in page.text
            assert "SEMOSS_COST_PLATFORM_URL" in page.text and "<script" not in page.text
        api = client.get("/platform/session")
        assert api.status_code == 502 and api.json()["fix"]


def test_the_report_page_opens_on_an_empty_ledger_instead_of_a_404(tmp_path: Path) -> None:
    with TestClient(app_at(tmp_path / "ledger.db", FakeSemoss()), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        for scope in ("personal", "shared"):
            response = client.get(f"/platform/report-options?scope={scope}", headers=auth)
            assert response.status_code == 200, scope
            body = response.json()
            assert body["applications"] == [] and body["models"] == [] and body["users"] == []
