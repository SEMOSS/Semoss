"""Check the connected UI with local test identities without logging their credentials."""

import json
from functools import partial
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import Error, Locator, Page, Response, expect, sync_playwright

from semoss_cost.platform_client import PlatformPrincipal

BASE = "http://127.0.0.1:8767"
RUNTIME = Path(__file__).resolve().parents[1] / "data" / "instance"


def record_page_error(errors: list[str], error: Error) -> None:
    errors.append(error.name or "Error")


def submit(
    page: Page, name: str, path: str, method: str = "POST", *, within: Locator | None = None
) -> Response:
    button = (within or page).get_by_role("button", name=name, exact=True)
    with page.expect_response(
        lambda response: urlsplit(response.url).path == path and response.request.method == method
    ) as pending:
        button.click()
    response = pending.value
    assert response.ok, f"{name} returned HTTP {response.status}"
    expect(page.locator("input:visible").first).to_be_enabled()
    expect(page.locator("#error")).to_be_hidden()
    return response


def sign_in(page: Page, account: str) -> PlatformPrincipal:
    credentials = json.loads((RUNTIME / f"{account}.json").read_text())
    expect(page.locator("#sign-in")).to_be_visible()
    page.get_by_role("textbox", name="Native username", exact=True).fill(credentials["username"])
    page.get_by_role("textbox", name="Password", exact=True).fill(credentials["password"])
    with page.expect_response(lambda response: response.url == BASE + "/platform/login") as pending:
        page.get_by_role("button", name="Sign in", exact=True).click()
    assert pending.value.ok, "Native browser sign-in failed"
    expect(page).to_have_url(BASE + ("/admin" if account == "admin" else "/my-costs"))
    expect(page.locator("#status")).to_contain_text("Connected.")
    session = page.request.get("/platform/session")
    assert session.ok
    data = session.json()
    return PlatformPrincipal(identity=data["identity"], is_admin=data["is_admin"])


def verify_application_access(page: Page) -> None:
    project = json.loads((RUNTIME / "rbac-project.json").read_text())["project_id"]
    reader = json.loads((RUNTIME / "reader.json").read_text())
    page.locator("#application-search").fill(project)
    found = submit(page, "Find applications", "/platform/applications", "GET").json()
    assert len(found["applications"]) == 1
    assert page.locator("#grant-application").input_value() == project
    page.locator("#user-search").fill(reader["username"])
    found_users = submit(page, "Find users", "/platform/users", "GET").json()["users"]
    assert len(found_users) == 1 and found_users[0]["identity"]["login_type"] == "NATIVE"
    subject = found_users[0]["identity"]
    path = f"/platform/applications/{project}/members"
    for action, permission, method in (
        ("edit", "EDIT", "PUT"),
        ("remove", "EDIT", "DELETE"),
        ("add", "READ_ONLY", "POST"),
    ):
        page.locator("#grant-action").select_option(action)
        page.locator("#grant-permission").select_option(permission)
        page.locator("#grant-confirm").check()
        submit(page, "Apply SEMOSS permission", path, method)
        response = page.request.get(path)
        assert response.ok
        matching = [
            member for member in response.json()["members"] if member["identity"] == subject
        ]
        if action == "remove":
            assert not matching
        else:
            assert len(matching) == 1 and matching[0]["permission"] == permission
        expect(page.locator("#grant-confirm")).not_to_be_checked()
    print("PASS browser: native application selection, typed user search, edit/revoke/add grants")


def main() -> None:
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome", headless=True)
        context = browser.new_context(base_url=BASE, viewport={"width": 1440, "height": 1000})
        context.route(
            "**/*",
            lambda route: (
                route.continue_()
                if urlsplit(route.request.url).netloc == "127.0.0.1:8767"
                else route.abort()
            ),
        )
        page = context.new_page()
        errors: list[str] = []
        page.on("pageerror", partial(record_page_error, errors))
        try:
            page.goto(BASE + "/my-costs")
            expect(page).to_have_url(BASE + "/")
            admin = sign_in(page, "admin")
            assert admin.is_admin
            page.get_by_role("link", name="Secure", exact=True).click()
            expect(
                page.get_by_role("heading", name="Application access", exact=True)
            ).to_be_visible()
            verify_application_access(page)
            page.get_by_role("link", name="Cost Explorer", exact=True).click()
            page.locator("#scope").select_option("shared")
            page.locator("#group").select_option("user")
            report = submit(page, "Run usage report", "/platform/usage").json()
            assert report["totals"]["events"] >= 6 and len(report["groups"]) == 2
            expect(page.locator("#totals")).to_contain_text("Unavailable")
            page.get_by_role("button", name="Explain cost", exact=True).first.click()
            expect(page.locator("#trace")).to_be_visible()
            trace = json.loads(page.locator("#trace").inner_text())
            assert trace["valuation"]["basis"] == "usage_estimate"
            assert trace["valuation"]["rate"] is not None
            print("PASS browser: native admin report and operation cost trace")

            current = page.request.get("/platform/controls").json()
            rate = current["definition"]["rates"][0]
            page.get_by_role("link", name="Integrations", exact=True).click()
            page.locator("#rate-resource").fill(rate["resource_id"])
            page.locator("#rate-price").fill("0.01")
            page.locator("#rate-note").fill(
                "VALIDATION ONLY: variable per-query fee, excluding fixed hosting"
            )
            saved = submit(page, "Save resource rate", "/platform/controls", "PUT").json()
            assert saved["version"] == current["version"] + 1
            page.get_by_role("link", name="Cost Explorer", exact=True).click()
            page.locator("#pool-id").fill("validation-host")
            page.locator("#pool-name").fill("VALIDATION ONLY: fixed hosting")
            page.locator("#pool-amount").fill("31")
            submit(page, "Save cost pool", "/platform/controls", "PUT")
            allocation = submit(
                page, "Calculate allocations for report window", "/platform/allocations"
            ).json()
            assert len(allocation["shares"]) == 2
            audit = page.get_by_role("link", name="Open immutable allocation audit")
            expect(audit).to_be_visible()
            audit_path = audit.get_attribute("href")
            assert audit_path
            assert page.request.get(audit_path).ok
            print("PASS browser: rate management, shared pool editing and allocation audit")

            budget = current["definition"]["budgets"][0]
            page.get_by_role("link", name="Budgets", exact=True).click()
            page.locator("#budget-id").fill(budget["id"])
            page.locator("#budget-name").fill(budget["name"])
            page.locator("#budget-subject").fill(budget["scope"]["id"])
            page.locator("#budget-amount").fill("0.02")
            submit(page, "Save budget", "/platform/controls", "PUT")
            submit(page, "Evaluate budgets", "/platform/budgets/evaluate")
            expect(page.locator("#alerts")).to_contain_text("validation-reader")
            page.get_by_role("link", name="Cost Explorer", exact=True).click()
            page.locator("#forecast-users").fill("2")
            page.locator("#forecast-future-users").fill("4")
            page.locator("#forecast-requests").fill("10")
            page.locator("#forecast-growth").fill("25")
            page.locator("#forecast-pools").select_option("validation-host")
            forecast = submit(page, "Run what-if forecast", "/platform/forecast").json()
            assert forecast["projection"]["scenario_variable_usd"] == "15.000000"
            expect(page.locator("#forecast-result")).to_contain_text("$15.000000")
            expect(page.locator("#forecast-result")).to_contain_text("insufficient history")
            print("PASS browser: budget form, real alerts and explicit forecast assumptions")

            page.get_by_role("link", name="Reports", exact=True).click()
            expect(page.locator("#status")).to_contain_text("Choose filters")
            expect(page.locator("#workspace-badge")).to_contain_text("CONNECTED SEMOSS METADATA")
            expect(page.locator("#person")).to_be_hidden()
            expect(page.locator("#admin")).to_be_hidden()
            page.locator("#name").fill("Local acceptance personal view")
            result = submit(page, "Run report", "/platform/reports/run").json()
            assert result["synthetic"] is False
            with page.expect_response(
                lambda response: (
                    "/platform/report-views/personal/" in response.url
                    and response.request.method == "PUT"
                )
            ) as pending:
                page.get_by_role("button", name="Save personal view", exact=True).click()
            assert pending.value.ok
            saved_view = pending.value.json()
            page.reload()
            expect(page.locator("#status")).to_contain_text("Choose filters")
            page.locator("#views").select_option(f"personal/{saved_view['id']}")
            expect(page.locator("#name")).to_have_value("Local acceptance personal view")
            submit(
                page,
                "Delete selected view",
                f"/platform/report-views/personal/{saved_view['id']}",
                "DELETE",
            )
            page.set_viewport_size({"width": 390, "height": 844})
            assert page.evaluate("() => document.documentElement.scrollWidth <= innerWidth"), (
                "Report page overflows a narrow viewport"
            )
            page.set_viewport_size({"width": 1440, "height": 1000})
            print("PASS browser: native report provenance, persistent saved view and mobile layout")

            page.goto(BASE)
            expect(page.locator("#status")).to_contain_text("Connected.")
            page.get_by_role("link", name="Cost Explorer", exact=True).click()
            session = page.request.get("/platform/session").json()
            assert page.request.delete(
                "/platform/session", headers={"X-Cost-CSRF": session["csrf"], "Origin": BASE}
            ).ok
            page.get_by_role("button", name="Run usage report", exact=True).click()
            expect(page).to_have_url(BASE + "/")
            expect(page.locator("#sign-in")).to_be_visible()
            expect(page.locator("#workspace")).to_have_count(0)

            reader = sign_in(page, "reader")
            assert not reader.is_admin
            expect(page.locator("#page-title")).to_have_text("Home")
            expect(page.locator("#rates")).to_have_count(0)
            expect(page.locator("#forecast")).to_have_count(0)
            expect(page.locator("#grant-form")).to_have_count(0)
            assert page.request.get("/admin").status == 403
            page.get_by_role("link", name="Cost Explorer", exact=True).click()
            personal = submit(page, "Run usage report", "/platform/usage").json()
            assert personal["events"] and all(
                row["event"]["user_id"] == reader.identity.user_id for row in personal["events"]
            )
            assert page.request.get("/platform/controls").status == 403
            own = submit(
                page, "Calculate my shares for report window", "/platform/allocations"
            ).json()
            assert "pool_total_usd" not in own
            assert all(row["scope"]["id"] == reader.identity.user_id for row in own["shares"])
            page.set_viewport_size({"width": 390, "height": 844})
            assert page.evaluate("() => document.documentElement.scrollWidth <= innerWidth"), (
                "Control center overflows a narrow viewport"
            )
            page.get_by_role("button", name="Sign out", exact=True).click()
            expect(page).to_have_url(BASE + "/")
            expect(page.locator("#sign-in")).to_be_visible()
            expect(page.locator("#events")).to_have_count(0)
            expect(page.locator("#trace")).to_have_count(0)
            assert not errors, f"Uncaught browser errors: {errors}"
            print(
                "PASS browser: expired-session recovery, personal isolation and complete sign-out"
            )
        finally:
            context.close()
            browser.close()


if __name__ == "__main__":
    main()
