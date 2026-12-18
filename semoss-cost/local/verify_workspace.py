"""Verify the connected product journey using prepared local test accounts."""

from functools import partial
from urllib.parse import urlsplit
from uuid import uuid4

from playwright.sync_api import Page, expect, sync_playwright
from verify_browser import BASE, record_page_error, sign_in, submit


def verify_declarations_and_reviews(page: Page) -> None:
    identifier = f"browser-workspace-{uuid4().hex}"
    note = f"TEST ONLY: workspace acceptance {identifier}"
    review_id = None
    before = page.request.get("/platform/controls").json()["definition"]
    try:
        page.get_by_role("link", name="Commitments", exact=True).click()
        page.get_by_text("Add or edit a declaration", exact=True).click()
        for field, value in {
            "id": identifier,
            "name": identifier,
            "amount": "31",
            "start": page.locator("#start").input_value(),
            "end": page.locator("#end").input_value(),
            "resource": "local-test-resource",
            "note": note,
        }.items():
            page.locator(f"#commitment-{field}").fill(value)
        saved = submit(page, "Save commitment", "/platform/controls", "PUT").json()
        declared = next(
            item for item in saved["definition"]["commitments"] if item["id"] == identifier
        )
        assert declared["monthly_usd"] == "31"
        page.reload()
        expect(page.locator("#status")).to_contain_text("Connected.")
        row = page.locator("#commitments-table tbody tr").filter(has_text=identifier)
        expect(row).to_contain_text("$31.000000")
        row.get_by_role("button", name="Edit declaration", exact=True).click()
        page.locator("#commitment-amount").fill("62")
        submit(page, "Save commitment", "/platform/controls", "PUT")
        expect(row).to_contain_text("$62.000000")
        row.get_by_text("Remove", exact=True).click()
        submit(page, "Confirm remove declaration", "/platform/controls", "PUT", within=row)
        expect(row).to_have_count(0)
        page.get_by_role("link", name="Optimizations", exact=True).click()
        card = page.locator("#insights .insight-card").first
        review_id = card.get_attribute("data-insight-id")
        assert review_id
        card = page.locator(f'[data-insight-id="{review_id}"]')
        card.get_by_label("Review status").select_option("reviewing")
        card.get_by_label("Review note").fill(note)
        saved = submit(page, "Save review", "/platform/controls", "PUT", within=card).json()
        assert (
            next(item for item in saved["definition"]["reviews"] if item["id"] == review_id)[
                "status"
            ]
            == "reviewing"
        )
        page.reload()
        expect(page.locator("#status")).to_contain_text("Connected.")
        expect(card.get_by_label("Review status")).to_have_value("reviewing")
        expect(card.get_by_label("Review note")).to_have_value(note)
        page.locator("#insight-status").select_option("dismissed")
        expect(card).to_have_count(0)
        page.locator("#insight-status").select_option("reviewing")
        expect(card).to_be_visible()
        expect(card).not_to_contain_text("savings_usd")
        print("PASS: persisted commitment add/edit/remove and scoped optimization review workflow")
    finally:
        current = page.request.get("/platform/controls")
        assert current.ok, "Cannot read current controls to clean up browser fixtures"
        settings = current.json()
        definition = settings["definition"]
        declaration = next(
            (item for item in definition["commitments"] if item["id"] == identifier), None
        )
        review = next((item for item in definition["reviews"] if item["id"] == review_id), None)
        if declaration or (review and review["note"] == note):
            definition["commitments"] = [
                item for item in definition["commitments"] if item["id"] != identifier
            ]
            if review and review["note"] == note:
                definition["reviews"] = [
                    item for item in definition["reviews"] if item["id"] != review_id
                ] + [item for item in before["reviews"] if item["id"] == review_id]
            definition["change_note"] = "Remove only workspace browser-test fixtures"
            session = page.request.get("/platform/session").json()
            cleaned = page.request.put(
                f"/platform/controls?expected_version={settings['version']}",
                data=definition,
                headers={"X-Cost-CSRF": session["csrf"], "Origin": BASE},
            )
            assert cleaned.ok, "Browser fixture cleanup conflicted; inspect current controls"
        page.reload()
        expect(page.locator("#status")).to_contain_text("Connected.")


def verify_chart_and_failure_states(page: Page) -> None:
    original = {key: page.locator(f"#{key}").input_value() for key in ("start", "end")}
    page.get_by_role("link", name="Home", exact=True).click()
    page.locator("#chart-basis").select_option("recorded_usd")
    expect(page.locator("#home-chart")).to_contain_text("unavailable")
    page.locator("#chart-basis").select_option("estimated_usd")
    with page.expect_response(
        lambda response: urlsplit(response.url).path == "/platform/usage"
    ) as pending:
        page.locator('#home-chart [role="button"]').first.press("Enter")
    assert pending.value.ok
    expect(page.locator("#workspace")).to_have_attribute("aria-busy", "false")
    expect(page.locator("#page-title")).to_have_text("Cost Explorer")
    assert page.locator("#start").input_value() != original["start"]
    expect(page.locator("#events tbody tr").first).to_be_visible()
    for key, value in original.items():
        page.locator(f"#{key}").fill(value)
    page.locator("#resource-filter").fill("workspace-test-no-matching-resource")
    empty = submit(page, "Run usage report", "/platform/usage").json()
    assert empty["total_events"] == 0 and empty["totals"]["estimated_usd"] is None
    page.get_by_role("link", name="Home", exact=True).click()
    expect(page.locator("#home-metrics")).to_contain_text("Unavailable")
    expect(page.locator("#home-chart")).to_contain_text("No observed daily activity")
    page.get_by_role("link", name="Cost Explorer", exact=True).click()
    page.locator("#resource-filter").fill("")
    submit(page, "Run usage report", "/platform/usage")
    page.route(
        "**/platform/workspace?*",
        lambda route: route.fulfill(
            status=503,
            content_type="application/json",
            body='{"detail":"Simulated workspace failure for browser acceptance"}',
        ),
    )
    try:
        with page.expect_response(
            lambda response: urlsplit(response.url).path == "/platform/workspace"
        ) as failed:
            page.get_by_role("button", name="Run usage report", exact=True).click()
        assert failed.value.status == 503
        expect(page.locator("#error")).to_contain_text("Simulated workspace failure")
        expect(page.locator("#home-metrics")).to_be_empty()
    finally:
        page.unroute("**/platform/workspace?*")
    submit(page, "Run usage report", "/platform/usage")
    expect(page.locator("#home-chart svg")).to_be_visible()
    print("PASS: keyboard chart drill-down, unavailable/empty costs, explicit errors and recovery")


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
            page.goto(BASE)
            sign_in(page, "admin")
            expect(page.locator("#page-title")).to_have_text("Home")
            expect(page.locator("#home-metrics")).to_contain_text("Recorded model")
            expect(page.locator("#home-chart svg")).to_be_visible()
            for title, target in [
                ("Integrations", "integrations"),
                ("Budgets", "budgets"),
                ("Commitments", "commitments"),
                ("Optimizations", "optimizations"),
                ("Secure", "secure"),
                ("Cost Explorer", "explorer"),
            ]:
                page.get_by_role("link", name=title, exact=True).click()
                expect(page.locator("#page-title")).to_have_text(title)
                expect(page.locator(f'[data-page="{target}"]').first).to_be_visible()
            verify_declarations_and_reviews(page)
            page.get_by_role("link", name="Cost Explorer", exact=True).click()
            page.locator("#kind").select_option("database")
            report = submit(page, "Run usage report", "/platform/usage").json()
            assert report["total_events"] > 0
            page.get_by_role("link", name="Home", exact=True).click()
            page.reload()
            expect(page.locator("#home-metrics")).to_contain_text("Logged operations")
            page.get_by_role("link", name="Cost Explorer", exact=True).click()
            expect(page.locator("#kind")).to_have_value("database")
            page.get_by_role("button", name="Explain cost", exact=True).first.click()
            expect(page.locator("#trace")).to_be_visible()
            verify_chart_and_failure_states(page)
            page.get_by_role("link", name="Secure", exact=True).click()
            expect(page.locator("#governance-checks")).to_contain_text("Not assessed")
            expect(page.locator("#grant-form")).to_be_visible()
            page.get_by_role("link", name="Reports", exact=True).click()
            expect(page.locator("#page-title")).to_have_text("Reports")
            expect(page.locator("#status")).to_contain_text("Choose filters")
            page.get_by_role("link", name="Home", exact=True).click()
            expect(page.locator("#page-title")).to_have_text("Home")
            submit(page, "Sign out", "/platform/session", "DELETE")
            expect(page).to_have_url(BASE + "/", timeout=15000)
            sign_in(page, "reader")
            expect(page.locator("#page-title")).to_have_text("Home")
            expect(page.get_by_role("link", name="Commitments", exact=True)).to_have_count(0)
            expect(page.locator("#grant-form")).to_have_count(0)
            page.get_by_role("link", name="Cost Explorer", exact=True).click()
            mine = submit(page, "Run usage report", "/platform/usage").json()
            assert mine["events"]
            user_ids = {row["event"]["user_id"] for row in mine["events"]}
            assert len(user_ids) == 1
            page.get_by_role("link", name="Budgets", exact=True).click()
            expect(page.locator("#budget-progress")).to_be_visible()
            page.get_by_role("link", name="Secure", exact=True).click()
            expect(page.locator("#governance-checks")).to_contain_text("No compliance score")
            page.set_viewport_size({"width": 390, "height": 844})
            for title in (
                "Home",
                "Cost Explorer",
                "Integrations",
                "Budgets",
                "Optimizations",
                "Secure",
            ):
                page.get_by_role("link", name=title, exact=True).click()
                expect(page.locator("#page-title")).to_have_text(title)
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            submit(page, "Sign out", "/platform/session", "DELETE")
            expect(page).to_have_url(BASE + "/", timeout=15000)
            assert not errors, f"Uncaught browser errors: {errors}"
            print(
                "PASS: Home-to-Secure journey, persistent context, role isolation and mobile layout"
            )
        finally:
            context.close()
            browser.close()


if __name__ == "__main__":
    main()
