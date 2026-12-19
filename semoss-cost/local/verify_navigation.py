"""Verify the runtime-gated native SEMOSS menu with existing local test identities."""

import argparse
import json
from functools import partial
from urllib.parse import urlsplit

from playwright._impl._api_structures import SetCookieParam
from playwright.sync_api import Request, expect, sync_playwright
from pydantic import SecretStr
from verify_browser import BASE, RUNTIME, record_page_error, sign_in

from semoss_cost.platform_client import PlatformClient, PlatformSettings

NATIVE = "https://localhost:8443/SemossWeb/packages/client/dist/"


def record_cost_request(requests: list[str], request: Request) -> None:
    if urlsplit(request.url).netloc == "127.0.0.1:8767":
        requests.append(request.method)


def verify_navigation(enabled: bool) -> None:
    settings = PlatformSettings(
        base_url="https://localhost:8443/Monolith",
        public_url=BASE,
        ca_file=RUNTIME / "readiness-ca.pem",
    )
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome", headless=True)
        try:
            for account in ("admin", "reader"):
                client = PlatformClient(settings)
                try:
                    credentials = json.loads((RUNTIME / f"{account}.json").read_text())
                    principal = client.login(
                        credentials["username"], SecretStr(credentials["password"])
                    )
                    context = browser.new_context(
                        base_url=BASE,
                        ignore_https_errors=True,
                        viewport={"width": 1440, "height": 1000},
                    )
                    try:
                        context.route(
                            "**/*",
                            lambda route: (
                                route.continue_()
                                if urlsplit(route.request.url).netloc
                                in {"localhost:8443", "127.0.0.1:8767"}
                                else route.abort()
                            ),
                        )
                        cookies: list[SetCookieParam] = []
                        for cookie in client.client.cookies.jar:
                            assert cookie.value is not None, "Native cookie has no value"
                            cookies.append(
                                {
                                    "name": cookie.name,
                                    "value": cookie.value,
                                    "domain": "localhost",
                                    "path": cookie.path,
                                    "secure": cookie.secure,
                                    "httpOnly": cookie.has_nonstandard_attr("HttpOnly"),
                                }
                            )
                        context.add_cookies(cookies)
                        page = context.new_page()
                        page_errors: list[str] = []
                        cost_requests: list[str] = []
                        page.on("pageerror", partial(record_page_error, page_errors))
                        context.on("request", partial(record_cost_request, cost_requests))
                        page.goto(NATIVE)
                        with page.expect_response(
                            lambda response: urlsplit(response.url).path.endswith(
                                "/cost-plugin.json"
                            )
                        ) as config:
                            page.get_by_role("button", name="Open sidebar", exact=True).click()
                        assert config.value.ok
                        assert config.value.json()["enabled"] is enabled
                        expect(page.get_by_role("link", name="Home", exact=True)).to_be_visible()
                        link = page.get_by_test_id("sidebar-costs-btn")
                        if enabled:
                            role = "admin" if principal.is_admin else "my-costs"
                            label = "Cost administration" if principal.is_admin else "My costs"
                            expect(link).to_have_accessible_name(label)
                            expect(link).to_have_attribute("href", BASE + "/" + role)
                            with context.expect_page() as opened:
                                link.click()
                            cost_page = opened.value
                            expect(cost_page).to_have_url(BASE + "/")
                            signed_in = sign_in(cost_page, account)
                            assert signed_in.identity == principal.identity
                            assert signed_in.is_admin == principal.is_admin
                            cost_page.get_by_role("button", name="Sign out", exact=True).click()
                            expect(cost_page).to_have_url(BASE + "/")
                            cost_page.close()
                        else:
                            expect(link).to_have_count(0)
                            assert not cost_requests, "Disabled navigation contacted the plugin"
                        assert not page_errors, f"Native page errors: {page_errors}"
                        print(
                            f"PASS native menu: {account}, {'enabled' if enabled else 'disabled'}"
                        )
                    finally:
                        context.close()
                    client.logout()
                finally:
                    client.close()
        finally:
            browser.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected", choices=["enabled", "disabled"], required=True)
    args = parser.parse_args()
    verify_navigation(args.expected == "enabled")


if __name__ == "__main__":
    main()
