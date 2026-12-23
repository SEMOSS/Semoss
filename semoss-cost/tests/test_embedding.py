from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from test_platform_api import (
    ORIGIN,
    FakeSemoss,
    app_at,
    login,
    named_usage_upstream,
    synced_admin,
)

from semoss_cost import platform as platform_module
from semoss_cost.embedding import (
    checked_origin,
    content_security_policy,
    cookie_samesite,
    frame_ancestors,
)
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings

SEMOSS_UI = "https://semoss.example.com"


def test_only_https_or_loopback_origins_may_frame_the_page() -> None:
    assert checked_origin("https://semoss.example.com/") == SEMOSS_UI
    assert checked_origin("https://semoss.example.com:8443") == "https://semoss.example.com:8443"
    assert checked_origin("http://127.0.0.1:5173") == "http://127.0.0.1:5173"
    for bad in (
        "http://semoss.example.com",
        "https://user:pw@semoss.example.com",
        "https://semoss.example.com/app",
        "https://semoss.example.com?x=1",
        "https://semoss.example.com#top",
        "semoss.example.com",
        "*",
        "https://",
    ):
        with pytest.raises(ValueError, match="SEMOSS_COST_FRAME_ANCESTORS"):
            checked_origin(bad)


def test_localhost_and_ipv6_loopback_are_refused_with_the_reason() -> None:
    with pytest.raises(ValueError, match="http://127.0.0.1:<port>.*different site"):
        checked_origin("http://localhost:5173")
    with pytest.raises(ValueError, match="browsers ignore"):
        checked_origin("http://[::1]:5173")
    assert checked_origin("https://localhost:5173") == "https://localhost:5173"


def test_the_setting_lists_origins_without_repeats_and_has_a_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SEMOSS_COST_FRAME_ANCESTORS", raising=False)
    assert frame_ancestors() == ()
    monkeypatch.setenv(
        "SEMOSS_COST_FRAME_ANCESTORS", f"{SEMOSS_UI}, {SEMOSS_UI}/ https://b.example"
    )
    assert frame_ancestors() == (SEMOSS_UI, "https://b.example")
    many = " ".join(f"https://h{n}.example" for n in range(9))
    with pytest.raises(ValueError, match="at most"):
        frame_ancestors(many)


def test_cookies_stay_strict_unless_asked_and_none_needs_https(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SEMOSS_COST_COOKIE_SAMESITE", raising=False)
    assert cookie_samesite("http://127.0.0.1:8767") == "strict"
    assert cookie_samesite("http://127.0.0.1:8767", "LAX") == "lax"
    assert cookie_samesite("https://cost.example.com", "none") == "none"
    assert cookie_samesite("http://127.0.0.1:8767", " ") == "strict"
    with pytest.raises(ValueError, match="HTTPS"):
        cookie_samesite("http://127.0.0.1:8767", "none")
    with pytest.raises(ValueError, match="strict, lax or none"):
        cookie_samesite("https://cost.example.com", "sometimes")
    monkeypatch.setenv("SEMOSS_COST_COOKIE_SAMESITE", "lax")
    assert cookie_samesite("https://cost.example.com") == "lax"


def test_only_embed_pages_can_be_framed_and_only_by_named_origins() -> None:
    assert "frame-ancestors 'none'" in content_security_policy("/embed/applications", ())
    assert "frame-ancestors 'none'" in content_security_policy("/admin", (SEMOSS_UI,))
    framed = content_security_policy("/embed/applications", (SEMOSS_UI, "https://b.example"))
    assert f"frame-ancestors {SEMOSS_UI} https://b.example;" in framed
    assert "script-src 'self'" in framed and "default-src 'self'" in framed
    for unknown in (
        "/embed/",
        "/embed/other",
        "/embed/../admin",
        "/embed/%2e%2e/admin",
        "/Embed/applications",
    ):
        assert "frame-ancestors 'none'" in content_security_policy(unknown, (SEMOSS_UI,))


def build(path: Path, **more: Any) -> Any:
    upstream = more.pop("upstream", None) or FakeSemoss()
    return create_platform_app(
        enabled=True,
        database_path=path,
        settings=more.pop("settings", PlatformSettings(base_url="https://semoss.example/Monolith")),
        transport=httpx.MockTransport(upstream),
        now=lambda: platform_module.utc_now(),
        **more,
    )


def test_the_embed_page_is_served_without_signing_in_and_is_frameable_only_when_allowed(
    tmp_path: Path,
) -> None:
    with TestClient(build(tmp_path / "a.db"), base_url=ORIGIN) as client:
        page = client.get("/embed/applications")
        assert page.status_code == 200 and "platform-embed.js" in page.text
        assert "frame-ancestors 'none'" in page.headers["content-security-policy"]
        assert client.get("/platform-embed.js").status_code == 200
        assert client.get("/admin", follow_redirects=False).status_code == 303
    app = build(tmp_path / "b.db", embed_origins=(SEMOSS_UI,))
    with TestClient(app, base_url=ORIGIN) as client:
        framed = client.get("/embed/applications").headers["content-security-policy"]
        assert f"frame-ancestors {SEMOSS_UI};" in framed
        other = client.get("/").headers["content-security-policy"]
        assert "frame-ancestors 'none'" in other
        # The data is still behind the sign-in.
        assert client.post("/platform/usage/applications", json={}).status_code == 401


def test_the_cookie_policy_follows_the_setting(tmp_path: Path) -> None:
    with TestClient(build(tmp_path / "a.db"), base_url=ORIGIN) as client:
        cookie = client.post(
            "/platform/login", json={"username": "alice", "password": "test-only"}
        ).headers["set-cookie"]
        assert "samesite=strict" in cookie.lower()
    secure = PlatformSettings(
        base_url="https://semoss.example/Monolith", public_url="https://cost.example.com"
    )
    app = build(tmp_path / "b.db", settings=secure, cookie_same_site="none")
    with TestClient(app, base_url="https://cost.example.com") as client:
        response = client.post(
            "/platform/login",
            json={"username": "alice", "password": "test-only"},
            headers={"Origin": "https://cost.example.com"},
        )
        cookie = response.headers["set-cookie"].lower()
        assert "samesite=none" in cookie and "secure" in cookie
    with pytest.raises(ValueError, match="HTTPS"):
        build(tmp_path / "c.db", cookie_same_site="none")


def two_apps() -> FakeSemoss:
    upstream = named_usage_upstream()

    def row(message: str, user: str, app: str, micros: int) -> dict[str, object]:
        return {
            "MESSAGE_ID": message,
            "MESSAGE_TYPE": "RESPONSE",
            "MODEL_ID": "model",
            "TIME": "2026-12-01 01:00:00",
            "USER_ID": user,
            "USER_TYPE": "NATIVE",
            "APP_ID": app,
            "TOKENS": 10,
            "COST_MICROS": micros,
        }

    upstream.model_rows = [
        row("m1", "bob", "app-one", 1000),
        row("m2", "carol", "app-one", 3000),
        row("m3", "bob", "app-two", 2000),
        row("m4", "carol", "app-two", 500),
        row("m5", "alice", "app-one", 100),
        row("m6", "bob", "app-one", 1000),
    ]
    return upstream


def summary(client: TestClient, auth: dict[str, str], window: dict[str, str], **more: Any) -> Any:
    scope = more.pop("scope", "shared")
    return client.post(
        f"/platform/usage/applications?scope={scope}",
        json={"window": window, **more},
        headers=auth,
    )


def test_the_kind_filter_takes_model_database_or_null_but_not_the_word_all(tmp_path: Path) -> None:
    app = app_at(tmp_path / "ledger.db", two_apps())
    with TestClient(app, base_url=ORIGIN) as client:
        auth, window = synced_admin(client)
        # The plugin guide documents exactly these: a missing kind is "model", null is both kinds.
        assert summary(client, auth, window).json()["kind"] == "model"
        both = summary(client, auth, window, kind=None)
        assert both.status_code == 200, both.text
        assert both.json()["kind"] is None
        models = summary(client, auth, window, kind="model").json()["totals"]["events"]
        databases = summary(client, auth, window, kind="database")
        assert databases.status_code == 200
        assert databases.json()["totals"]["events"] > 0
        assert both.json()["totals"]["events"] == models + databases.json()["totals"]["events"]
        assert summary(client, auth, window, kind="all").status_code == 422


def test_an_administrator_sees_every_application_and_every_user(tmp_path: Path) -> None:
    app = app_at(tmp_path / "ledger.db", two_apps())
    with TestClient(app, base_url=ORIGIN) as client:
        auth, window = synced_admin(client)
        response = summary(client, auth, window)
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["scope"] == "shared" and body["kind"] == "model"
        assert body["total_applications"] == 2 and body["total_users"] == 3
        assert body["totals"]["events"] == 6
        first, second = body["applications"]
        # app-one: 3 users and 4 calls; app-two: 2 users and 2 calls; biggest spend first.
        assert (first["application_id"], first["label"]) == ("app-one", "First app")
        assert (second["application_id"], second["label"]) == ("app-two", "Second app")
        assert first["totals"]["events"] == 4 and first["total_users"] == 3
        assert [user["user_id"] for user in first["users"]] == ["carol", "bob", "alice"]
        assert [user["totals"]["events"] for user in first["users"]] == [1, 2, 1]
        assert {user["login_type"] for user in first["users"]} == {"NATIVE"}
        assert second["totals"]["events"] == 2
        assert [user["user_id"] for user in second["users"]] == ["bob", "carol"]
        # Every user's calls add up to the application's calls.
        for application in body["applications"]:
            assert (
                sum(u["totals"]["events"] for u in application["users"])
                == (application["totals"]["events"])
            )
        assert body["hidden_by_access"] == 0
        assert "never added together" in " ".join(body["notes"])


def test_the_report_can_cap_applications_and_users_and_says_how_many_exist(
    tmp_path: Path,
) -> None:
    app = app_at(tmp_path / "ledger.db", two_apps())
    with TestClient(app, base_url=ORIGIN) as client:
        auth, window = synced_admin(client)
        body = summary(client, auth, window, limit=1, users_per_application=2).json()
        assert body["total_applications"] == 2 and len(body["applications"]) == 1
        only = body["applications"][0]
        assert only["total_users"] == 3 and len(only["users"]) == 2
        assert [user["user_id"] for user in only["users"]] == ["carol", "bob"]
        # Totals still cover everything, not just what is shown.
        assert body["totals"]["events"] == 6
        for bad in ({"limit": 0}, {"limit": 501}, {"users_per_application": 0}, {"extra": 1}):
            assert summary(client, auth, window, **bad).status_code == 422


def test_calls_outside_any_application_are_listed_as_unassigned(tmp_path: Path) -> None:
    app = app_at(tmp_path / "ledger.db", two_apps())
    with TestClient(app, base_url=ORIGIN) as client:
        auth, window = synced_admin(client)
        body = summary(client, auth, window, kind=None).json()
        unassigned = [a for a in body["applications"] if a["application_id"] is None]
        assert len(unassigned) == 1 and unassigned[0]["label"] == "[unassigned]"
        assert body["totals"]["events"] == 8  # the six model calls and two database queries
        assert {u["user_id"] for u in unassigned[0]["users"]} == {"alice", "bob"}


def test_a_regular_user_sees_only_their_own_usage_and_cannot_ask_for_everyone(
    tmp_path: Path,
) -> None:
    app = app_at(tmp_path / "ledger.db", two_apps())
    with TestClient(app, base_url=ORIGIN) as admin, TestClient(app, base_url=ORIGIN) as user:
        _, window = synced_admin(admin)
        reader = login(user, "bob")
        assert summary(user, reader, window, scope="shared").status_code == 403
        body = summary(user, reader, window, scope="personal").json()
        # Bob can open app-one only; his app-two calls are not shown, and he is told.
        assert [a["application_id"] for a in body["applications"]] == ["app-one"]
        assert body["applications"][0]["total_users"] == 1
        assert [u["user_id"] for u in body["applications"][0]["users"]] == ["bob"]
        assert body["totals"]["events"] == 2 and body["total_users"] == 1
        assert body["hidden_by_access"] == 1
        assert "carol" not in str(body) and "app-two" not in str(body["applications"])
        assert any("no longer open" in note for note in body["notes"])


def test_nothing_synced_is_a_clear_conflict_not_an_empty_report(tmp_path: Path) -> None:
    with TestClient(app_at(tmp_path / "ledger.db", FakeSemoss()), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        response = summary(client, auth, {"start": "2026-12-01", "end": "2026-12-02"})
        assert response.status_code == 409


def test_a_report_with_too_many_application_user_pairs_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = app_at(tmp_path / "ledger.db", two_apps())
    with TestClient(app, base_url=ORIGIN) as client:
        auth, window = synced_admin(client)
        monkeypatch.setattr(platform_module, "MAX_APPLICATION_USER_PAIRS", 2)
        refused = summary(client, auth, window)
        assert refused.status_code == 422 and "shorter date range" in refused.json()["detail"]
