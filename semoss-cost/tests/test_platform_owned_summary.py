from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from test_platform_api import ORIGIN, FakeSemoss, app_at, browser_login, login

from semoss_cost.platform_access import application_role

WINDOW = "start=2026-11-30&end=2026-12-03"


def model_row(message_id: str, user: str, application: str | None, micros: int = 1000) -> dict:
    return {
        "MESSAGE_ID": message_id,
        "MESSAGE_TYPE": "RESPONSE",
        "MODEL_ID": "model",
        "TIME": "2026-12-01 01:00:00",
        "USER_ID": user,
        "USER_TYPE": "NATIVE",
        "APP_ID": application,
        "TOKENS": 10,
        "COST_MICROS": micros,
    }


def upstream_with_usage() -> FakeSemoss:
    upstream = FakeSemoss()
    upstream.model_rows = [
        model_row("a1", "bob", "app-one"),
        model_row("a2", "bob", "app-one"),
        model_row("a3", "alice", "app-one", 3000),  # someone else's use of bob's application
        model_row("b1", "bob", "app-two"),  # an application bob does not own
        model_row("n1", "bob", None),  # no application at all
    ]
    upstream.grants[("app-one", "bob", "NATIVE")] = "OWNER"
    return upstream


def synced(client: TestClient) -> None:
    admin = login(client, "alice")
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    for kind in ("model", "database"):
        reply = client.post(f"/platform/sync/{kind}", json={"window": window}, headers=admin)
        assert reply.status_code == 200, reply.text
    client.delete("/platform/session", headers=admin)


def test_an_owner_sees_their_application_summed_over_every_user(tmp_path: Path) -> None:
    with TestClient(app_at(tmp_path / "ledger.db", upstream_with_usage()), base_url=ORIGIN) as c:
        synced(c)
        login(c, "bob")
        reply = c.get(f"/platform/owned/summary?{WINDOW}")
        assert reply.status_code == 200, reply.text
        body = reply.json()
        assert body["synced"] is True and body["total_applications"] == 1
        [application] = body["applications"]
        assert application["application_id"] == "app-one" and application["label"] == "First app"
        # three responses by two people, one recorded cost: 0.001 + 0.001 + 0.003
        assert application["totals"] == {
            "events": 3,
            "recorded_usd": "0.005000",
            "estimated_usd": None,
            "unpriced_events": 0,
            "failures": 0,
        }
        days = {entry["day"]: entry for entry in application["days"]}
        assert list(days) == ["2026-11-30", "2026-12-01", "2026-12-02"]
        assert days["2026-12-01"]["recorded_usd"] == "0.005000"
        assert days["2026-12-01"]["has_usage"] is True
        # a day with no usage is unavailable, not zero
        assert days["2026-11-30"]["recorded_usd"] is None
        assert days["2026-11-30"]["has_usage"] is False
        assert [kind["kind"] for kind in application["kinds"]] == ["model"]
        [resource] = application["resources"]
        assert resource["resource_id"] == "model" and resource["events"] == 3
        # no figure that adds applications together
        assert set(body) == {
            "window",
            "timezone",
            "synced",
            "total_applications",
            "applications",
            "notes",
        }


def test_it_never_names_a_user_or_lists_an_operation(tmp_path: Path) -> None:
    with TestClient(app_at(tmp_path / "ledger.db", upstream_with_usage()), base_url=ORIGIN) as c:
        synced(c)
        login(c, "bob")
        text = c.get(f"/platform/owned/summary?{WINDOW}").text
        for secret in ("alice", "bob", "a1", "a3", "NATIVE", "message", "user_id", 'events":['):
            assert secret not in text, secret
        # not another application's numbers either
        assert "app-two" not in text and "Second app" not in text


@pytest.mark.parametrize("role", ["EDIT", "READ_ONLY"])
def test_an_editor_or_reader_owns_nothing(tmp_path: Path, role: str) -> None:
    upstream = upstream_with_usage()
    upstream.grants[("app-one", "bob", "NATIVE")] = role
    with TestClient(app_at(tmp_path / "ledger.db", upstream), base_url=ORIGIN) as c:
        synced(c)
        login(c, "bob")
        body = c.get(f"/platform/owned/summary?{WINDOW}").json()
        assert body["applications"] == [] and body["total_applications"] == 0
        assert any("Owner role" in note for note in body["notes"])


def test_before_the_first_sync_the_owner_is_told_so_not_shown_zero(tmp_path: Path) -> None:
    with TestClient(app_at(tmp_path / "ledger.db", upstream_with_usage()), base_url=ORIGIN) as c:
        login(c, "bob")
        body = c.get(f"/platform/owned/summary?{WINDOW}").json()
        assert body["synced"] is False
        [application] = body["applications"]
        assert application["totals"]["events"] == 0
        assert application["totals"]["recorded_usd"] is None


def test_it_is_a_get_that_needs_a_login_and_a_sane_window(tmp_path: Path) -> None:
    with TestClient(app_at(tmp_path / "ledger.db", upstream_with_usage()), base_url=ORIGIN) as c:
        assert c.get(f"/platform/owned/summary?{WINDOW}").status_code == 401
        auth = login(c, "bob")
        assert c.post(f"/platform/owned/summary?{WINDOW}", headers=auth).status_code == 405
        for query in (
            "",
            "start=2026-12-03&end=2026-12-01",
            "start=2026-12-01&end=2026-12-01",
            "start=2026-10-01&end=2026-12-01",
            f"{WINDOW}&limit=0",
            f"{WINDOW}&resources_per_application=51",
        ):
            assert c.get(f"/platform/owned/summary?{query}").status_code == 422, query


def test_the_login_a_page_already_holds_is_enough_for_a_read(tmp_path: Path) -> None:
    with TestClient(app_at(tmp_path / "ledger.db", upstream_with_usage()), base_url=ORIGIN) as c:
        synced(c)
        browser_login(c, "bob")
        reply = c.get(f"/platform/owned/summary?{WINDOW}")
        assert reply.status_code == 200
        assert reply.json()["applications"][0]["application_id"] == "app-one"
        browser_login(c, "carol")  # another account in the same browser owns nothing
        assert c.get(f"/platform/owned/summary?{WINDOW}").json()["applications"] == []


def test_the_application_list_now_says_the_callers_own_role(tmp_path: Path) -> None:
    with TestClient(app_at(tmp_path / "ledger.db", upstream_with_usage()), base_url=ORIGIN) as c:
        login(c, "bob")
        [item] = c.get("/platform/applications").json()["applications"]
        assert item["id"] == "app-one" and item["role"] == "OWNER"
        admin = login(c, "alice")
        listed = c.get("/platform/applications?scope=shared", headers=admin).json()
        assert {entry["role"] for entry in listed["applications"]} == {None}


@pytest.mark.parametrize(
    ("value", "role"),
    [
        (1, "OWNER"),
        ("1", "OWNER"),
        (" owner ", "OWNER"),
        ("OWNER", "OWNER"),
        (2, "EDIT"),
        ("READ_ONLY", "READ_ONLY"),
        (3, "READ_ONLY"),
        (0, None),
        (4, None),
        (1.0, None),
        (True, None),
        ("", None),
        ("AUTHOR", None),
        (None, None),
        ([1], None),
    ],
)
def test_only_an_exact_owner_level_counts_as_owner(value: object, role: str | None) -> None:
    assert application_role(value) == role


def test_a_resource_cap_drops_new_resources_but_never_miscounts_listed_ones(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("semoss_cost.platform.MAX_OWNED_RESOURCES", 1)
    upstream = upstream_with_usage()
    other = model_row("a4", "bob", "app-one", 7000) | {"MODEL_ID": "other-model"}
    upstream.model_rows = [
        model_row("a1", "bob", "app-one"),
        other,
        model_row("a2", "bob", "app-one"),
    ]
    with TestClient(app_at(tmp_path / "ledger.db", upstream), base_url=ORIGIN) as c:
        synced(c)
        login(c, "bob")
        [application] = c.get(f"/platform/owned/summary?{WINDOW}").json()["applications"]
        # the application total still covers all three; the listed resource is exact
        assert application["totals"]["events"] == 3
        assert application["totals"]["recorded_usd"] == "0.009000"
        assert application["resources_truncated"] is True
        [resource] = application["resources"]
        assert resource["resource_id"] == "model" and resource["events"] == 2
        assert resource["recorded_usd"] == "0.002000"
