from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from semoss_cost import platform_demo
from semoss_cost.cloud import CloudDayLine
from semoss_cost.platform_demo import (
    APPLICATIONS,
    PROFILES,
    DemoCloud,
    DemoSemoss,
    create_demo_platform_app,
    model_rows,
    prime,
    query_rows,
)
from semoss_cost.semoss_usage import SyncWindow

PORT = 8768
ORIGIN = f"http://127.0.0.1:{PORT}"
NOW = datetime(2026, 12, 23, 12, tzinfo=UTC)
WINDOW = {"start": "2026-11-23", "end": "2026-12-21"}  # 28 closed days


def signed_in(client: TestClient, name: str = "alice") -> dict[str, str]:
    client.cookies.set("monolith", name, domain="127.0.0.1", path="/")
    response = client.get("/platform/session")
    assert response.status_code == 200, response.text
    assert "set-cookie" not in response.headers
    return {"X-Cost-CSRF": response.json()["csrf"], "Origin": ORIGIN}


def demo(tmp_path: Path) -> TestClient:
    return TestClient(
        create_demo_platform_app(tmp_path / "demo.db", now=lambda: NOW, port=PORT),
        base_url=ORIGIN,
    )


def test_all_three_clouds_come_through_the_real_routes_and_stay_separate(tmp_path: Path) -> None:
    with demo(tmp_path) as client:
        admin = signed_in(client)
        assert client.get("/platform/cloud").json() == [
            {"id": "aws", "label": "AWS"},
            {"id": "azure", "label": "Azure"},
            {"id": "gcp", "label": "GCP"},
        ]
        synced = client.post("/platform/cloud/sync", json={"window": WINDOW}, headers=admin)
        assert synced.status_code == 200, synced.text
        results = synced.json()["results"]
        assert set(results) == {"aws", "azure", "gcp"}
        assert all(result["complete"] for result in results.values())
        # the one deliberately unpriced AWS resource shows as unpriced, never as zero
        assert results["aws"]["unpriced_lines"] == 28
        assert results["azure"]["unpriced_lines"] == results["gcp"]["unpriced_lines"] == 0

        estimates = client.post("/platform/cloud/estimates", json=WINDOW, headers=admin).json()
        assert {total["cloud"] for total in estimates["totals"]} == {"aws", "azure", "gcp"}
        assert "grand_total" not in estimates and "total_usd" not in estimates
        bedrock = next(t for t in estimates["totals"] if t["service"] == "bedrock")
        assert bedrock["unpriced_lines"] == 28 and Decimal(bedrock["known_usd"]) > 0
        assert any("not an invoice" in note for note in estimates["notes"])

        for cloud, label in (("aws", "AWS"), ("azure", "Azure"), ("gcp", "GCP")):
            status = client.get(f"/platform/cloud/{cloud}/status").json()
            assert status["enabled"] is True and status["label"] == label
            assert "Synthetic demo data" in " ".join(status["details"])
            assert "Synthetic demo data" in status["last_result"]["notes"][0]
            assert status["days_covered"] == ["2026-11-23", "2026-12-20"]


def test_the_forecast_and_the_pools_treat_synthetic_lines_like_real_ones(tmp_path: Path) -> None:
    with demo(tmp_path) as client:
        admin = signed_in(client)
        client.post("/platform/cloud/sync", json={"window": WINDOW}, headers=admin)
        forecast = client.post(
            "/platform/forecast/series", json={"horizon_days": 7}, headers=admin
        ).json()
        series = {item["id"]: item for item in forecast["series"]}
        assert {"aws:ec2", "azure:vm", "gcp:compute"} <= set(series)
        assert series["azure:vm"]["basis"] == "azure_usage_estimate"
        assert series["gcp:compute"]["basis"] == "gcp_usage_estimate"
        # Bedrock has an unpriced line every day. Its priced part is forecast and is said to be
        # only that, so the unpriced lines are neither invented nor allowed to hide the service
        bedrock = series["aws:bedrock"]
        assert bedrock["forecast"]["status"] == "available"
        assert bedrock["forecast"]["priced_part_only"] is True
        assert bedrock["label"].endswith("(priced part only)")
        assert "floor" in " ".join(bedrock["forecast"]["notes"])
        assert "without a list price" in bedrock["basis_text"]
        assert series["aws:ec2"]["forecast"]["status"] == "available"
        assert series["aws:ec2"]["forecast"]["priced_part_only"] is False
        assert "priced part only" not in series["aws:ec2"]["label"]


def test_only_an_administrator_may_read_or_sync_the_clouds(tmp_path: Path) -> None:
    with demo(tmp_path) as client:
        reader = signed_in(client, "bob")
        assert client.get("/platform/cloud").status_code == 403
        assert (
            client.post("/platform/cloud/sync", json={"window": WINDOW}, headers=reader).status_code
            == 403
        )
    with demo(tmp_path) as client:
        # an unknown person is not signed in, whatever cookie they hold
        client.cookies.set("monolith", "mallory", domain="127.0.0.1", path="/")
        assert client.get("/platform/session").status_code >= 400


def test_the_demo_stands_in_for_the_semoss_sign_in_page(tmp_path: Path) -> None:
    with demo(tmp_path) as client:
        assert client.get("/platform/session").status_code == 401
        assert client.get("/platform/signin").json()["login_url"].endswith("/demo/signin")
        page = client.get("/demo/signin")
        assert page.status_code == 200 and "alice" in page.text and "bob" in page.text
        assert client.get("/demo/signin?user=mallory").status_code == 404
        chosen = client.get("/demo/signin?user=bob", follow_redirects=False)
        assert (chosen.status_code, chosen.headers["location"]) == (303, "/")
        assert "httponly" in chosen.headers["set-cookie"].lower()
        assert client.get("/platform/session").json()["identity"]["user_id"] == "bob"


def test_a_person_sees_only_the_applications_they_can_open() -> None:
    upstream = httpx.Client(transport=httpx.MockTransport(DemoSemoss()))
    listed = {}
    for name in ("alice", "bob", "carol"):
        path = (
            "/api/auth/admin/project/getProjects"
            if name == "alice"
            else ("/api/auth/project/getProjects")
        )
        reply = upstream.get(
            f"https://semoss.example/Monolith{path}", headers={"cookie": f"monolith={name}"}
        )
        listed[name] = {item["project_id"] for item in reply.json()}
    assert listed["alice"] == set(APPLICATIONS)
    assert listed["bob"] == {"app-support", "app-research"}
    assert listed["carol"] == {"app-research", "app-claims"}


def test_generated_usage_is_repeatable_and_inside_the_days_asked_for() -> None:
    first = model_rows(date(2026, 12, 1), date(2026, 12, 3))
    assert first == model_rows(date(2026, 12, 1), date(2026, 12, 3))
    assert {str(row["TIME"])[:10] for row in first} == {"2026-12-01", "2026-12-02", "2026-12-03"}
    assert len({row["MESSAGE_ID"] for row in first}) == len(first)
    # a weekday has more calls than a weekend day
    weekday = len(model_rows(date(2026, 12, 2), date(2026, 12, 2)))
    weekend = len(model_rows(date(2026, 12, 5), date(2026, 12, 5)))
    assert weekday > weekend
    queries = query_rows(date(2026, 12, 1), date(2026, 12, 3))
    assert queries and all("2026-12-01" <= str(row[4])[:10] < "2026-12-03" for row in queries)


def test_a_call_the_demo_does_not_know_is_refused_not_invented() -> None:
    client = httpx.Client(transport=httpx.MockTransport(DemoSemoss()))
    reply = client.post(
        "https://semoss.example/Monolith/api/engine/runPixel",
        data={"expression": "SomethingElse();"},
        headers={"cookie": "monolith=alice"},
    )
    assert reply.status_code == 400


def test_a_synthetic_cloud_is_repeatable_and_its_arithmetic_holds() -> None:
    window = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 8))
    for cloud in PROFILES:
        provider = DemoCloud(cloud, lambda: NOW)
        first, second = provider.sync(window, lambda: NOW), provider.sync(window, lambda: NOW)
        assert first.lines == second.lines and first.complete
        assert {line.cloud for line in first.lines} == {cloud}
        assert provider.enabled and provider.line_type is CloudDayLine
        assert provider.status()["details"] == [platform_demo.SYNTHETIC]
        for line in first.lines:
            if line.unit_usd is None:
                assert line.amount_usd is None and line.note is not None
            else:
                assert line.amount_usd is not None
                assert abs(line.amount_usd - line.quantity * line.unit_usd) < Decimal("0.000001")
    assert DemoCloud("gcp").service_notes(["compute", "disk"]) == [
        "Compute Engine instances include GKE nodes."
    ]
    assert DemoCloud("gcp").service_notes(["disk"]) == []


def test_prime_loads_every_source_and_the_demo_page_serves(tmp_path: Path) -> None:
    app = create_demo_platform_app(tmp_path / "demo.db", now=lambda: datetime.now(UTC), port=PORT)
    counts = prime(app, PORT, 3)
    assert counts["model"] > 0 and counts["database"] > 0 and counts["cloud lines"] > 0
    today = datetime.now(UTC).date()
    window = {"start": (today - timedelta(days=3)).isoformat(), "end": today.isoformat()}
    with TestClient(app, base_url=ORIGIN) as client:
        assert client.get("/").status_code == 200
        admin = signed_in(client)
        saved = client.get("/platform/controls").json()
        assert saved["version"] == 1
        assert [(r["resource_id"], r["unit"]) for r in saved["definition"]["rates"]] == [
            ("demo-warehouse", "query_second")
        ]
        usage = client.post(
            "/platform/usage?scope=shared", json={"window": window}, headers=admin
        ).json()
        # every generated database query is priced by the saved rate: none is left unavailable
        assert usage["totals"]["unpriced_events"] == 0
        assert Decimal(usage["totals"]["estimated_usd"]) > 0


def test_the_demo_has_owners_who_each_see_only_their_own_application(tmp_path: Path) -> None:
    app = create_demo_platform_app(tmp_path / "demo.db", now=lambda: datetime.now(UTC), port=PORT)
    prime(app, PORT, 3)
    today = datetime.now(UTC).date()
    query = f"start={(today - timedelta(days=3)).isoformat()}&end={today.isoformat()}"
    seen = {}
    with TestClient(app, base_url=ORIGIN) as client:
        for name in ("alice", "bob", "carol"):
            signed_in(client, name)
            reply = client.get(f"/platform/owned/summary?{query}")
            assert reply.status_code == 200, reply.text
            seen[name] = [item["label"] for item in reply.json()["applications"]]
    # an administrator owns nothing unless they are granted Owner; reading all is a separate view
    assert seen == {
        "alice": [],
        "bob": ["Support assistant"],
        "carol": ["Research workbench"],
    }


def test_priming_a_database_that_already_has_rates_keeps_them(tmp_path: Path) -> None:
    app = create_demo_platform_app(tmp_path / "demo.db", now=lambda: datetime.now(UTC), port=PORT)
    prime(app, PORT, 2)
    prime(app, PORT, 2)  # a second run must not fail on a stale version or save the rates again
    with TestClient(app, base_url=ORIGIN) as client:
        signed_in(client)
        assert client.get("/platform/controls").json()["version"] == 1


def test_the_launcher_listens_on_loopback_only_and_checks_its_arguments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    served: dict[str, object] = {}
    monkeypatch.setattr(platform_demo.uvicorn, "run", lambda app, **kwargs: served.update(kwargs))
    platform_demo.main(["--no-prime", "--database", str(tmp_path / "d.db"), "--port", "8769"])
    assert served["host"] == "127.0.0.1" and served["port"] == 8769
    assert "/demo/signin" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        platform_demo.main(["--days", "0"])
    primed = datetime.now(UTC).date() - timedelta(days=1)
    assert primed < datetime.now(UTC).date()
    platform_demo.main(["--days", "2", "--database", str(tmp_path / "e.db"), "--port", "8769"])
    assert "Loaded synthetic data" in capsys.readouterr().out
