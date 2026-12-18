import sqlite3
from copy import deepcopy
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from semoss_cost.demo import create_demo_app


def test_demo_scope_forecast_and_usage_are_persistent_and_separate(tmp_path: Path) -> None:
    path = tmp_path / "demo.db"
    with TestClient(create_demo_app(database_path=path)) as client:
        assert client.get("/").status_code == 200
        assert client.get("/demo.js").status_code == 200
        assert client.get("/demo.css").status_code == 200
        assert client.get("/connections").status_code == 401
        state = client.get("/demo/state").json()
        assert state["history"]["currencies"][0]["selected_connection_total"] == "181.50"
        assert state["forecast"]["currencies"][0]["baseline_total"] == "388.93"
        assert state["history"]["excluded_record_count"] == 14
        assert state["usage"]["event_count"] == 0
        broad = client.get("/demo/state?scope=all&growth=50").json()
        assert broad["history"]["currencies"][0]["selected_connection_total"] == "1441.50"
        scenario = client.get("/demo/state?growth=50").json()
        assert scenario["forecast"]["currencies"][0]["scenario_total"] == "583.39"
        assert client.post("/demo/persona/alice", json={}).status_code == 200
        assert client.post("/demo/simulate", json={}).status_code == 200
        after = client.get("/demo/state").json()
        assert after["usage"]["currency_totals"] == {"USD": "0.006000"}
        assert after["history"] == state["history"]
        assert after["forecast"] == state["forecast"]
    with TestClient(create_demo_app(database_path=path)) as client:
        assert client.get("/demo/state").json()["usage"]["event_count"] == 1
        assert client.get("/demo/state?scope=invalid").status_code == 422
        assert (
            client.post(
                "/demo/simulate", json={}, headers={"Origin": "https://unrelated.example"}
            ).status_code
            == 403
        )


def test_demo_recent_events_list_the_newest_simulated_request_first(tmp_path: Path) -> None:
    """Every simulated event shares one fixed timestamp, so ties must favour the latest."""
    with TestClient(create_demo_app(database_path=tmp_path / "demo.db")) as client:
        assert client.post("/demo/persona/alice", json={}).status_code == 200
        created = [
            client.post("/demo/simulate", json={}).json()["event"]["event_id"] for _ in range(8)
        ]
        recent = client.get("/demo/state").json()["usage"]["recent_events"]
        assert [item["event"]["event_id"] for item in recent] == created[::-1]
        assert recent[0]["event"]["occurred_at"] == recent[-1]["event"]["occurred_at"]


def test_demo_refuses_existing_non_demo_database(tmp_path: Path) -> None:
    path = tmp_path / "production.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE existing_data (value TEXT)")
    with pytest.raises(ValueError, match="non-demo"):
        with TestClient(create_demo_app(database_path=path)):
            pass


def test_demo_never_loads_native_source_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SEMOSS_COST_SEMOSS_URL", "invalid-source-url")
    monkeypatch.setenv("SEMOSS_COST_SEMOSS_COOKIE", "invalid-test-cookie")
    monkeypatch.setenv("SEMOSS_COST_SEMOSS_TIMEZONE", "invalid-timezone")
    with TestClient(create_demo_app(database_path=tmp_path / "isolated.db")) as client:
        assert client.get("/demo/state").status_code == 200
        assert client.get("/semoss/sources").status_code == 401


def test_demo_personal_sessions_and_application_ownership(tmp_path: Path) -> None:
    path = tmp_path / "personal-demo.db"
    with TestClient(create_demo_app(database_path=path)) as client:
        assert client.post("/demo/simulate", json={}).status_code == 401
        response = client.post("/demo/persona/bob", json={})
        assert response.status_code == 200
        assert "httponly" in response.headers["set-cookie"].lower()
        assert "samesite=strict" in response.headers["set-cookie"].lower()
        assert (
            client.post(
                "/demo/simulate",
                json={"application_id": "playground", "activity": "application_use"},
            ).status_code
            == 200
        )
        params = {"start": "2026-12-15", "end": "2026-12-16"}
        endpoint = "/me/deployments/synthetic-demo/estimates"
        bob = client.get(endpoint, params=params).json()
        assert bob["person_id"] == "bob"
        assert bob["my_usage"]["currency_totals"] == {"USD": "0.006000"}
        assert bob["owned_applications"]["assistant"]["event_count"] == 0
        client.post("/demo/persona/alice", json={})
        alice = client.get(endpoint, params=params).json()
        assert alice["my_usage"]["event_count"] == 0
        assert alice["owned_applications"]["playground"]["currency_totals"] == {"USD": "0.006000"}
        assert (
            client.post(
                "/demo/simulate",
                json={"actor_id": "bob"},
            ).status_code
            == 422
        )
        assert client.post("/demo/persona/unknown", json={}).status_code == 422
        assert (
            client.post(
                "/demo/persona/bob",
                json={},
                headers={"Origin": "https://unrelated.example"},
            ).status_code
            == 403
        )


def test_demo_pricing_admin_preview_and_persistent_rates(tmp_path: Path) -> None:
    path = tmp_path / "pricing-demo.db"
    with TestClient(create_demo_app(database_path=path)) as client:
        assert client.get("/pricing").status_code == 200
        assert client.get("/pricing.js").status_code == 200
        assert client.get("/shared.js").status_code == 200
        original = client.get("/demo/pricing").json()
        definition = deepcopy(original["definition"])
        client.post("/demo/persona/bob", json={})
        first = client.post("/demo/simulate", json={}).json()
        definition["hosting"] = {
            "provider": "local",
            "location": "Synthetic rack",
            "cpu_cores": 32,
            "memory_gib": 128,
            "gpu_count": 2,
            "monthly_operating_cost": "200",
            "monthly_hardware_amortization": "100",
        }
        definition["model_rates"][0]["input_per_million"] = "6.00"
        definition["change_note"] = "Local test"
        endpoint = "/demo/pricing?expected_version=1"
        assert client.put(endpoint, json=definition).status_code == 401
        assert (
            client.post(
                "/demo/pricing/session",
                headers={"Origin": "https://unrelated.example"},
            ).status_code
            == 403
        )
        session = client.post("/demo/pricing/session")
        assert "httponly" in session.headers["set-cookie"].lower()
        assert (
            client.put(
                endpoint,
                json=definition,
                headers={"Origin": "https://unrelated.example"},
            ).status_code
            == 403
        )
        preview = client.post("/demo/pricing/preview", json=definition).json()
        assert preview["monthly_infrastructure_budget"] == "300"
        assert preview["sample_estimates"] == {"Synthetic text model": "0.009000"}
        assert client.get("/demo/pricing").json() == original
        saved = client.put(endpoint, json=definition)
        assert saved.status_code == 200
        assert saved.json()["version"] == 2
        assert client.put(endpoint, json=definition).status_code == 409
        assert (
            client.put(
                "/demo/pricing?expected_version=2",
                json={**definition, "connection_id": "other"},
            ).status_code
            == 422
        )
        second = client.post("/demo/simulate", json={}).json()
        assert second["estimated_cost"] == "0.009000"
        state = client.get("/demo/state").json()
        assert state["pricing"]["version"] == 2
        assert state["usage"]["currency_totals"] == {"USD": "0.015000"}
        assert first in state["usage"]["recent_events"]
        assert client.post("/demo/simulate", json={"model": "missing"}).status_code == 422
        assert client.put("/pricing/profiles/anything", json=definition).status_code == 401
        client.delete("/demo/pricing/session")
        assert client.put("/demo/pricing?expected_version=2", json=definition).status_code == 401
    with TestClient(create_demo_app(database_path=path)) as client:
        assert client.get("/demo/pricing").json()["version"] == 2
        client.post("/demo/persona/alice", json={})
        assert client.post("/demo/simulate", json={}).json()["estimated_cost"] == "0.009000"
