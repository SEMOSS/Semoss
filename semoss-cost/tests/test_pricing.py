from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from semoss_cost.api import create_app
from semoss_cost.people import PersonalAccess
from semoss_cost.pricing import PricingProfile

OPERATOR = "synthetic-pricing-operator-test-token-only"
READER = "synthetic-pricing-personal-test-token-only"


def profile(provider: str = "local") -> dict[str, object]:
    hosting = (
        {
            "provider": "local",
            "location": "Local rack",
            "cpu_cores": 16,
            "memory_gib": 64,
            "gpu_count": 1,
            "monthly_operating_cost": "120.00",
            "monthly_hardware_amortization": "80.00",
        }
        if provider == "local"
        else {
            "provider": provider,
            "scope_id": "synthetic-scope",
            "region": "synthetic-region",
            "billing_export": "approved-export-reference",
        }
    )
    return {
        "name": "Local SEMOSS",
        "connection_id": "fixture",
        "currency": "USD",
        "hosting": hosting,
        "change_note": "Initial synthetic rates",
        "model_rates": [
            {"model": "text-model", "input_per_million": "3.00", "output_per_million": "15.00"}
        ],
    }


def usage(**overrides: object) -> dict[str, object]:
    return {
        "event_id": "one",
        "connection_id": "fixture",
        "profile_id": "primary",
        "occurred_at": "2026-12-15T12:00:00Z",
        "model": "text-model",
        "input_tokens": 1000,
        "output_tokens": 200,
        **overrides,
    }


def client_at(path: Path) -> TestClient:
    return TestClient(
        create_app(
            database_path=path,
            api_token=OPERATOR,
            personal_tokens={
                READER: PersonalAccess(person_id="alice", deployment_ids=["demo"]),
            },
        ),
        headers={"Authorization": f"Bearer {OPERATOR}"},
    )


@pytest.fixture
def client(tmp_path: Path) -> Iterator[TestClient]:
    with client_at(tmp_path / "pricing.db") as instance:
        instance.put("/connections/fixture", json={"name": "Fixture", "provider": "fixture"})
        yield instance


@pytest.mark.parametrize("provider", ["local", "aws", "azure", "gcp"])
def test_provider_configuration_round_trip(client: TestClient, provider: str) -> None:
    definition = profile(provider)
    response = client.put("/pricing/profiles/primary", json=definition)
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["version"] == 1
    assert result["definition"] == definition
    assert result["connection_status"] == "configuration_only"
    assert client.get("/pricing/profiles/primary").json() == result
    assert client.get("/pricing/profiles").json()[0]["id"] == "primary"


@pytest.mark.parametrize(
    "invalid",
    [
        {"hosting": {"provider": "aws", "region": "us-east-1"}},
        {
            "hosting": {
                "provider": "local",
                "location": "rack",
                "cpu_cores": 0,
                "memory_gib": 64,
                "gpu_count": 0,
                "monthly_operating_cost": "10",
            }
        },
        {
            "model_rates": [
                {"model": "text-model", "input_per_million": -1, "output_per_million": "15"}
            ]
        },
        {"model_rates": []},
        {"currency": "usd"},
    ],
)
def test_invalid_profile_is_rejected(invalid: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        PricingProfile.model_validate({**profile(), **invalid})


def test_duplicate_model_rates_are_rejected() -> None:
    definition = profile()
    definition["model_rates"] = definition["model_rates"] * 2
    with pytest.raises(ValidationError):
        PricingProfile.model_validate(definition)


def test_price_versions_preserve_historical_requests_and_retry_identity(client: TestClient) -> None:
    definition = profile()
    assert client.put("/pricing/profiles/primary", json=definition).status_code == 200
    first = client.post("/usage/priced", json=usage())
    assert first.status_code == 200, first.text
    assert first.json()["estimated_cost"] == "0.006000"
    assert first.json()["pricing_reference"] == {"profile_id": "primary", "version": 1}
    definition["model_rates"][0]["input_per_million"] = "6.00"
    definition["change_note"] = "Updated negotiated rate"
    update = client.put("/pricing/profiles/primary?expected_version=1", json=definition)
    assert update.json()["version"] == 2
    assert (
        client.put("/pricing/profiles/primary?expected_version=1", json=definition).status_code
        == 409
    )
    assert (
        client.put("/pricing/profiles/primary?expected_version=2", json=definition).json()[
            "version"
        ]
        == 2
    )
    assert client.post("/usage/priced", json=usage()).json() == first.json()
    next_event = client.post("/usage/priced", json=usage(event_id="two"))
    assert next_event.json()["estimated_cost"] == "0.009000"
    assert next_event.json()["pricing_reference"]["version"] == 2
    historical = client.post("/usage/priced", json=usage(event_id="backfill", profile_version=1))
    assert historical.json()["estimated_cost"] == "0.006000"
    assert client.post("/usage/priced", json=usage(input_tokens=1)).status_code == 409
    assert client.post("/usage/priced", json=usage(profile_version=2)).status_code == 409
    assert client.get("/pricing/profiles/primary?version=1").json()["definition"][
        "change_note"
    ] == ("Initial synthetic rates")


def test_missing_rates_and_connection_mismatches_are_explicit(client: TestClient) -> None:
    assert client.post("/usage/priced", json=usage()).status_code == 404
    client.put("/pricing/profiles/primary", json=profile())
    assert client.post("/usage/priced", json=usage(model="unknown")).status_code == 422
    assert client.post("/usage/priced", json=usage(profile_version=9)).status_code == 404
    assert client.post("/usage/priced", json=usage(input_rate_per_million="0")).status_code == 422
    client.put("/connections/other", json={"name": "Other", "provider": "fixture"})
    assert client.post("/usage/priced", json=usage(connection_id="other")).status_code == 422
    assert (
        client.put(
            "/pricing/profiles/primary?expected_version=1",
            json={**profile(), "connection_id": "other"},
        ).status_code
        == 409
    )
    assert (
        client.put(
            "/pricing/profiles/new",
            json={**profile(), "connection_id": "missing"},
        ).status_code
        == 404
    )


def test_personal_tokens_cannot_manage_prices(client: TestClient) -> None:
    headers = {"Authorization": f"Bearer {READER}"}
    assert (
        client.put("/pricing/profiles/primary", json=profile(), headers=headers).status_code == 401
    )
    assert client.get("/pricing/profiles", headers=headers).status_code == 401
    assert client.post("/usage/priced", json=usage(), headers=headers).status_code == 401


def test_profiles_and_rate_snapshots_survive_restart(tmp_path: Path) -> None:
    path = tmp_path / "persist.db"
    with client_at(path) as client:
        client.put("/connections/fixture", json={"name": "Fixture", "provider": "fixture"})
        client.put("/pricing/profiles/primary", json=profile())
        first = client.post("/usage/priced", json=usage()).json()
    with client_at(path) as client:
        assert client.get("/pricing/profiles/primary").json()["version"] == 1
        assert client.post("/usage/priced", json=usage()).json() == first


def test_preview_is_nonpersistent_and_does_not_invent_cloud_costs(client: TestClient) -> None:
    for provider, budget in (("local", "200.00"), ("aws", None)):
        response = client.post("/pricing/preview", json=profile(provider))
        assert response.status_code == 200
        assert response.json()["monthly_infrastructure_budget"] == budget
        assert response.json()["sample_estimates"] == {"text-model": "0.006000"}
        assert client.get("/pricing/profiles").json() == []


def test_currency_changes_and_explicit_zero_rates_do_not_reprice_history(
    client: TestClient,
) -> None:
    definition = profile()
    client.put("/pricing/profiles/primary", json=definition)
    first = client.post("/usage/priced", json=usage()).json()
    definition["currency"] = "EUR"
    definition["model_rates"] = [
        {"model": "text-model", "input_per_million": "0", "output_per_million": "0"},
    ]
    client.put("/pricing/profiles/primary?expected_version=1", json=definition)
    second = client.post("/usage/priced", json=usage(event_id="free")).json()
    assert second["event"]["currency"] == "EUR"
    assert second["estimated_cost"] == "0.000000"
    assert client.post("/usage/priced", json=usage()).json() == first
    legacy = {
        **usage(event_id="legacy"),
        "input_rate_per_million": "3.00",
        "output_rate_per_million": "15.00",
        "currency": "USD",
    }
    legacy.pop("profile_id")
    assert client.post("/usage", json=legacy).status_code == 200
    assert client.post("/usage/priced", json=usage(event_id="legacy")).status_code == 409
    assert client.post("/usage", json=first["event"]).status_code == 409
