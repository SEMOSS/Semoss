import json
import sqlite3
from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from semoss_cost.api import create_app
from semoss_cost.people import PersonalAccess

TOKEN = "fixture-only-test-token-not-a-real-secret"
HEADERS = {"Authorization": f"Bearer {TOKEN}"}


def make_client(
    path: Path,
    personal_tokens: dict[str, PersonalAccess] | None = None,
) -> TestClient:
    return TestClient(
        create_app(database_path=path, api_token=TOKEN, personal_tokens=personal_tokens),
        headers=HEADERS,
    )


@pytest.fixture
def client(tmp_path: Path) -> Iterator[TestClient]:
    with make_client(tmp_path / "cost.db") as instance:
        yield instance


def configure(client: TestClient) -> None:
    response = client.put("/connections/local", json={"name": "Fixture", "provider": "fixture"})
    assert response.status_code == 200, response.text
    response = client.put(
        "/deployments/semoss",
        json={
            "name": "SEMOSS",
            "connection_ids": ["local"],
            "components": [
                {
                    "id": "app",
                    "name": "Application",
                    "resources": [{"connection_id": "local", "resource_id": "vm-1"}],
                }
            ],
        },
    )
    assert response.status_code == 200, response.text


def line(record_id: str = "one", **changes: object) -> dict[str, object]:
    return {
        "record_id": record_id,
        "billing_date": "2026-12-01",
        "service": "compute",
        "resource_id": "vm-1",
        "amount": "10.25",
        "currency": "USD",
        **changes,
    }


def import_lines(client: TestClient, records: list[dict[str, object]]) -> dict[str, object]:
    response = client.post("/connections/local/imports", json={"records": records})
    assert response.status_code == 200, response.text
    return dict(response.json())


def costs(client: TestClient) -> dict[str, object]:
    response = client.get(
        "/deployments/semoss/costs", params={"start": "2026-12-01", "end": "2026-12-02"}
    )
    assert response.status_code == 200, response.text
    return dict(response.json())


@pytest.mark.parametrize("authorization", [None, "Bearer wrong", "Basic invalid"])
def test_authentication_required(client: TestClient, authorization: str | None) -> None:
    client.headers.clear()
    headers = {} if authorization is None else {"Authorization": authorization}
    assert client.get("/connections", headers=headers).status_code == 401
    assert client.get("/health").status_code == 200


def test_unsupported_provider_is_not_a_fake_working_connection(client: TestClient) -> None:
    response = client.put("/connections/aws", json={"name": "AWS", "provider": "aws"})
    assert response.status_code == 422
    assert client.get("/connections").json() == []


def test_exact_currency_separated_totals_and_unmatched_costs(client: TestClient) -> None:
    configure(client)
    import_lines(
        client,
        [
            line(),
            line("credit", amount="-0.25"),
            line("shared", amount="2.50", resource_id=None),
            line("euro", currency="EUR", amount="3.00"),
            line("outside", billing_date="2026-12-02", amount="1000"),
        ],
    )
    result = costs(client)
    assert result["currencies"] == [
        {
            "currency": "EUR",
            "selected_connection_total": "3.00",
            "attributed_total": "3.00",
            "unmatched_connection_cost": "0",
            "components": {"app": "3.00"},
        },
        {
            "currency": "USD",
            "selected_connection_total": "12.50",
            "attributed_total": "10.00",
            "unmatched_connection_cost": "2.50",
            "components": {"app": "10.00"},
        },
    ]
    assert result["record_count"] == 4
    assert result["unmatched_record_count"] == 1
    assert result["source_completeness"] == "unknown"
    assert result["sources"][0]["last_import_at"] is not None


def test_idempotent_import_correction_and_deletion(client: TestClient) -> None:
    configure(client)
    assert import_lines(client, [line()])["inserted"] == 1
    assert import_lines(client, [line()])["unchanged"] == 1
    assert import_lines(client, [line(amount="4.00")])["updated"] == 1
    assert costs(client)["currencies"][0]["attributed_total"] == "4.00"
    response = client.post("/connections/local/imports", json={"deleted_record_ids": ["one"]})
    assert response.json()["deleted"] == 1
    assert costs(client)["record_count"] == 0
    assert costs(client)["currencies"] == []


def test_invalid_batch_has_no_partial_writes(client: TestClient) -> None:
    configure(client)
    response = client.post(
        "/connections/local/imports", json={"records": [line(), line("bad", amount="NaN")]}
    )
    assert response.status_code == 422
    assert costs(client)["record_count"] == 0


def test_unknown_deletions_fail_atomically(client: TestClient) -> None:
    configure(client)
    response = client.post(
        "/connections/local/imports",
        json={"records": [line()], "deleted_record_ids": ["nonexistent"]},
    )
    assert response.status_code == 409
    assert costs(client)["record_count"] == 0


def test_deletion_retry_is_idempotent_and_record_can_be_restored(client: TestClient) -> None:
    configure(client)
    import_lines(client, [line()])
    deletion = {"deleted_record_ids": ["one"]}
    assert client.post("/connections/local/imports", json=deletion).json()["deleted"] == 1
    retry = client.post("/connections/local/imports", json=deletion)
    assert retry.status_code == 200
    assert retry.json()["deleted"] == 0
    assert retry.json()["unchanged"] == 1
    assert import_lines(client, [line(amount="7.00")])["inserted"] == 1
    assert client.post("/connections/local/imports", json=deletion).json()["deleted"] == 1


def test_connection_scoping_and_record_identity(client: TestClient) -> None:
    configure(client)
    import_lines(client, [line()])
    client.put("/connections/other", json={"name": "Other", "provider": "fixture"})
    response = client.post("/connections/other/imports", json={"records": [line(amount="999")]})
    assert response.status_code == 200
    assert costs(client)["currencies"][0]["selected_connection_total"] == "10.25"


def test_missing_entities_and_invalid_ranges(client: TestClient) -> None:
    assert client.get("/deployments/missing").status_code == 404
    assert client.post("/connections/missing/imports", json={"records": []}).status_code == 404
    assert (
        client.put(
            "/deployments/test",
            json={"name": "test", "connection_ids": ["missing"], "components": []},
        ).status_code
        == 404
    )
    configure(client)
    assert (
        client.get(
            "/deployments/semoss/costs", params={"start": "2026-12-02", "end": "2026-12-01"}
        ).status_code
        == 422
    )
    assert (
        client.put("/connections/bad%20id", json={"name": "Bad", "provider": "fixture"}).status_code
        == 422
    )


def test_manifest_versions_and_database_survive_restart(tmp_path: Path) -> None:
    path = tmp_path / "cost.db"
    with make_client(path) as client:
        configure(client)
        import_lines(client, [line()])
        manifest = client.get("/deployments/semoss").json()
        assert manifest["version"] == 1
        assert client.put("/deployments/semoss", json=manifest["definition"]).json()["version"] == 1
        definition = manifest["definition"]
        definition["components"][0]["resources"] = []
        assert client.put("/deployments/semoss", json=definition).json()["version"] == 2
    with make_client(path) as client:
        result = costs(client)
        assert result["manifest_version"] == 2
        assert result["currencies"][0]["unmatched_connection_cost"] == "10.25"
        assert client.get("/connections").json()[0]["id"] == "local"


def test_storage_failure_rolls_back_and_returns_explicit_error(tmp_path: Path) -> None:
    path = tmp_path / "cost.db"
    with make_client(path) as client:
        configure(client)
        with sqlite3.connect(path) as db:
            db.execute(
                """CREATE TRIGGER fail_second BEFORE INSERT ON billing_records
                   WHEN NEW.record_id = 'two'
                   BEGIN SELECT RAISE(ABORT, 'synthetic storage failure'); END"""
            )
        response = client.post(
            "/connections/local/imports", json={"records": [line(), line("two")]}
        )
        assert response.status_code == 503
        assert "synthetic storage failure" not in response.text
        assert costs(client)["record_count"] == 0
        assert costs(client)["sources"][0]["last_import_at"] is None


def test_missing_token_fails_startup(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("SEMOSS_COST_API_TOKEN", raising=False)
    with pytest.raises(ValueError, match="SEMOSS_COST_API_TOKEN"):
        create_app(database_path=tmp_path / "cost.db")


def tagged_manifest() -> dict[str, object]:
    return {
        "name": "Tagged SEMOSS",
        "connection_ids": ["local"],
        "required_tags": {"application": "semoss", "environment": "production"},
        "components": [
            {
                "id": "app",
                "name": "Application",
                "resources": [{"connection_id": "local", "resource_id": "vm-1"}],
                "tag_selectors": [{"connection_id": "local", "tags": {"component": "application"}}],
            },
            {
                "id": "models",
                "name": "Inference",
                "tag_selectors": [{"connection_id": "local", "tags": {"component": "inference"}}],
            },
        ],
    }


def tagged_lines() -> list[dict[str, object]]:
    scope = {"application": "semoss", "environment": "production"}
    return [
        line("app", tags={**scope, "component": "application"}, amount="10.00"),
        line("model", tags={**scope, "component": "inference"}, resource_id=None, amount="2.50"),
        line("credit", tags={**scope, "component": "application"}, amount="-0.50"),
        line("shared", tags=scope, resource_id=None, amount="1.25"),
        line("other", tags={**scope, "application": "other"}, amount="900"),
        line("missing-tag", tags={"application": "semoss"}, amount="800"),
        line("untagged", amount="700", currency="EUR"),
        line("wrong-case", tags={**scope, "application": "SEMOSS"}, amount="600"),
        line("spaces", tags={**scope, "application": "semoss "}, amount="500"),
    ]


def test_tag_scope_filters_totals_and_preview_does_not_save(client: TestClient) -> None:
    configure(client)
    import_lines(client, tagged_lines())
    definition = tagged_manifest()
    params = {"start": "2026-12-01", "end": "2026-12-02"}
    response = client.post("/deployments/preview", params=params, json=definition)
    assert response.status_code == 200, response.text
    preview = response.json()
    assert preview["total_records"] == 9
    assert preview["included_record_count"] == 4
    assert preview["excluded_record_count"] == 5
    assert preview["ambiguous_record_count"] == 0
    statuses = {item["record"]["record_id"]: item["status"] for item in preview["records"]}
    assert statuses == {
        "app": "attributed",
        "model": "attributed",
        "credit": "attributed",
        "shared": "unmatched",
        "other": "excluded",
        "missing-tag": "excluded",
        "untagged": "excluded",
        "wrong-case": "excluded",
        "spaces": "excluded",
    }
    assert client.get("/deployments/semoss").json()["version"] == 1
    assert client.put("/deployments/semoss", json=definition).status_code == 200
    result = costs(client)
    assert result["record_count"] == 4
    assert result["excluded_record_count"] == 5
    assert result["unmatched_record_count"] == 1
    assert result["provisional_record_count"] == 4
    assert result["required_tags"] == definition["required_tags"]
    assert result["currencies"] == [
        {
            "currency": "USD",
            "selected_connection_total": "13.25",
            "attributed_total": "12.00",
            "unmatched_connection_cost": "1.25",
            "components": {"app": "9.50", "models": "2.50"},
        }
    ]
    page = client.post(
        "/deployments/preview", params={**params, "limit": 2, "offset": 2}, json=definition
    ).json()
    assert page["total_records"] == 9
    assert page["records"] == preview["records"][2:4]


def test_overlapping_tag_and_id_matches_are_not_double_counted(client: TestClient) -> None:
    configure(client)
    definition = tagged_manifest()
    client.put("/deployments/semoss", json=definition)
    # The explicit app resource and inference tag match different components.
    import_lines(
        client,
        [
            line(
                tags={
                    "application": "semoss",
                    "environment": "production",
                    "component": "inference",
                },
                amount="7.00",
            )
        ],
    )
    result = costs(client)
    assert result["ambiguous_record_count"] == 1
    assert result["unmatched_record_count"] == 1
    assert result["currencies"][0]["selected_connection_total"] == "7.00"
    assert result["currencies"][0]["attributed_total"] == "0"
    assert result["currencies"][0]["unmatched_connection_cost"] == "7.00"
    preview = client.post(
        "/deployments/preview",
        params={"start": "2026-12-01", "end": "2026-12-02"},
        json=definition,
    ).json()
    assert preview["records"][0]["status"] == "ambiguous"
    assert preview["records"][0]["matched_component_ids"] == ["app", "models"]


def test_tag_correction_and_restart_preserve_selection(tmp_path: Path) -> None:
    path = tmp_path / "tagged.db"
    with make_client(path) as client:
        configure(client)
        client.put("/deployments/semoss", json=tagged_manifest())
        import_lines(client, [tagged_lines()[0]])
        assert costs(client)["record_count"] == 1
    with make_client(path) as client:
        assert costs(client)["record_count"] == 1
        assert import_lines(client, [line("app", tags={"application": "other"})])["updated"] == 1
        result = costs(client)
        assert result["record_count"] == 0
        assert result["excluded_record_count"] == 1
        assert result["currencies"] == []


def test_preview_validation_and_authentication(client: TestClient) -> None:
    definition = tagged_manifest()
    params = {"start": "2026-12-01", "end": "2026-12-02"}
    assert client.post("/deployments/preview", params=params, json=definition).status_code == 404
    configure(client)
    for invalid in [
        {**params, "end": "2026-12-01"},
        {**params, "limit": 0},
        {**params, "offset": -1},
    ]:
        assert (
            client.post("/deployments/preview", params=invalid, json=definition).status_code == 422
        )
    client.headers.clear()
    assert client.post("/deployments/preview", params=params, json=definition).status_code == 401


def test_old_manifest_json_defaults_do_not_create_spurious_version(tmp_path: Path) -> None:
    path = tmp_path / "legacy.db"
    with make_client(path) as client:
        configure(client)
        with sqlite3.connect(path) as db:
            legacy = {
                "name": "SEMOSS",
                "connection_ids": ["local"],
                "components": [
                    {
                        "id": "app",
                        "name": "Application",
                        "resources": [{"connection_id": "local", "resource_id": "vm-1"}],
                    }
                ],
            }
            db.execute("UPDATE deployments SET definition=?", (json.dumps(legacy),))
        response = client.put("/deployments/semoss", json=legacy)
        assert response.json()["version"] == 1


def test_documented_tagging_example(client: TestClient) -> None:
    examples = Path(__file__).resolve().parents[1] / "examples"
    connection = json.loads((examples / "connection.json").read_text())
    manifest = json.loads((examples / "tagged-deployment.json").read_text())
    batch = json.loads((examples / "tagged-billing-batch.json").read_text())
    assert client.put("/connections/tag-demo", json=connection).status_code == 200
    assert client.post("/connections/tag-demo/imports", json=batch).json()["inserted"] == 8
    params = {"start": "2026-12-01", "end": "2026-12-02"}
    preview = client.post("/deployments/preview", params=params, json=manifest).json()
    assert preview["included_record_count"] == 5
    assert preview["excluded_record_count"] == 3
    assert preview["ambiguous_record_count"] == 1
    assert client.put("/deployments/tagged", json=manifest).status_code == 200
    report = client.get("/deployments/tagged/costs", params=params).json()
    assert report["currencies"] == [
        {
            "currency": "USD",
            "selected_connection_total": "16.25",
            "attributed_total": "12.00",
            "unmatched_connection_cost": "4.25",
            "components": {"application": "9.50", "inference": "2.50"},
        }
    ]
    assert client.post("/connections/tag-demo/imports", json=batch).json()["unchanged"] == 8


def test_usage_persists_idempotently_without_changing_billing(tmp_path: Path) -> None:
    path = tmp_path / "usage.db"
    payload = {
        "event_id": "request-1",
        "connection_id": "local",
        "occurred_at": "2026-12-01T12:00:00Z",
        "model": "synthetic-model",
        "input_tokens": 1000,
        "output_tokens": 200,
        "input_rate_per_million": "3",
        "output_rate_per_million": "15",
        "currency": "USD",
        "tags": {},
    }
    with make_client(path) as client:
        configure(client)
        response = client.post("/usage", json=payload)
        assert response.status_code == 200, response.text
        assert response.json()["estimated_cost"] == "0.006000"
        assert client.post("/usage", json=payload).status_code == 200
        assert client.post("/usage", json={**payload, "output_tokens": 201}).status_code == 409
        assert (
            client.post("/usage", json={**payload, "connection_id": "missing"}).status_code == 404
        )
        assert costs(client)["record_count"] == 0
    with make_client(path) as client:
        response = client.get(
            "/deployments/semoss/estimates", params={"start": "2026-12-01", "end": "2026-12-02"}
        )
        assert response.status_code == 200, response.text
        assert response.json()["event_count"] == 1
        assert response.json()["currency_totals"] == {"USD": "0.006000"}
        assert response.json()["cost_basis"] == "usage_estimate"
        client.headers.clear()
        assert client.post("/usage", json=payload).status_code == 401


def test_forecast_endpoint_reports_insufficient_history(client: TestClient) -> None:
    configure(client)
    payload = {"history_start": "2026-12-01", "history_end": "2026-12-08", "forecast_days": 30}
    response = client.post("/deployments/semoss/forecast", json=payload)
    assert response.status_code == 422
    assert "history" in response.json()["detail"].lower()


ALICE_TOKEN = "synthetic-alice-reader-token-for-tests-only"
BOB_TOKEN = "synthetic-bob-reader-token-for-tests-only"
PERSONAL_TOKENS = {
    ALICE_TOKEN: PersonalAccess(
        person_id="alice",
        deployment_ids=["semoss"],
        owned_application_ids=["playground"],
    ),
    BOB_TOKEN: PersonalAccess(
        person_id="bob",
        deployment_ids=["semoss"],
        owned_application_ids=["assistant"],
    ),
}
PERSONAL_PARAMS = {"start": "2026-12-01", "end": "2026-12-02"}


def personal_event(event_id: str, actor: str | None = None) -> dict[str, object]:
    payload: dict[str, object] = {
        "event_id": event_id,
        "connection_id": "local",
        "occurred_at": "2026-12-01T12:00:00Z",
        "model": "synthetic-model",
        "input_tokens": 1000,
        "output_tokens": 200,
        "input_rate_per_million": "3",
        "output_rate_per_million": "15",
        "currency": "USD",
        "tags": {},
    }
    if actor is not None:
        payload["attribution"] = {
            "actor_id": actor,
            "application_id": "playground",
            "application_owner_id": "alice",
            "activity": "development" if actor == "alice" else "application_use",
        }
    return payload


def test_personal_access_separates_actor_owner_and_legacy_usage(tmp_path: Path) -> None:
    path = tmp_path / "people.db"
    with make_client(path, PERSONAL_TOKENS) as client:
        configure(client)
        for event_id, actor in [("alice-dev", "alice"), ("bob-use", "bob"), ("legacy", None)]:
            response = client.post("/usage", json=personal_event(event_id, actor))
            assert response.status_code == 200, response.text
        operator_summary = client.get(
            "/deployments/semoss/estimates", params=PERSONAL_PARAMS
        ).json()
        assert operator_summary["currency_totals"] == {"USD": "0.018000"}
        for token, actor, owned_total in [
            (ALICE_TOKEN, "alice", {"USD": "0.012000"}),
            (BOB_TOKEN, "bob", {}),
        ]:
            response = client.get(
                "/me/deployments/semoss/estimates",
                params=PERSONAL_PARAMS,
                headers={"Authorization": f"Bearer {token}"},
            )
            assert response.status_code == 200, response.text
            assert response.headers["cache-control"] == "private, no-store"
            result = response.json()
            assert result["person_id"] == actor
            assert result["my_usage"]["currency_totals"] == {"USD": "0.006000"}
            assert result["my_usage"]["event_count"] == 1
            assert result["my_usage"]["excluded_event_count"] == 0
            assert all(
                item["event"]["attribution"]["actor_id"] == actor
                for item in result["my_usage"]["recent_events"]
            )
            app = "playground" if actor == "alice" else "assistant"
            assert result["owned_applications"][app]["currency_totals"] == owned_total
            assert "recent_events" not in result["owned_applications"][app]
            activity = "development" if actor == "alice" else "application_use"
            assert result["by_activity"][activity]["currency_totals"] == {"USD": "0.006000"}
        retry = client.post("/usage", json=personal_event("bob-use", "bob"))
        assert retry.status_code == 200
        assert client.post("/usage", json=personal_event("bob-use", "alice")).status_code == 409
    with make_client(path, PERSONAL_TOKENS) as client:
        result = client.get(
            "/me/deployments/semoss/estimates",
            params=PERSONAL_PARAMS,
            headers={"Authorization": f"Bearer {BOB_TOKEN}"},
        ).json()
        assert result["my_usage"]["event_count"] == 1


def test_personal_reader_cannot_spoof_identity_or_access_operator_routes(tmp_path: Path) -> None:
    with make_client(tmp_path / "access.db", PERSONAL_TOKENS) as client:
        configure(client)
        client.post("/usage", json=personal_event("bob-use", "bob"))
        reader_headers = {"Authorization": f"Bearer {ALICE_TOKEN}", "X-Semoss-User": "bob"}
        response = client.get(
            "/me/deployments/semoss/estimates",
            params={**PERSONAL_PARAMS, "person_id": "bob"},
            headers=reader_headers,
        )
        assert response.status_code == 200
        assert response.json()["person_id"] == "alice"
        assert response.json()["my_usage"]["event_count"] == 0
        assert (
            client.post(
                "/usage",
                json=personal_event("forged", "bob"),
                headers=reader_headers,
            ).status_code
            == 401
        )
        for endpoint in [
            "/connections",
            "/deployments/semoss/estimates",
            "/deployments/semoss/costs",
        ]:
            assert (
                client.get(endpoint, params=PERSONAL_PARAMS, headers=reader_headers).status_code
                == 401
            )
        assert (
            client.get(
                "/me/deployments/forbidden/estimates",
                params=PERSONAL_PARAMS,
                headers=reader_headers,
            ).status_code
            == 403
        )
        assert (
            client.get(
                "/me/deployments/semoss/estimates",
                params=PERSONAL_PARAMS,
                headers={"Authorization": "Bearer invalid"},
            ).status_code
            == 401
        )
        assert (
            client.get(
                "/me/deployments/semoss/estimates",
                params={**PERSONAL_PARAMS, "end": "2026-12-01"},
                headers=reader_headers,
            ).status_code
            == 422
        )


def test_personal_grants_not_event_owner_metadata_control_application_access(
    tmp_path: Path,
) -> None:
    tokens = {
        ALICE_TOKEN: PersonalAccess(person_id="alice", deployment_ids=["semoss"]),
    }
    with make_client(tmp_path / "grants.db", tokens) as client:
        configure(client)
        client.post("/usage", json=personal_event("bob-use", "bob"))
        result = client.get(
            "/me/deployments/semoss/estimates",
            params=PERSONAL_PARAMS,
            headers={"Authorization": f"Bearer {ALICE_TOKEN}"},
        ).json()
        assert result["owned_applications"] == {}
        assert result["my_usage"]["event_count"] == 0


@pytest.mark.parametrize("token", ["short", TOKEN])
def test_personal_token_configuration_rejects_weak_or_operator_credentials(
    tmp_path: Path,
    token: str,
) -> None:
    with pytest.raises(ValueError):
        create_app(
            database_path=tmp_path / "tokens.db",
            api_token=TOKEN,
            personal_tokens={token: PERSONAL_TOKENS[ALICE_TOKEN]},
        )


def test_personal_usage_filters_tags_dates_and_currency_without_leaking_other_users(
    tmp_path: Path,
) -> None:
    with make_client(tmp_path / "scope.db", PERSONAL_TOKENS) as client:
        configure(client)
        manifest = client.get("/deployments/semoss").json()["definition"]
        manifest["required_tags"] = {"application": "semoss"}
        client.put("/deployments/semoss", json=manifest)
        for event_id, actor, tags, currency, occurred_at in [
            ("own-usd", "alice", {"application": "semoss"}, "USD", "2026-12-01T12:00:00Z"),
            ("own-eur", "alice", {"application": "semoss"}, "EUR", "2026-12-01T12:00:00Z"),
            ("wrong-tag", "alice", {"application": "other"}, "USD", "2026-12-01T12:00:00Z"),
            ("other-person", "bob", {"application": "other"}, "USD", "2026-12-01T12:00:00Z"),
            ("next-day", "alice", {"application": "semoss"}, "USD", "2026-12-01T23:00:00-02:00"),
        ]:
            payload = {
                **personal_event(event_id, actor),
                "tags": tags,
                "currency": currency,
                "occurred_at": occurred_at,
            }
            assert client.post("/usage", json=payload).status_code == 200
        result = client.get(
            "/me/deployments/semoss/estimates",
            params=PERSONAL_PARAMS,
            headers={"Authorization": f"Bearer {ALICE_TOKEN}"},
        ).json()
        assert result["my_usage"]["event_count"] == 2
        assert result["my_usage"]["excluded_event_count"] == 1
        assert result["my_usage"]["currency_totals"] == {"USD": "0.006000", "EUR": "0.006000"}
        assert result["owned_applications"]["playground"]["event_count"] == 2
        assert {item["event"]["event_id"] for item in result["my_usage"]["recent_events"]} == {
            "own-usd",
            "own-eur",
        }
