from datetime import UTC, date, datetime
from pathlib import Path

import httpx
from fastapi.testclient import TestClient
from test_platform_api import FakeSemoss, login
from test_platform_aws import app_with
from test_platform_cloud import FakeAzure

from semoss_cost.aws_usage import AwsSettings
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings

ORIGIN = "http://127.0.0.1:8767"
NOW = datetime(2026, 12, 3, tzinfo=UTC)


def with_azure(tmp_path: Path) -> TestClient:
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        aws=AwsSettings(),
        cloud_providers=[FakeAzure()],
    )
    return TestClient(app, base_url=ORIGIN)


def test_the_summary_is_a_get_with_one_series_per_cloud_and_no_total(tmp_path: Path) -> None:
    with with_azure(tmp_path) as client:
        admin = login(client, "alice")
        window = {"start": "2026-11-01", "end": "2026-11-11"}
        client.post("/platform/cloud/sync", json={"window": window}, headers=admin)
        # a wider window, so some days have no estimate at all
        reply = client.get("/platform/cloud/summary?start=2026-10-30&end=2026-11-13")
        assert reply.status_code == 200, reply.text
        body = reply.json()
        assert body["window"] == {"start": "2026-10-30", "end": "2026-11-13"}
        assert [cloud["id"] for cloud in body["clouds"]] == ["azure"]
        azure = body["clouds"][0]
        assert azure["label"] == "Azure"
        assert azure["basis"] == "Azure usage estimate at pay-as-you-go list price; not an invoice."
        days = {entry["day"]: entry for entry in azure["days"]}
        assert len(azure["days"]) == 14 and azure["days_with_estimates"] == 10
        # a priced day is its own figure (12 + 3 USD); a day nobody read is unavailable, not zero
        assert days["2026-11-05"] == {
            "day": "2026-11-05",
            "known_usd": "15.000000",
            "unpriced_lines": 0,
        }
        assert days["2026-10-30"]["known_usd"] is None
        assert days["2026-11-12"]["known_usd"] is None
        assert {service["service"] for service in azure["services"]} == {"openai", "vm"}
        assert "Each cloud is its own figure; they are not added together." in body["notes"]
        assert not any("total" in key for key in body)


def test_a_day_with_only_unpriced_lines_is_unavailable_not_zero(tmp_path: Path) -> None:
    class Unpriced(FakeAzure):
        def sync(self, window, now):  # type: ignore[no-untyped-def]
            collection = super().sync(window, now)
            collection.lines = [
                line.model_copy(update={"unit_usd": None, "amount_usd": None})
                if line.day == date(2026, 11, 2)
                else line
                for line in collection.lines
            ]
            return collection

    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        aws=AwsSettings(),
        cloud_providers=[Unpriced()],
    )
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        client.post(
            "/platform/cloud/sync",
            json={"window": {"start": "2026-11-01", "end": "2026-11-04"}},
            headers=admin,
        )
        body = client.get("/platform/cloud/summary?start=2026-11-01&end=2026-11-04").json()
        days = {entry["day"]: entry for entry in body["clouds"][0]["days"]}
        assert days["2026-11-02"]["known_usd"] is None and days["2026-11-02"]["unpriced_lines"] == 2
        assert days["2026-11-01"]["known_usd"] == "15.000000"


def test_with_no_cloud_enabled_it_answers_with_an_empty_list(tmp_path: Path) -> None:
    with TestClient(app_with(tmp_path, aws=AwsSettings()), base_url=ORIGIN) as client:
        assert (
            client.get("/platform/cloud/summary?start=2026-11-01&end=2026-11-04").status_code == 401
        )
        login(client, "alice")
        reply = client.get("/platform/cloud/summary?start=2026-11-01&end=2026-11-04")
        assert reply.status_code == 200 and reply.json()["clouds"] == []


def test_only_an_administrator_and_a_valid_window_are_accepted(tmp_path: Path) -> None:
    with with_azure(tmp_path) as client:
        login(client, "bob")
        assert (
            client.get("/platform/cloud/summary?start=2026-11-01&end=2026-11-04").status_code == 403
        )
    with with_azure(tmp_path) as client:
        login(client, "alice")
        for query in (
            "start=2026-11-01&end=2026-11-01",  # empty
            "start=2026-11-01&end=2026-12-15",  # more than 31 days
            "start=2026-11-01",  # no end
            "start=nope&end=2026-11-04",
        ):
            assert client.get(f"/platform/cloud/summary?{query}").status_code == 422, query
