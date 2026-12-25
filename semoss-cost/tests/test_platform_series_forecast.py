from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
from aws_fakes import FakeClient, FakeSession, hourly, utc
from fastapi.testclient import TestClient
from test_cost_controls import rate
from test_platform_api import ORIGIN, FakeSemoss, login
from test_platform_aws import enabled

from semoss_cost.costing import ControlSettings
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings

# Sync times are real clock time, so the history sits safely in the past.
TODAY = datetime(2026, 10, 31, 12, tzinfo=UTC)
FIRST = date(2026, 10, 1)


def rows(
    days: int, *, cost: int | None = 1000, per_day: Any = lambda day: 3
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for offset in range(days):
        day = FIRST + timedelta(days=offset)
        for index in range(per_day(day)):
            row: dict[str, Any] = {
                "MESSAGE_ID": f"m-{day.isoformat()}-{index}",
                "MESSAGE_TYPE": "RESPONSE",
                "MODEL_ID": "model",
                "TIME": f"{day.isoformat()} 12:00:00",
                "USER_ID": "alice",
                "USER_TYPE": "NATIVE",
                "TOKENS": 10,
            }
            if cost is not None:
                row["COST_MICROS"] = cost
            out.append(row)
    return out


def app_for(tmp_path: Path, upstream: FakeSemoss, **extra: Any) -> Any:
    return create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(upstream),
        now=lambda: TODAY,
        **extra,
    )


def sync_model(client: TestClient, auth: dict[str, str], start: str, end: str) -> None:
    response = client.post(
        "/platform/sync/model", json={"window": {"start": start, "end": end}}, headers=auth
    )
    assert response.status_code == 200, response.text


def test_nothing_synced_gives_an_empty_answer_and_only_admins_may_ask(tmp_path: Path) -> None:
    with TestClient(app_for(tmp_path, FakeSemoss()), base_url=ORIGIN) as client:
        assert client.post("/platform/forecast/series", json={}).status_code == 401
        auth = login(client, "alice")
        body = client.post("/platform/forecast/series", json={}, headers=auth).json()
        assert body["series"] == [] and body["horizon_days"] == 30
        assert any("nothing to forecast" in note for note in body["notes"])
        assert any("no grand total" in note for note in body["notes"])
        assert (
            client.post(
                "/platform/forecast/series", json={"horizon_days": 91}, headers=auth
            ).status_code
            == 422
        )
        reader = login(client, "bob")
        assert client.post("/platform/forecast/series", json={}, headers=reader).status_code == 403


def test_recorded_cost_is_forecast_on_its_own_with_a_range_and_a_backtest(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    upstream.model_rows = rows(30, per_day=lambda day: 5 if day.weekday() < 5 else 1)
    with TestClient(app_for(tmp_path, upstream), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        sync_model(client, auth, "2026-10-01", "2026-10-31")
        body = client.post(
            "/platform/forecast/series", json={"horizon_days": 7}, headers=auth
        ).json()
        [series] = body["series"]
        assert (
            series["id"] == "model:semoss_recorded"
            and series["label"] == "Model calls, cost SEMOSS recorded"
        )
        assert "recorded" in series["basis_text"]
        forecast = series["forecast"]
        assert forecast["status"] == "available" and forecast["history_days"] == 30
        assert (
            forecast["history_end"] == "2026-10-30" and forecast["forecast_start"] == "2026-10-31"
        )
        assert forecast["backtest"]["status"] == "available"
        assert (
            Decimal(forecast["low_usd"])
            <= Decimal(forecast["total_usd"])
            <= Decimal(forecast["high_usd"])
        )
        assert len(forecast["forecast"]) == 7
        assert body["history_through"] == "2026-10-30"


def test_two_series_for_model_calls_have_different_labels(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    recorded = rows(30, per_day=lambda day: 2)
    priced = rows(30, cost=None, per_day=lambda day: 2)
    for row in priced:
        row["MESSAGE_ID"] = "p-" + str(row["MESSAGE_ID"])
    upstream.model_rows = recorded + priced
    with TestClient(app_for(tmp_path, upstream), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        definition = ControlSettings(
            change_note="Rates before the first sync",
            rates=[rate("0.05", kind="model", resource_id="model", unit="request")],
        ).model_dump(mode="json")
        assert (
            client.put(
                "/platform/controls?expected_version=0", json=definition, headers=auth
            ).status_code
            == 200
        )
        sync_model(client, auth, "2026-10-01", "2026-10-31")
        body = client.post(
            "/platform/forecast/series", json={"horizon_days": 7}, headers=auth
        ).json()
        labels = {item["id"]: item["label"] for item in body["series"]}
        assert labels == {
            "model:semoss_recorded": "Model calls, cost SEMOSS recorded",
            "model:usage_estimate": "Model calls, priced with your rates",
        }


def test_the_forecast_says_when_a_saved_rate_has_not_reached_past_calls(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    upstream.model_rows = rows(30, cost=None)
    window = {"start": "2026-10-01", "end": "2026-10-31"}
    with TestClient(app_for(tmp_path, upstream), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        sync_model(client, auth, "2026-10-01", "2026-10-31")
        # no rate yet: the calls are unpriced, but a reprice could not help, so no hint
        before = client.post("/platform/forecast/series", json={}, headers=auth).json()
        assert not any("saved rate now" in note for note in before["notes"])
        definition = ControlSettings(
            change_note="Rates after the first sync",
            rates=[rate("0.05", kind="model", resource_id="model", unit="request")],
        ).model_dump(mode="json")
        saved = client.put("/platform/controls?expected_version=0", json=definition, headers=auth)
        assert saved.status_code == 200
        # the rate exists now but the calls were imported before it: they are named
        waiting = client.post("/platform/forecast/series", json={}, headers=auth).json()
        assert waiting["series"] == []
        [hint] = [note for note in waiting["notes"] if "saved rate now" in note]
        assert hint.startswith("90 of those model calls") and "Price past usage again" in hint
        # after the reprice the series exists and the hint is gone
        applied = client.post(
            "/platform/reprice",
            json={"window": window, "apply": True, "controls_version": 1},
            headers=auth,
        )
        assert applied.status_code == 200 and applied.json()["changed"]
        after = client.post("/platform/forecast/series", json={}, headers=auth).json()
        assert [item["id"] for item in after["series"]] == ["model:usage_estimate"]
        assert not any("saved rate now" in note for note in after["notes"])


def test_unpriced_calls_are_reported_and_never_counted_as_zero(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    upstream.model_rows = rows(30, cost=None)
    with TestClient(app_for(tmp_path, upstream), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        sync_model(client, auth, "2026-10-01", "2026-10-31")
        body = client.post("/platform/forecast/series", json={}, headers=auth).json()
        assert body["series"] == []
        assert any("90 model calls had no price" in note for note in body["notes"])


def test_aws_services_get_their_own_series_and_unpriced_days_are_left_out(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    session = FakeSession(
        ec2=FakeClient(
            describe_instances=[
                {
                    "Reservations": [
                        {"Instances": [{"InstanceId": "i-1", "InstanceType": "m5.large"}]}
                    ]
                }
            ],
            describe_volumes=[],
        ),
        cloudwatch=FakeClient(
            get_metric_statistics=lambda **request: {"Datapoints": hourly(utc(2026, 10, 1), 24)}
        ),
    )
    app = app_for(tmp_path, upstream, aws=enabled(tmp_path), aws_session=session)
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        window = {"start": "2026-10-01", "end": "2026-10-02"}
        assert (
            client.post("/platform/aws/sync", json={"window": window}, headers=auth).status_code
            == 200
        )
        body = client.post("/platform/forecast/series", json={}, headers=auth).json()
        [series] = body["series"]
        assert series["id"] == "aws:ec2" and series["basis"] == "aws_usage_estimate"
        assert series["forecast"]["status"] == "insufficient_history"
        assert series["forecast"]["history_days"] == 1
