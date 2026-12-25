import json
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from azure_fakes import SAMPLE, SUB, FakeArm, day, estate, hourly, metric, rid, series
from fastapi.testclient import TestClient
from test_platform_api import NOW, ORIGIN, FakeSemoss, login
from test_platform_aws import WINDOW, aws_session, enabled

from semoss_cost.azure_usage import AzureSettings
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings

VM = rid("Microsoft.Compute/virtualMachines", "web1")


def fleet() -> FakeArm:
    return estate(
        vms=[
            {
                "id": VM,
                "name": "web1",
                "location": "eastus",
                "properties": {
                    "hardwareProfile": {"vmSize": "Standard_D2s_v5"},
                    "storageProfile": {"osDisk": {"osType": "Linux"}},
                },
            }
        ],
        disks=[
            {
                "id": rid("Microsoft.Compute/disks", "web1_os"),
                "name": "web1_os",
                "location": "eastus",
                "sku": {"name": "Premium_LRS"},
                "properties": {"diskSizeGB": 100, "timeCreated": "2026-01-01T00:00:00Z"},
            }
        ],
        metrics={VM: metric(series(hourly(day(1), 24)))},
    )


def azure_app(tmp_path: Path, **changes: Any) -> Any:
    settings = AzureSettings(
        enabled=True,
        subscriptions=[SUB],
        **({"price_file": SAMPLE} | changes.pop("settings", {})),
    )
    return create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        azure=settings,
        azure_client=changes.pop("client", fleet()),
        **changes,
    )


def test_azure_runs_through_the_common_routes_the_ledger_and_the_allocation(tmp_path: Path) -> None:
    with TestClient(azure_app(tmp_path), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.get("/platform/cloud").json() == [{"id": "azure", "label": "Azure"}]
        status = client.get("/platform/cloud/azure/status").json()
        assert status["enabled"] is True and status["label"] == "Azure"
        assert status["summary"] == "1 subscription."
        assert status["prices"]["entries"] > 20
        assert status["basis"] == "Azure usage estimate at retail list price; not an invoice."
        assert any("Reader and Monitoring Reader" in text for text in status["details"])
        assert "Not yet checked against a live Azure subscription." in status["details"]
        assert SUB not in json.dumps(status)
        synced = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert synced.status_code == 200, synced.text
        assert synced.json()["lines"] == 2 and synced.json()["priced_lines"] == 2

        body = client.post("/platform/cloud/azure/estimates", json=WINDOW, headers=admin).json()
        assert body["totals"] == {
            "vm": {"known_usd": "2.304000", "unpriced_lines": 0},
            "disk": {"known_usd": "0.635806", "unpriced_lines": 0},
        }
        assert {line["cloud"] for line in body["lines"]} == {"azure"}
        assert body["notes"][0] == (
            "Azure usage estimate at retail list price: not an invoice and not billed cost."
        )
        assert any(note.startswith("Virtual machines count each hour") for note in body["notes"])
        assert any(note.startswith("Managed disks are priced") for note in body["notes"])

        for kind in ("model", "database"):
            assert (
                client.post(
                    f"/platform/sync/{kind}", json={"window": WINDOW}, headers=admin
                ).status_code
                == 200
            )
        shared = client.post(
            "/platform/allocations?scope=shared", json=WINDOW, headers=admin
        ).json()
        assert shared["pool_total_usd"] == "2.939806" and shared["warnings"] == []


def test_azure_and_aws_are_synced_together_and_kept_apart(tmp_path: Path) -> None:
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        aws=enabled(tmp_path),
        aws_session=aws_session(),
        azure=AzureSettings(enabled=True, subscriptions=[SUB], price_file=SAMPLE),
        azure_client=fleet(),
    )
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert [c["id"] for c in client.get("/platform/cloud").json()] == ["aws", "azure"]
        synced = client.post("/platform/cloud/sync", json={"window": WINDOW}, headers=admin).json()
        assert synced["results"]["aws"]["lines"] == 1 and synced["results"]["azure"]["lines"] == 2
        merged = client.post("/platform/cloud/estimates", json=WINDOW, headers=admin).json()
        assert {(t["cloud"], t["service"]) for t in merged["totals"]} == {
            ("aws", "ec2"),
            ("azure", "vm"),
            ("azure", "disk"),
        }
        assert "Each cloud is its own figure; they are not added together." in merged["notes"]


def test_a_sync_needs_prices_from_somewhere(tmp_path: Path) -> None:
    app = azure_app(tmp_path, settings={"price_file": None})
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        refused = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert refused.status_code == 409
        assert "SEMOSS_COST_AZURE_PRICE_FILE" in refused.json()["detail"]
        assert client.get("/platform/cloud/azure/status").json()["prices"] is None


def test_the_retail_price_api_is_asked_once_per_region_and_kept(tmp_path: Path) -> None:
    rows = json.loads(SAMPLE.read_text())["Items"]
    asked: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        asked.append(request)
        return httpx.Response(200, json={"Items": rows, "NextPageLink": None})

    app = azure_app(
        tmp_path,
        settings={"price_file": None, "price_api": True},
        azure_price_client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        first = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert first.status_code == 200 and first.json()["priced_lines"] == 2, first.text
        assert len(asked) == 1  # the answer covered disks too, so nothing else was asked
        assert set(asked[0].url.params) == {"currencyCode", "$filter"}
        assert client.get("/platform/cloud/azure/status").json()["prices"]["entries"] > 20
        again = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert again.status_code == 200 and len(asked) == 1  # the saved catalog is reused


def test_a_failed_price_fetch_is_a_note_and_the_lines_stay_unpriced(tmp_path: Path) -> None:
    app = azure_app(
        tmp_path,
        settings={"price_file": None, "price_api": True},
        azure_price_client=httpx.Client(
            transport=httpx.MockTransport(lambda request: httpx.Response(503))
        ),
    )
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        result = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert result.status_code == 200 and result.json()["priced_lines"] == 0
        notes = result.json()["notes"]
        assert any("retail prices for vm in eastus could not be fetched" in n for n in notes)


def test_a_missing_azure_extra_is_a_clear_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, "azure.identity", None)
    app = azure_app(tmp_path, client=None)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        refused = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert refused.status_code == 501
        assert "uv sync --extra azure" in refused.json()["detail"]


def test_a_price_client_the_provider_opens_itself_is_closed_afterwards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import date

    from semoss_cost.azure_provider import AzureProvider
    from semoss_cost.operations_ledger import OperationsLedger
    from semoss_cost.semoss_usage import SyncWindow

    rows = json.loads(SAMPLE.read_text())["Items"]
    opened: list[httpx.Client] = []
    real = httpx.Client

    def make(**options: Any) -> httpx.Client:
        client = real(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"Items": rows}))
        )
        opened.append(client)
        return client

    monkeypatch.setattr("semoss_cost.azure_provider.httpx.Client", make)
    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    settings = AzureSettings(enabled=True, subscriptions=[SUB], price_api=True)
    window = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))
    provider = AzureProvider(settings, ledger, fleet())
    collection = provider.sync(window, lambda: NOW)
    assert len(collection.lines) == 2 and opened[0].is_closed
    # no Azure sign-in available: the sync is refused and the client it opened is still closed
    monkeypatch.setitem(sys.modules, "azure.identity", None)
    from semoss_cost.cloud import CloudSyncRefused

    with pytest.raises(CloudSyncRefused) as refused:
        AzureProvider(settings, ledger, None).sync(window, lambda: NOW)
    assert refused.value.status_code == 501 and opened[1].is_closed


def test_status_names_the_filters_that_are_set(tmp_path: Path) -> None:
    from semoss_cost.azure_provider import AzureProvider
    from semoss_cost.operations_ledger import OperationsLedger

    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    settings = AzureSettings(
        enabled=True,
        subscriptions=[SUB, "99999999-8888-7777-6666-555555555555"],
        locations=["eastus", "westeurope"],
        tag=("team", "ml"),
        price_file=SAMPLE,
        price_api=True,
    )
    provider = AzureProvider(settings, ledger)
    provider.load_prices()
    provider.load_prices()  # a second load merges into what is stored
    status = provider.status()
    assert status["summary"] == (
        "2 subscriptions in eastus, westeurope; only resources tagged team=ml."
    )
    assert "fetched for each region as needed" in str(status["details"])
    assert status["tag"] == ["team", "ml"] and status["subscriptions"] == 2
