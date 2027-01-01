import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest
from azure_fakes import SAMPLE as AZURE_SAMPLE
from azure_fakes import SUB
from fastapi.testclient import TestClient
from gcp_fakes import OTHER, PROJECT, SAMPLE, FakeGoogle, project
from test_gcp_prices import COMPUTE_ID, STORAGE_ID, billing, rows
from test_gcp_usage import bucket, disk, instance, stored, up
from test_platform_api import NOW, ORIGIN, FakeSemoss, login
from test_platform_aws import WINDOW, aws_session, enabled
from test_platform_azure import fleet

from semoss_cost.azure_usage import AzureSettings
from semoss_cost.cloud import CloudSyncRefused
from semoss_cost.gcp_api import BILLING_HOST, GcpApiError
from semoss_cost.gcp_provider import GcpProvider
from semoss_cost.gcp_usage import GcpSettings
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.semoss_usage import SyncWindow


def estate() -> FakeGoogle:
    return project(
        instances=[instance("web1")],
        uptime=[up("111")],
        disks=[disk("data")],
        buckets=[bucket("assets", "us-central1", "region")],
        stored=[stored("assets", "STANDARD", "us-central1")],
        machine_types={("us-central1-a", "n2-standard-4"): (4, 16384)},
    )


def gcp_app(tmp_path: Path, **changes: Any) -> Any:
    settings = GcpSettings(
        enabled=True,
        projects=[PROJECT],
        **({"price_file": SAMPLE} | changes.pop("settings", {})),
    )
    return create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        gcp=settings,
        gcp_client=changes.pop("client", estate()),
        **changes,
    )


def test_gcp_runs_through_the_common_routes_the_ledger_and_the_allocation(tmp_path: Path) -> None:
    with TestClient(gcp_app(tmp_path), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.get("/platform/cloud").json() == [{"id": "gcp", "label": "GCP"}]
        status = client.get("/platform/cloud/gcp/status").json()
        assert status["enabled"] is True and status["label"] == "GCP"
        assert status["resource_label"] is None
        assert status["summary"] == "1 project."
        assert status["basis"] == "GCP usage estimate at public list price; not an invoice."
        assert status["prices"]["recognised"] == {
            "disk": 12,
            "storage": 7,
            "vm_core": 24,
            "vm_ram": 24,
        }
        assert any("Compute Viewer, Monitoring Viewer" in text for text in status["details"])
        assert "Not yet checked against a live Google Cloud project." in status["details"]
        assert any(
            text.startswith("Recognised prices: 12 disk, 7 storage") for text in status["details"]
        )
        synced = client.post("/platform/cloud/gcp/sync", json={"window": WINDOW}, headers=admin)
        assert synced.status_code == 200, synced.text
        assert synced.json()["lines"] == 3 and synced.json()["priced_lines"] == 3

        body = client.post("/platform/cloud/gcp/estimates", json=WINDOW, headers=admin).json()
        assert body["totals"] == {
            "compute": {"known_usd": "4.416000", "unpriced_lines": 0},
            "disk": {"known_usd": "0.322581", "unpriced_lines": 0},
            "storage": {"known_usd": "0.064516", "unpriced_lines": 0},
        }
        assert {line["cloud"] for line in body["lines"]} == {"gcp"}
        assert any(note.startswith("Compute Engine counts the hours") for note in body["notes"])
        assert any(note.startswith("Persistent Disk is priced") for note in body["notes"])
        assert any(note.startswith("Cloud Storage capacity") for note in body["notes"])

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
        assert shared["pool_total_usd"] == "4.803097" and shared["warnings"] == []


def test_all_three_clouds_are_synced_together_and_kept_apart(tmp_path: Path) -> None:
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        aws=enabled(tmp_path),
        aws_session=aws_session(),
        azure=AzureSettings(enabled=True, subscriptions=[SUB], price_file=AZURE_SAMPLE),
        azure_client=fleet(),
        gcp=GcpSettings(enabled=True, projects=[PROJECT], price_file=SAMPLE),
        gcp_client=estate(),
    )
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert [c["id"] for c in client.get("/platform/cloud").json()] == ["aws", "azure", "gcp"]
        synced = client.post("/platform/cloud/sync", json={"window": WINDOW}, headers=admin).json()
        assert synced["results"]["gcp"]["lines"] == 3 and synced["results"]["azure"]["lines"] == 2
        merged = client.post("/platform/cloud/estimates", json=WINDOW, headers=admin).json()
        assert {(t["cloud"], t["service"]) for t in merged["totals"]} == {
            ("aws", "ec2"),
            ("azure", "vm"),
            ("azure", "disk"),
            ("gcp", "compute"),
            ("gcp", "disk"),
            ("gcp", "storage"),
        }
        assert "Each cloud is its own figure; they are not added together." in merged["notes"]


def test_a_sync_needs_prices_from_somewhere(tmp_path: Path) -> None:
    app = gcp_app(tmp_path, settings={"price_file": None})
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        refused = client.post("/platform/cloud/gcp/sync", json={"window": WINDOW}, headers=admin)
        assert refused.status_code == 409
        assert "SEMOSS_COST_GCP_PRICE_FILE" in refused.json()["detail"]
        assert client.get("/platform/cloud/gcp/status").json()["prices"] is None


def test_the_billing_catalog_is_read_on_each_sync_and_saved(tmp_path: Path) -> None:
    google = FakeGoogle(estate().routes | billing({COMPUTE_ID: rows(), STORAGE_ID: rows()}).routes)
    app = gcp_app(tmp_path, settings={"price_file": None, "price_api": True}, client=google)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        first = client.post("/platform/cloud/gcp/sync", json={"window": WINDOW}, headers=admin)
        assert first.status_code == 200 and first.json()["priced_lines"] == 3, first.text
        status = client.get("/platform/cloud/gcp/status").json()
        assert status["prices"]["entries"] == 67 and status["price_api"] is True
        assert {s["origin"] for s in status["prices"]["sources"]} == {"api"}
        assert len(google.called(f"{BILLING_HOST}/v1/services")) == 2  # once per service group


def test_a_failed_price_fetch_is_a_note_and_a_stored_catalog_still_prices(tmp_path: Path) -> None:
    google = FakeGoogle(estate().routes)
    google.routes[f"{BILLING_HOST}/v1/services"] = GcpApiError(403, "PERMISSION_DENIED")
    app = gcp_app(tmp_path, settings={"price_api": True}, client=google)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        result = client.post("/platform/cloud/gcp/sync", json={"window": WINDOW}, headers=admin)
        assert result.status_code == 200 and result.json()["priced_lines"] == 3
        notes = result.json()["notes"]
        assert "Cloud Billing Catalog for compute failed: PERMISSION_DENIED" in notes
        assert "Cloud Billing Catalog for storage failed: PERMISSION_DENIED" in notes
    google.routes[f"{BILLING_HOST}/v1/services"] = {"services": []}
    other = tmp_path / "other"
    other.mkdir()
    bare = gcp_app(other, settings={"price_file": None, "price_api": True}, client=google)
    with TestClient(bare, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        result = client.post("/platform/cloud/gcp/sync", json={"window": WINDOW}, headers=admin)
        assert result.status_code == 200 and result.json()["priced_lines"] == 0
        assert any(
            note.startswith("Cloud Billing Catalog for compute failed: ")
            and "is not in the Cloud Billing catalog" in note
            for note in result.json()["notes"]
        )


def test_a_stopped_sync_keeps_its_own_note_first() -> None:
    class Clock:
        now = 0.0

        def __call__(self) -> float:
            self.now += 100.0
            return self.now

    import tempfile

    from semoss_cost import gcp_provider

    with tempfile.TemporaryDirectory() as folder:
        ledger = OperationsLedger(Path(folder) / "ledger.db")
        ledger.initialize()
        settings = GcpSettings(
            enabled=True, projects=[PROJECT], price_api=True, sync_seconds=10, price_file=SAMPLE
        )
        provider = GcpProvider(settings, ledger, FakeGoogle())
        provider.load_prices()
        original = gcp_provider.GcpCollector
        gcp_provider.GcpCollector = lambda s, p, c: original(s, p, c, clock=Clock())  # type: ignore[assignment,misc]
        try:
            window = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))
            collection = provider.sync(window, lambda: NOW)
        finally:
            gcp_provider.GcpCollector = original  # type: ignore[misc]
    assert not collection.complete
    assert collection.notes[0].startswith("The sync stopped after 10 seconds")
    assert any(
        note.startswith("Cloud Billing Catalog for compute failed") for note in collection.notes
    )


def test_a_missing_gcp_extra_is_a_clear_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, "google.auth", None)
    app = gcp_app(tmp_path, client=None)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        refused = client.post("/platform/cloud/gcp/sync", json={"window": WINDOW}, headers=admin)
        assert refused.status_code == 501
        assert "uv sync --extra gcp" in refused.json()["detail"]
    ledger = OperationsLedger(tmp_path / "second.db")
    ledger.initialize()
    settings = GcpSettings(enabled=True, projects=[PROJECT], price_file=SAMPLE)
    provider = GcpProvider(settings, ledger, None)
    provider.load_prices()
    with pytest.raises(CloudSyncRefused) as refused_again:
        provider.sync(SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2)), lambda: NOW)
    assert refused_again.value.status_code == 501


def test_status_names_the_filters_that_are_set_and_warns_when_nothing_was_recognised(
    tmp_path: Path,
) -> None:
    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    settings = GcpSettings(
        enabled=True,
        projects=[PROJECT, OTHER],
        locations=["us-central1", "eu"],
        label=("team", "ml"),
        price_file=SAMPLE,
        price_api=True,
    )
    provider = GcpProvider(settings, ledger)
    assert "Recognised prices" not in json.dumps(provider.status())  # nothing loaded yet
    provider.load_prices()
    provider.load_prices()  # a second load merges into what is stored
    status = provider.status()
    assert status["summary"] == ("2 projects in us-central1, eu; only resources labelled team=ml.")
    assert "fetched on each sync" in str(status["details"])
    assert status["resource_label"] == ["team", "ml"] and status["projects"] == 2
    empty = tmp_path / "empty.json"
    empty.write_text(json.dumps({"skus": []}))
    provider.settings = settings.model_copy(update={"price_file": empty})
    ledger2 = OperationsLedger(tmp_path / "b.db")
    ledger2.initialize()
    blank = GcpProvider(settings.model_copy(update={"price_file": empty}), ledger2)
    blank.load_prices()
    assert "Recognised prices: none." in json.dumps(blank.status()["details"])
