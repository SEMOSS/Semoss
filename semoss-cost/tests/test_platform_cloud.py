from collections.abc import Callable, Iterable
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import httpx
from aws_fakes import REGION
from fastapi.testclient import TestClient
from test_platform_api import NOW, ORIGIN, FakeSemoss, login
from test_platform_aws import WINDOW, app_with, aws_session, enabled

from semoss_cost.aws_usage import AwsSettings
from semoss_cost.cloud import CloudCollection, CloudDayLine, CloudId, days_in
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.semoss_usage import SyncWindow
from semoss_cost.series_forecast import BASIS_TEXT, SeriesBasis


def test_the_common_routes_are_off_unless_a_cloud_is_enabled_and_admin_only(
    tmp_path: Path,
) -> None:
    with TestClient(app_with(tmp_path, aws=AwsSettings()), base_url=ORIGIN) as client:
        assert client.get("/platform/cloud").status_code == 401
        admin = login(client, "alice")
        assert client.get("/platform/cloud").json() == []
        assert client.get("/platform/cloud/aws/status").json() == {"enabled": False}
        assert client.get("/platform/cloud/azure/status").json() == {"enabled": False}
        for cloud, label in (("aws", "AWS"), ("azure", "Azure"), ("gcp", "GCP")):
            sync = client.post(
                f"/platform/cloud/{cloud}/sync", json={"window": WINDOW}, headers=admin
            )
            assert sync.status_code == 404
            assert sync.json()["detail"].startswith(
                f"{label} estimates are not enabled. Set SEMOSS_COST_"
            )
            estimates = client.post(
                f"/platform/cloud/{cloud}/estimates", json=WINDOW, headers=admin
            )
            assert estimates.status_code == 404
        # a name the add-on does not know is a bad request, not a missing cloud
        assert client.get("/platform/cloud/mars/status").status_code == 422
        reader = login(client, "bob")
        assert client.get("/platform/cloud").status_code == 403
        assert client.get("/platform/cloud/aws/status").status_code == 403
        assert (
            client.post(
                "/platform/cloud/aws/sync", json={"window": WINDOW}, headers=reader
            ).status_code
            == 403
        )


def test_the_common_routes_and_the_aws_routes_give_the_same_answers(tmp_path: Path) -> None:
    app = app_with(tmp_path, aws=enabled(tmp_path), session=aws_session())
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.get("/platform/cloud").json() == [{"id": "aws", "label": "AWS"}]
        status = client.get("/platform/cloud/aws/status").json()
        assert status["enabled"] is True and status["cloud"] == "aws" and status["label"] == "AWS"
        assert status["regions"] == [REGION] and status["prices"]["entries"] == 1
        assert status["basis"] == "AWS usage estimate at on-demand list price; not an invoice."
        assert client.get("/platform/aws/status").json() == status

        synced = client.post("/platform/cloud/aws/sync", json={"window": WINDOW}, headers=admin)
        assert synced.status_code == 200, synced.text
        assert synced.json()["lines"] == 1 and synced.json()["priced_lines"] == 1
        after = client.get("/platform/cloud/aws/status").json()
        assert after["last_result"]["lines"] == 1 and after["days_covered"] == ["2026-12-01"] * 2

        common = client.post("/platform/cloud/aws/estimates", json=WINDOW, headers=admin).json()
        alias = client.post("/platform/aws/estimates", json=WINDOW, headers=admin).json()
        assert common == alias
        assert common["totals"] == {"ec2": {"known_usd": "6.000000", "unpriced_lines": 0}}
        assert [line["cloud"] for line in common["lines"]] == ["aws"]
        assert common["notes"][0] == (
            "AWS usage estimate at on-demand list price: not an invoice and not billed cost."
        )
        assert common["notes"][1] == (
            "Discounts, reservations, savings plans, credits, taxes and support are excluded."
        )

        # the lines the common sync stored are what the allocation reads
        for kind in ("model", "database"):
            response = client.post(f"/platform/sync/{kind}", json={"window": WINDOW}, headers=admin)
            assert response.status_code == 200
        shared = client.post(
            "/platform/allocations?scope=shared", json=WINDOW, headers=admin
        ).json()
        assert shared["pool_total_usd"] == "6.000000" and shared["warnings"] == []


# --- a second cloud, through every shared path ---------------------------------------------


class FakeAzure:
    """A stand-in for a cloud that is not AWS: nothing here is specific to AWS."""

    id: CloudId = "azure"
    label = "Azure"
    basis: SeriesBasis = "azure_usage_estimate"
    basis_text = BASIS_TEXT["azure_usage_estimate"]
    price_basis = "pay-as-you-go list price"
    exclusions = "Reservations and credits are excluded."
    pool_excluded = frozenset({"openai"})
    line_type = CloudDayLine
    enabled = True

    def __init__(self) -> None:
        self.windows: list[SyncWindow] = []

    def load_prices(self) -> None:
        pass

    def status(self) -> dict[str, object]:
        return {
            "subscriptions": 1,
            "summary": "One subscription.",
            "details": ["Read for the test."],
        }

    def sync(self, window: SyncWindow, now: Callable[[], datetime]) -> CloudCollection:
        self.windows.append(window)
        lines = [
            CloudDayLine(
                cloud="azure",
                day=day,
                service=service,
                component="hours",
                resource_id=f"{service}-1",
                region="eastus",
                quantity=Decimal(24),
                unit="hour",
                unit_usd=Decimal("0.5"),
                amount_usd=Decimal(usd),
                formula="24 hours at the list price",
            )
            for day in days_in(window)
            for service, usd in (("vm", "12"), ("openai", "3"))
        ]
        return CloudCollection(lines=lines, notes=["Azure was read for the test."])

    def service_notes(self, services: Iterable[str]) -> list[str]:
        return ["Virtual machines are priced as pay-as-you-go hours."] if "vm" in services else []


def test_a_second_cloud_gets_routes_pools_and_a_forecast_without_any_other_change(
    tmp_path: Path,
) -> None:
    fake = FakeAzure()
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        aws=AwsSettings(),
        cloud_providers=[fake],
    )
    window = {"start": "2026-11-01", "end": "2026-11-21"}
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.get("/platform/cloud").json() == [{"id": "azure", "label": "Azure"}]
        # AWS stays off; the other cloud answers the same routes
        assert client.get("/platform/cloud/aws/status").json() == {"enabled": False}
        assert client.get("/platform/aws/status").json() == {"enabled": False}
        status = client.get("/platform/cloud/azure/status").json()
        assert status["label"] == "Azure" and status["subscriptions"] == 1
        assert (
            status["basis"] == "Azure usage estimate at pay-as-you-go list price; not an invoice."
        )

        synced = client.post("/platform/cloud/azure/sync", json={"window": window}, headers=admin)
        assert synced.status_code == 200, synced.text
        assert synced.json()["lines"] == 40 and synced.json()["notes"] == [
            "Azure was read for the test."
        ]
        assert fake.windows == [SyncWindow(start=date(2026, 11, 1), end=date(2026, 11, 21))]
        assert client.get("/platform/cloud/azure/status").json()["days_covered"] == [
            "2026-11-01",
            "2026-11-20",
        ]

        estimates = client.post("/platform/cloud/azure/estimates", json=window, headers=admin)
        body = estimates.json()
        assert body["totals"] == {
            "openai": {"known_usd": "60", "unpriced_lines": 0},
            "vm": {"known_usd": "240", "unpriced_lines": 0},
        }
        assert {line["cloud"] for line in body["lines"]} == {"azure"}
        assert body["notes"][:3] == [
            "Azure usage estimate at pay-as-you-go list price: not an invoice and not billed cost.",
            "Reservations and credits are excluded.",
            "A line with no price is unavailable, not zero, and is left out of totals.",
        ]
        assert body["notes"][3] == "Virtual machines are priced as pay-as-you-go hours."

        # forecast: a series per service, filed under the cloud's own basis
        forecast = client.post(
            "/platform/forecast/series", json={"horizon_days": 7}, headers=admin
        ).json()
        series = {item["id"]: item for item in forecast["series"]}
        assert set(series) == {"azure:openai", "azure:vm"}
        assert series["azure:vm"]["label"] == "Azure vm"
        assert series["azure:vm"]["basis"] == "azure_usage_estimate"
        assert series["azure:vm"]["basis_text"].startswith("Azure usage at pay-as-you-go")
        assert series["azure:vm"]["forecast"]["total_usd"] == "84.00"

        # shared cost: a pool per service, except the one the cloud says is counted elsewhere
        day = {"start": "2026-12-01", "end": "2026-12-02"}
        assert (
            client.post(
                "/platform/cloud/azure/sync", json={"window": day}, headers=admin
            ).status_code
            == 200
        )
        for kind in ("model", "database"):
            assert (
                client.post(
                    f"/platform/sync/{kind}", json={"window": day}, headers=admin
                ).status_code
                == 200
            )
        shared = client.post("/platform/allocations?scope=shared", json=day, headers=admin).json()
        assert shared["pool_total_usd"] == "12.000000"


class PartlyPriced(FakeAzure):
    """vm is priced every day; openai has one line with no price every day; disk has no price."""

    def sync(self, window: SyncWindow, now: Callable[[], datetime]) -> CloudCollection:
        collection = super().sync(window, now)
        for day in days_in(window):
            for service, usd in (("openai", None), ("disk", None)):
                collection.lines.append(
                    CloudDayLine(
                        cloud="azure",
                        day=day,
                        service=service,
                        component="gb",
                        resource_id=f"{service}-unpriced",
                        region="eastus",
                        quantity=Decimal(1),
                        unit="gb",
                        amount_usd=usd,
                        formula="no list price found",
                    )
                )
        return collection


def test_a_service_with_unpriced_lines_is_forecast_as_a_floor_and_never_dropped(
    tmp_path: Path,
) -> None:
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        aws=AwsSettings(),
        cloud_providers=[PartlyPriced()],
    )
    window = {"start": "2026-11-01", "end": "2026-11-21"}
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        client.post("/platform/cloud/azure/sync", json={"window": window}, headers=admin)
        forecast = client.post(
            "/platform/forecast/series", json={"horizon_days": 7}, headers=admin
        ).json()
        series = {item["id"]: item for item in forecast["series"]}
        # priced every day: unchanged, no mark
        assert series["azure:vm"]["label"] == "Azure vm"
        assert series["azure:vm"]["forecast"]["priced_part_only"] is False
        # an unpriced line every day used to leave no forecast at all; now the priced part is
        # forecast and plainly marked
        openai = series["azure:openai"]
        assert openai["label"] == "Azure openai (priced part only)"
        assert openai["forecast"]["status"] == "available"
        assert openai["forecast"]["priced_part_only"] is True
        assert openai["forecast"]["history_unpriced_lines"] == 20
        assert "not in this figure" in openai["basis_text"]
        assert "floor" in " ".join(openai["forecast"]["notes"])
        # nothing priced at all: no figure, and the page is told why
        assert "azure:disk" not in series
        assert any(
            "Azure disk: none of its 20 lines has a list price" in n for n in forecast["notes"]
        )


def two_clouds(tmp_path: Path, aws: AwsSettings) -> tuple[FakeAzure, TestClient]:
    fake = FakeAzure()
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: NOW,
        aws=aws,
        aws_session=aws_session(),
        cloud_providers=[fake],
    )
    return fake, TestClient(app, base_url=ORIGIN)


def test_one_page_can_sync_and_show_every_cloud_at_once(tmp_path: Path) -> None:
    fake, client = two_clouds(tmp_path, enabled(tmp_path))
    with client:
        admin = login(client, "alice")
        assert client.get("/platform/cloud").json() == [
            {"id": "aws", "label": "AWS"},
            {"id": "azure", "label": "Azure"},
        ]
        synced = client.post("/platform/cloud/sync", json={"window": WINDOW}, headers=admin)
        assert synced.status_code == 200, synced.text
        results = synced.json()["results"]
        assert results["aws"]["lines"] == 1 and results["azure"]["lines"] == 2
        assert fake.windows == [SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))]

        body = client.post("/platform/cloud/estimates", json=WINDOW, headers=admin).json()
        assert body["clouds"] == [{"id": "aws", "label": "AWS"}, {"id": "azure", "label": "Azure"}]
        # one list, every line says which cloud it is from, and the clouds are never added
        assert [(line["cloud"], line["service"]) for line in body["lines"]] == [
            ("aws", "ec2"),
            ("azure", "openai"),
            ("azure", "vm"),
        ]
        assert [(row["label"], row["service"], row["known_usd"]) for row in body["totals"]] == [
            ("AWS", "ec2", "6.000000"),
            ("Azure", "openai", "3"),
            ("Azure", "vm", "12"),
        ]
        assert "Each cloud is its own figure; they are not added together." in body["notes"]
        assert any(note.startswith("AWS usage estimate at on-demand") for note in body["notes"])
        assert any(
            note.startswith("Azure usage estimate at pay-as-you-go") for note in body["notes"]
        )
        assert body["days_with_estimates"] == 1 and body["days_in_window"] == 1

        # the shared cost the allocation sees is the sum of each cloud's own pools
        for kind in ("model", "database"):
            client.post(f"/platform/sync/{kind}", json={"window": WINDOW}, headers=admin)
        shared = client.post(
            "/platform/allocations?scope=shared", json=WINDOW, headers=admin
        ).json()
        assert (
            shared["pool_total_usd"] == "18.000000"
        )  # AWS ec2 6 + Azure vm 12; openai is excluded


def test_one_cloud_failing_to_sync_does_not_hide_the_others(tmp_path: Path) -> None:
    # AWS is on but has no price catalog, so its sync is refused; Azure still runs
    fake, client = two_clouds(tmp_path, AwsSettings(enabled=True, regions=[REGION]))
    with client:
        admin = login(client, "alice")
        synced = client.post("/platform/cloud/sync", json={"window": WINDOW}, headers=admin)
        assert synced.status_code == 200
        results = synced.json()["results"]
        assert (
            results["aws"]["status_code"] == 409
            and "No AWS price catalog" in results["aws"]["error"]
        )
        assert results["azure"]["lines"] == 2
        # the same refusal, asked for on its own, is still a 409
        alone = client.post("/platform/cloud/aws/sync", json={"window": WINDOW}, headers=admin)
        assert alone.status_code == 409
        # and a window that is not allowed is refused before any cloud runs
        open_day = {"start": "2026-12-03", "end": "2026-12-04"}
        refused = client.post("/platform/cloud/sync", json={"window": open_day}, headers=admin)
        assert refused.status_code == 422
        assert len(fake.windows) == 1


def test_the_combined_routes_say_so_when_no_cloud_is_enabled(tmp_path: Path) -> None:
    with TestClient(app_with(tmp_path, aws=AwsSettings()), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        for path, body in (("sync", {"window": WINDOW}), ("estimates", WINDOW)):
            response = client.post(f"/platform/cloud/{path}", json=body, headers=admin)
            assert response.status_code == 404
            detail = response.json()["detail"]
            assert detail.startswith("No cloud estimates are enabled.")
            for setting in ("AWS", "AZURE", "GCP"):
                assert f"SEMOSS_COST_{setting}_ENABLED=true" in detail
