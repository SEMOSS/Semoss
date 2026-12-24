import json
import sys
import time
import types
from datetime import date
from decimal import Decimal
from typing import Any

import httpx
import pytest
from azure_fakes import (
    OTHER_SUB,
    SUB,
    FakeArm,
    day,
    estate,
    hourly,
    metric,
    rid,
    sample_book,
    series,
)

from semoss_cost.azure_usage import (
    ArmError,
    AzureCollection,
    AzureCollector,
    AzureSettings,
    HttpArmClient,
    default_token_provider,
    mask_ids,
    service_notes,
)
from semoss_cost.semoss_usage import SyncWindow

WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))
GIB = 1024**3
VM_KIND = "Microsoft.Compute/virtualMachines"


def collect(client: Any, *, book: Any = None, **changes: Any) -> AzureCollection:
    settings = AzureSettings(
        enabled=True, subscriptions=changes.pop("subscriptions", [SUB]), **changes
    )
    return AzureCollector(settings, book or sample_book(), client).collect(WINDOW)


def vm(name: str, size: str = "Standard_D2s_v5", **props: Any) -> dict[str, Any]:
    body = {"hardwareProfile": {"vmSize": size}, "storageProfile": {"osDisk": {"osType": "Linux"}}}
    top = {k: props.pop(k) for k in ("tags", "location") if k in props}
    return {
        "id": rid(VM_KIND, name),
        "name": name,
        "location": top.get("location", "eastus"),
        "tags": top.get("tags", {}),
        "properties": {**body, **props},
    }


def cpu(hours: int = 24) -> dict[str, Any]:
    return metric(series(hourly(day(1), hours)))


def amounts(result: AzureCollection, service: str) -> dict[str, Decimal | None]:
    return {
        f"{line.resource_id}|{line.component}": line.amount_usd
        for line in result.lines
        if line.service == service
    }


def test_a_virtual_machine_is_the_hours_it_reported_times_its_list_price() -> None:
    client = estate(vms=[vm("vm1")], metrics={rid(VM_KIND, "vm1"): cpu()})
    result = collect(client)
    [line] = result.lines
    assert (line.cloud, line.service, line.resource_id, line.region) == (
        "azure",
        "vm",
        "rg1/vm1",
        "eastus",
    )
    assert line.component == "Standard_D2s_v5 Linux"
    assert (line.quantity, line.unit) == (Decimal(24), "hours")
    assert line.amount_usd == Decimal("2.304")
    assert line.formula == "24 running hours x $0.096 = $2.304000"
    assert result.complete and not result.notes
    [call] = client.metric_calls()
    assert call["metricnames"] == "Percentage CPU" and call["aggregation"] == "count"
    assert call["interval"] == "PT1H"
    assert call["timespan"] == "2026-12-01T00:00:00Z/2026-12-02T00:00:00Z"
    assert "$filter" not in call


def test_only_hours_with_samples_count_and_a_silent_machine_has_no_lines() -> None:
    sparse = metric(
        series(
            [
                {"timeStamp": day(1).isoformat(), "count": 60.0},
                {"timeStamp": day(1).replace(hour=1).isoformat(), "count": 0.0},
                {"timeStamp": day(1).replace(hour=2).isoformat(), "count": None},
                {"timeStamp": day(1).replace(hour=3).isoformat(), "count": 60.0},
            ]
        )
    )
    client = estate(
        vms=[vm("a"), vm("b")],
        metrics={rid(VM_KIND, "a"): sparse, rid(VM_KIND, "b"): metric()},
    )
    result = collect(client)
    assert [(row.resource_id, row.quantity) for row in result.lines] == [("rg1/a", Decimal(2))]


def test_windows_spot_and_hybrid_benefit_change_the_price_used() -> None:
    windows = vm("win", storageProfile={"osDisk": {"osType": "Windows"}})
    hybrid = vm(
        "hybrid", storageProfile={"osDisk": {"osType": "Windows"}}, licenseType="Windows_Server"
    )
    spot = vm("spot", priority="Spot")
    client = estate(
        vms=[windows, hybrid, spot],
        metrics={rid(VM_KIND, n): cpu(hours=10) for n in ("win", "hybrid", "spot")},
    )
    found = {row.resource_id: row for row in collect(client).lines}
    assert found["rg1/win"].amount_usd == Decimal("1.88") and found["rg1/win"].component.endswith(
        "Windows"
    )
    assert found["rg1/hybrid"].amount_usd == Decimal("0.96")
    assert found["rg1/hybrid"].component.endswith("Windows (Hybrid Benefit)")
    assert found["rg1/spot"].amount_usd == Decimal("0.20266")
    assert found["rg1/spot"].component.endswith("Spot")


def test_a_size_or_region_with_no_price_is_unavailable_never_zero() -> None:
    client = estate(
        vms=[vm("odd", "Standard_Z9"), vm("far", location="norwayeast")],
        metrics={rid(VM_KIND, n): cpu(hours=5) for n in ("odd", "far")},
    )
    result = collect(client)
    assert [row.amount_usd for row in result.lines] == [None, None]
    assert all(row.unit_usd is None and "x $" not in row.formula for row in result.lines)
    assert any("standard_z9" in note for note in result.notes)
    assert any("norwayeast" in note for note in result.notes)


def test_a_scale_set_counts_instance_hours_and_skips_flexible_ones() -> None:
    kind = "Microsoft.Compute/virtualMachineScaleSets"
    uniform = {
        "id": rid(kind, "nodes"),
        "name": "nodes",
        "location": "eastus",
        "sku": {"name": "Standard_D2s_v5", "capacity": 2},
        "properties": {
            "orchestrationMode": "Uniform",
            "virtualMachineProfile": {"storageProfile": {"osDisk": {"osType": "Linux"}}},
        },
    }
    flexible = {**uniform, "id": rid(kind, "flex"), "name": "flex"}
    flexible["properties"] = {"orchestrationMode": "Flexible"}
    client = estate(
        scale_sets=[uniform, flexible],
        metrics={
            rid(kind, "nodes"): metric(
                series(hourly(day(1), 24), vmname="nodes_0"),
                series(hourly(day(1), 12), vmname="nodes_1"),
            )
        },
    )
    [line] = collect(client).lines
    assert (line.quantity, line.unit) == (Decimal(36), "instance hours")
    assert line.amount_usd == Decimal("3.456") and line.component.endswith("(scale set)")
    [call] = client.metric_calls()  # the flexible set's machines are read as machines
    assert call["$filter"] == "VMName eq '*'" and call["top"] == "500"


def test_a_scale_set_that_may_have_lost_instances_says_so() -> None:
    kind = "Microsoft.Compute/virtualMachineScaleSets"
    big = {
        "id": rid(kind, "big"),
        "name": "big",
        "location": "eastus",
        "sku": {"name": "Standard_D2s_v5"},
        "properties": {"orchestrationMode": "Uniform"},
    }
    many = metric(*[series(hourly(day(1), 1), vmname=f"i{n}") for n in range(500)])
    result = collect(estate(scale_sets=[big], metrics={rid(kind, "big"): many}))
    assert any("may be missing some" in note for note in result.notes)


def disk(name: str, sku: str, size: int, created: str = "2026-01-01T00:00:00Z") -> dict[str, Any]:
    return {
        "id": rid("Microsoft.Compute/disks", name),
        "name": name,
        "location": "eastus",
        "sku": {"name": sku},
        "properties": {"diskSizeGB": size, "timeCreated": created},
    }


def test_a_managed_disk_costs_its_tier_whether_or_not_it_is_attached() -> None:
    client = estate(
        disks=[
            disk("os", "Premium_LRS", 100),
            disk("data", "StandardSSD_LRS", 100),
            disk("new", "Premium_LRS", 100, created="2026-12-05T00:00:00Z"),
            disk("fast", "PremiumV2_LRS", 100),
        ]
    )
    result = collect(client)
    found = amounts(result, "disk")
    assert found["rg1/os|Premium_LRS P10"] == Decimal("0.635806")  # $19.71 over 31 days
    assert found["rg1/data|StandardSSD_LRS E10"] == Decimal("0.309677")
    assert not any("rg1/new" in key for key in found)  # created after the window
    assert found["rg1/fast|PremiumV2_LRS"] is None
    assert any("PremiumV2_LRS disk is not priced" in note for note in result.notes)
    line = next(row for row in result.lines if row.resource_id == "rg1/os")
    assert line.formula == "100 GB disk billed as P10 / 31 days of a month x $19.71 = $0.635806"


def account(name: str, **changes: Any) -> dict[str, Any]:
    body = {
        "id": rid("Microsoft.Storage/storageAccounts", name),
        "name": name,
        "location": "eastus",
        "kind": "StorageV2",
        "sku": {"name": "Standard_LRS"},
        "properties": {"accessTier": "Hot"},
    }
    return {**body, **changes}


def blob_metric(name: str, *tiers: tuple[str, float]) -> dict[str, dict[str, Any]]:
    path = rid("Microsoft.Storage/storageAccounts", name) + "/blobServices/default"
    return {
        path: metric(
            *[
                series(
                    hourly(day(1), 24, key="average", value=gib * GIB),
                    tier=tier,
                    blobtype="BlockBlob",
                )
                for tier, gib in tiers
            ]
        )
    }


def test_blob_capacity_is_the_daily_average_priced_by_tier_and_account_redundancy() -> None:
    client = estate(
        accounts=[account("data")],
        metrics=blob_metric("data", ("Hot", 100), ("Cool", 50), ("Untiered", 10)),
    )
    result = collect(client)
    found = {row.component: row for row in result.lines}
    # untiered blobs bill at the account's default tier, so they add to the Hot series
    assert found["Hot LRS capacity"].quantity == Decimal("110")
    assert found["Hot LRS capacity"].amount_usd == Decimal("0.073806")  # 110 GB x $0.0208 / 31
    assert found["Cool LRS capacity"].quantity == Decimal("50")
    assert found["Cool LRS capacity"].amount_usd is not None
    [call] = client.metric_calls()
    assert call["metricnames"] == "BlobCapacity" and call["aggregation"] == "average"
    assert call["$filter"] == "BlobType eq 'BlockBlob' and Tier eq '*'"


def test_blob_accounts_that_this_estimate_cannot_price_are_named_not_guessed() -> None:
    client = estate(
        accounts=[
            account("lake", properties={"isHnsEnabled": True}),
            account("files", kind="FileStorage"),
            account("fast", kind="StorageV2", sku={"name": "Premium_LRS"}),
            account("old", kind="Storage"),
        ]
    )
    result = collect(client)
    assert not result.lines
    for name, reason in (
        ("lake", "Data Lake"),
        ("files", "FileStorage"),
        ("fast", "premium"),
        ("old", "general purpose v2"),
    ):
        assert any(
            f"Storage account {name} is not estimated" in n and reason in n for n in result.notes
        )
    assert not client.metric_calls()


def test_a_blob_tier_with_no_price_is_unavailable() -> None:
    client = estate(accounts=[account("odd")], metrics=blob_metric("odd", ("Premium", 5)))
    [line] = collect(client).lines
    assert line.amount_usd is None and line.note is not None


def server(
    name: str, size: str, tier: str, *, ha: str = "Disabled", gb: int = 128, **extra: Any
) -> dict[str, Any]:
    return {
        "id": rid("Microsoft.DBforPostgreSQL/flexibleServers", name),
        "name": name,
        "location": "eastus",
        "sku": {"name": size, "tier": tier},
        "properties": {"storage": {"storageSizeGB": gb}, "highAvailability": {"mode": ha}},
        "systemData": {"createdAt": "2026-01-01T00:00:00Z"},
        **extra,
    }


def test_a_flexible_server_is_vcore_hours_plus_storage_and_a_standby_doubles_both() -> None:
    pg = "Microsoft.DBforPostgreSQL/flexibleServers"
    client = estate(
        postgres=[
            server("plain", "Standard_D2ds_v4", "GeneralPurpose"),
            server("ha", "Standard_D2ds_v4", "GeneralPurpose", ha="ZoneRedundant"),
        ],
        metrics={rid(pg, "plain"): cpu(), rid(pg, "ha"): cpu()},
    )
    found = {(row.resource_id, row.component): row for row in collect(client).lines}
    compute = found[("rg1/plain", "compute Standard_D2ds_v4")]
    assert (compute.quantity, compute.unit) == (Decimal(48), "vCore hours")
    assert compute.amount_usd == Decimal("4.272")  # 2 vCores x 24 hours x $0.089
    assert compute.formula == "2 vCores x 24 running hours x $0.089 = $4.272000"
    assert found[("rg1/plain", "storage")].amount_usd == Decimal("0.474839")  # 128 GB x $0.115 / 31
    standby = found[("rg1/ha", "compute Standard_D2ds_v4")]
    assert standby.amount_usd == Decimal("8.544") and "bills the standby" in standby.formula
    assert found[("rg1/ha", "storage")].amount_usd == Decimal("0.949677")
    assert all(row.service == "postgresql" for row in found.values())


def test_a_stopped_server_still_pays_for_storage_and_burstable_is_per_server_hour() -> None:
    my = "Microsoft.DBforMySQL/flexibleServers"
    stopped = {
        **server("idle", "Standard_B2ms", "Burstable", gb=20),
        "id": rid(my, "idle"),
    }
    running = {**server("busy", "Standard_B2ms", "Burstable", gb=20), "id": rid(my, "busy")}
    client = estate(
        mysql=[stopped, running],
        metrics={rid(my, "busy"): cpu(hours=12)},
    )
    found = {(row.resource_id, row.component): row for row in collect(client).lines}
    assert ("rg1/idle", "compute Standard_B2ms") not in found  # no samples: it was not running
    assert found[("rg1/idle", "storage")].amount_usd == Decimal("0.074194")  # 20 GB x $0.115 / 31
    busy = found[("rg1/busy", "compute Standard_B2ms")]
    assert (busy.quantity, busy.unit) == (Decimal(12), "hours")
    assert busy.amount_usd == Decimal("1.632") and busy.service == "mysql"


def test_a_server_size_with_no_price_is_unavailable_but_its_storage_is_still_priced() -> None:
    pg = "Microsoft.DBforPostgreSQL/flexibleServers"
    client = estate(
        postgres=[server("new", "Standard_D2ds_v9", "GeneralPurpose")],
        metrics={rid(pg, "new"): cpu(hours=3)},
    )
    by_part = {row.component: row for row in collect(client).lines}
    assert by_part["compute Standard_D2ds_v9"].amount_usd is None
    assert by_part["storage"].amount_usd == Decimal("0.474839")


def test_tag_and_location_filters_decide_what_is_read() -> None:
    tagged = vm("tagged", tags={"team": "ml"})
    other = vm("other", tags={"team": "web"})
    away = vm("away", tags={"team": "ml"}, location="westeurope")
    client = estate(
        vms=[tagged, other, away],
        metrics={rid(VM_KIND, n): cpu(2) for n in ("tagged", "other", "away")},
    )
    assert {row.resource_id for row in collect(client, tag=("team", "ml")).lines} == {
        "rg1/tagged",
        "rg1/away",
    }
    assert {row.resource_id for row in collect(client, locations=["eastus"]).lines} == {
        "rg1/tagged",
        "rg1/other",
    }
    assert {
        row.resource_id for row in collect(client, tag=("team", "ml"), locations=["eastus"]).lines
    } == {"rg1/tagged"}


def test_a_list_that_pages_is_read_to_the_end() -> None:
    first = f"/subscriptions/{SUB}/providers/{VM_KIND}"
    link = f"https://management.azure.com{first}?$skiptoken=abc"
    client = FakeArm(
        {
            first: {"value": [vm("one")], "nextLink": link},
            link: {"value": [vm("two")]},
            **{
                f"/subscriptions/{SUB}/providers/{p}": {"value": []}
                for p in (
                    "Microsoft.Compute/virtualMachineScaleSets",
                    "Microsoft.Compute/disks",
                    "Microsoft.Storage/storageAccounts",
                    "Microsoft.DBforPostgreSQL/flexibleServers",
                    "Microsoft.DBforMySQL/flexibleServers",
                )
            },
            rid(VM_KIND, "one") + "/providers/microsoft.insights/metrics": cpu(1),
            rid(VM_KIND, "two") + "/providers/microsoft.insights/metrics": cpu(2),
        }
    )
    assert sorted(row.resource_id for row in collect(client).lines) == ["rg1/one", "rg1/two"]
    assert [t for t, _ in client.calls].count(link) == 1


def test_one_service_failing_never_hides_the_others_and_never_names_the_subscription() -> None:
    disks = f"/subscriptions/{SUB}/providers/Microsoft.Compute/disks"
    client = estate(vms=[vm("vm1")], metrics={rid(VM_KIND, "vm1"): cpu(2)})
    client.routes[disks] = ArmError(403, "AuthorizationFailed")
    client.routes[f"/subscriptions/{SUB}/providers/Microsoft.Storage/storageAccounts"] = (
        RuntimeError("boom")
    )
    result = collect(client)
    assert [row.service for row in result.lines] == ["vm"]
    assert (
        "Managed disks in subscription ...5555 was not estimated: AuthorizationFailed"
        in result.notes
    )
    assert "Blob storage in subscription ...5555 was not estimated: the call failed" in result.notes
    assert "RuntimeError" not in " ".join(result.notes)
    assert SUB not in json.dumps(result.model_dump(mode="json"))


def test_each_subscription_is_read_and_a_missing_one_is_one_note() -> None:
    second = estate(sub=OTHER_SUB, vms=[vm("two")])
    first = estate(vms=[vm("one")], metrics={rid(VM_KIND, "one"): cpu(1)})
    first.routes.update(second.routes)
    # the second subscription is listed too, and nothing in it is a problem
    result = collect(first, subscriptions=[SUB, OTHER_SUB])
    assert {row.resource_id for row in result.lines} == {"rg1/one"}
    third = collect(FakeArm(), subscriptions=[SUB])
    assert len(third.notes) == 6 and all("NotFound" in n for n in third.notes)


def test_a_sync_that_runs_out_of_time_says_what_it_did_not_read() -> None:
    class Clock:
        now = 0.0

        def __call__(self) -> float:
            return self.now

    clock = Clock()

    def slow(params: Any) -> dict[str, Any]:
        clock.now = 100.0
        return cpu(2)

    client = estate(vms=[vm("a"), vm("b")], metrics={rid(VM_KIND, "a"): slow})
    settings = AzureSettings(enabled=True, subscriptions=[SUB], sync_seconds=10)
    result = AzureCollector(settings, sample_book(), client, clock=clock).collect(WINDOW)
    assert not result.complete and not result.lines
    assert result.notes[0].startswith("The sync stopped after 10 seconds")
    assert "Virtual machines in subscription ...5555" in result.not_reached
    assert "Managed disks in subscription ...5555" in result.not_reached
    assert result.kept_services == ["blob", "disk", "mysql", "postgresql", "vm"]


def test_subscription_ids_are_masked_wherever_a_line_or_note_could_carry_one() -> None:
    odd = vm("11111111-2222-3333-4444-000000000000")
    client = estate(
        vms=[odd], metrics={rid(VM_KIND, "11111111-2222-3333-4444-000000000000"): cpu(1)}
    )
    [line] = collect(client).lines
    assert line.resource_id == "rg1/<id>" and line.resource_name == "<id>"
    assert mask_ids(f"/subscriptions/{SUB}/x") == "/subscriptions/<id>/x"
    result = AzureCollection(notes=[f"failed for {SUB}"])
    assert result.notes == ["failed for <id>"]


def test_service_notes_cover_only_the_services_present() -> None:
    assert service_notes([]) == []
    notes = service_notes(["blob", "vm", "mysql"])
    assert len(notes) == 3 and notes[0].startswith("Virtual machines")
    assert "Lake Storage" in notes[1] and notes[2].startswith("MySQL")


# ---------------------------------------------------------------------------------- settings


def test_settings_are_off_unless_enabled_and_are_checked_when_on() -> None:
    assert AzureSettings.from_env({}) == AzureSettings()
    on = {
        "SEMOSS_COST_AZURE_ENABLED": "true",
        "SEMOSS_COST_AZURE_SUBSCRIPTIONS": SUB.upper() + f", {OTHER_SUB}",
    }
    settings = AzureSettings.from_env(on)
    assert settings.enabled and settings.subscriptions == [SUB, OTHER_SUB]
    full = AzureSettings.from_env(
        {
            **on,
            "SEMOSS_COST_AZURE_LOCATIONS": "EastUS, westeurope",
            "SEMOSS_COST_AZURE_TAG": "team=ml",
            "SEMOSS_COST_AZURE_PRICE_FILE": "/tmp/p.json",
            "SEMOSS_COST_AZURE_PRICE_API": "true",
            "SEMOSS_COST_AZURE_ARM_URL": "https://management.azure.cn/",
            "SEMOSS_COST_AZURE_SYNC_SECONDS": "30",
        }
    )
    assert full.locations == ["eastus", "westeurope"] and full.tag == ("team", "ml")
    assert full.price_api and full.sync_seconds == 30
    assert full.arm_url == "https://management.azure.cn"
    for bad in (
        {"SEMOSS_COST_AZURE_ENABLED": "yes"},
        {"SEMOSS_COST_AZURE_ENABLED": "true"},
        {**on, "SEMOSS_COST_AZURE_SUBSCRIPTIONS": "not-a-guid"},
        {**on, "SEMOSS_COST_AZURE_LOCATIONS": "east us"},
        {**on, "SEMOSS_COST_AZURE_TAG": "novalue"},
        {**on, "SEMOSS_COST_AZURE_PRICE_API": "maybe"},
        {**on, "SEMOSS_COST_AZURE_SYNC_SECONDS": "5"},
        {**on, "SEMOSS_COST_AZURE_ARM_URL": "http://management.azure.com"},
    ):
        with pytest.raises(ValueError):
            AzureSettings.from_env(bad)


# ---------------------------------------------------------------------------- the HTTP client


def arm_client(handler: Any, **kwargs: Any) -> HttpArmClient:
    return HttpArmClient(
        lambda: "tok",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep=lambda seconds: None,
        **kwargs,
    )


def test_the_client_sends_a_bearer_token_to_its_own_address_only() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"value": [1]})

    client = arm_client(handler)
    assert client.get("/subscriptions/x/providers/y", {"api-version": "1"}) == {"value": [1]}
    assert (
        str(seen[0].url) == "https://management.azure.com/subscriptions/x/providers/y?api-version=1"
    )
    assert seen[0].headers["Authorization"] == "Bearer tok"
    client.get("https://management.azure.com/next?token=z")
    with pytest.raises(ArmError) as refused:
        client.get("https://attacker.example/steal")
    assert refused.value.code == "UnexpectedLink" and len(seen) == 2


def test_the_client_retries_busy_answers_and_reports_only_the_error_code() -> None:
    answers = [
        httpx.Response(429, headers={"Retry-After": "soon"}),
        httpx.Response(
            403,
            json={"error": {"code": "AuthorizationFailed", "message": f"no access to {SUB}"}},
        ),
    ]
    client = arm_client(lambda request: answers.pop(0))
    with pytest.raises(ArmError) as failed:
        client.get("/subscriptions/x")
    assert failed.value.status == 403 and failed.value.code == "AuthorizationFailed"
    assert SUB not in str(failed.value)


def test_a_failure_without_a_usable_code_is_just_an_error() -> None:
    for response in (
        httpx.Response(500, text="<html>down</html>"),
        httpx.Response(400, json={"error": {"code": "has spaces and ' quotes"}}),
        httpx.Response(404, json=["unexpected"]),
    ):
        with pytest.raises(ArmError) as failed:
            arm_client(lambda request, r=response: r).get("/x")
        assert failed.value.code == "Error"
    assert arm_client(lambda request: httpx.Response(200, json=[1])).get("/x") == {}


# ---------------------------------------------------------------------------------- the token


def test_the_token_comes_from_the_azure_sdk_and_is_reused_until_it_expires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[str] = []
    expires = [time.time() + 3600]

    class Credential:
        def __init__(self, **options: Any) -> None:
            assert options == {"exclude_interactive_browser_credential": True}

        def get_token(self, scope: str) -> Any:
            asked.append(scope)
            return types.SimpleNamespace(token=f"t{len(asked)}", expires_on=expires[0])

    package, identity = types.ModuleType("azure"), types.ModuleType("azure.identity")
    identity.DefaultAzureCredential = Credential  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "azure", package)
    monkeypatch.setitem(sys.modules, "azure.identity", identity)
    token = default_token_provider("https://management.azure.com/")
    assert (token(), token()) == ("t1", "t1")
    assert asked == ["https://management.azure.com/.default"]
    expires[0] = time.time() + 10
    assert token() == "t1"  # cached copy was good for an hour
    expires[0] = 0
    asked.clear()
    cached_token = default_token_provider()
    assert cached_token() == "t1" and cached_token() == "t2"  # already expired: asked each time


def test_a_missing_azure_extra_is_a_clear_message(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "azure.identity", None)
    with pytest.raises(RuntimeError, match="uv sync --extra azure"):
        default_token_provider()
