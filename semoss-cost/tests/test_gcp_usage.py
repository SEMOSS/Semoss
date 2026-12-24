from collections.abc import Mapping
from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import pytest
from gcp_fakes import (
    GIB,
    OTHER,
    PROJECT,
    FakeGoogle,
    by_metric,
    day,
    metrics_url,
    points,
    project,
    sample_book,
    timeseries,
)

from semoss_cost import gcp_usage
from semoss_cost.gcp_api import COMPUTE_HOST, STORAGE_HOST, GcpApiError
from semoss_cost.gcp_usage import (
    GcpCollection,
    GcpCollector,
    GcpDayLine,
    GcpSettings,
    mask_ids,
    service_notes,
)
from semoss_cost.semoss_usage import SyncWindow

WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))
UPTIME = "compute.googleapis.com/instance/uptime"
STORED = "storage.googleapis.com/storage/total_bytes"
ZONES = f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}/zones"


def collect(client: Any, *, book: Any = None, **changes: Any) -> GcpCollection:
    settings = GcpSettings(enabled=True, projects=changes.pop("projects", [PROJECT]), **changes)
    return GcpCollector(settings, book or sample_book(), client).collect(WINDOW)


def instance(
    name: str,
    machine: str = "n2-standard-4",
    zone: str = "us-central1-a",
    ident: str = "111",
    **extra: Any,
) -> dict[str, Any]:
    return {
        "id": ident,
        "name": name,
        "zone": f"{ZONES}/{zone}",
        "machineType": f"{ZONES}/{zone}/machineTypes/{machine}",
        **extra,
    }


def up(ident: str, hours: int = 24, seconds: int = 3600) -> dict[str, Any]:
    return timeseries(points(day(1), hours, seconds), resource={"instance_id": ident})


def disk(name: str, kind: str = "pd-balanced", size: Any = "100", **extra: Any) -> dict[str, Any]:
    return {
        "name": name,
        "type": f"{ZONES}/us-central1-a/diskTypes/{kind}",
        "sizeGb": size,
        "zone": f"{ZONES}/us-central1-a",
        "creationTimestamp": "2026-01-01T00:00:00.000-08:00",
        **extra,
    }


def bucket(name: str, location: str, kind: str, **extra: Any) -> dict[str, Any]:
    return {"name": name, "location": location, "locationType": kind, **extra}


def stored(
    name: str, storage_class: str, location: str, gib: float = 100, hours: int = 24
) -> dict[str, Any]:
    return timeseries(
        points(day(1), hours, gib * GIB, key="doubleValue"),
        resource={"bucket_name": name, "location": location},
        storage_class=storage_class,
    )


def amounts(result: GcpCollection, service: str) -> dict[str, Decimal | None]:
    return {line.resource_id: line.amount_usd for line in result.lines if line.service == service}


# ----------------------------------------------------------------------------- instances


def test_an_instance_is_the_hours_it_was_up_times_its_vcpu_and_memory_list_prices() -> None:
    client = project(
        instances=[instance("web1")],
        uptime=[up("111")],
        machine_types={("us-central1-a", "n2-standard-4"): (4, 16384)},
    )
    result = collect(client)
    [line] = result.lines
    assert (line.cloud, line.service, line.resource_id, line.region) == (
        "gcp",
        "compute",
        "us-central1-a/web1",
        "us-central1",
    )
    assert line.component == "n2-standard-4 on-demand" and line.day == date(2026, 12, 1)
    assert (line.quantity, line.unit) == (Decimal("24.0000"), "hours")
    # 4 vCPU x $0.03 + 16 GB x $0.004 = $0.184 an hour, for 24 hours
    assert line.unit_usd == Decimal("0.184000") and line.amount_usd == Decimal("4.416000")
    assert line.formula == ("24.0000 running hours x (4 vCPU x $0.03 + 16 GB x $0.004) = $4.416000")
    assert result.complete and result.notes == []


def test_the_monitoring_query_is_one_read_only_call_per_project_and_metric() -> None:
    client = project(
        instances=[instance("a"), instance("b", ident="222")],
        uptime=[up("111"), up("222")],
        machine_types={("us-central1-a", "n2-standard-4"): (4, 16384)},
    )
    collect(client)
    [params] = client.called(metrics_url())[:1]
    assert params["filter"] == f'metric.type = "{UPTIME}"'
    assert params["interval.startTime"] == "2026-12-01T00:00:00Z"
    assert params["interval.endTime"] == "2026-12-02T00:00:00Z"
    assert params["aggregation.alignmentPeriod"] == "3600s"
    assert params["aggregation.perSeriesAligner"] == "ALIGN_SUM"
    # two instances of one type: the machine type is read from Google once
    assert len(client.called(f"{ZONES}/us-central1-a/machineTypes/n2-standard-4")) == 1
    assert len(client.called(metrics_url())) == 2  # uptime and stored bytes, nothing per instance


def test_partial_hours_count_as_fractions_and_a_silent_instance_has_no_lines() -> None:
    client = project(
        instances=[
            instance("web1"),
            instance("stopped", ident="222"),
            instance("zero", ident="333"),
        ],
        uptime=[up("111", hours=2, seconds=1800), up("333", seconds=0)],
        machine_types={("us-central1-a", "n2-standard-4"): (4, 16384)},
    )
    result = collect(client)
    [line] = result.lines
    assert line.quantity == Decimal("1.0000") and line.amount_usd == Decimal("0.184000")


def test_spot_and_preemptible_instances_use_the_spot_price() -> None:
    spot = instance("spot", zone="us-east1-b", scheduling={"provisioningModel": "SPOT"})
    old = instance("old", zone="us-east1-b", ident="222", scheduling={"preemptible": True})
    client = project(
        instances=[spot, old],
        uptime=[up("111"), up("222")],
        machine_types={("us-east1-b", "n2-standard-4"): (4, 16384)},
    )
    client.routes[
        f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}/zones/us-east1-b/machineTypes/n2-standard-4"
    ] = {
        "guestCpus": 4,
        "memoryMb": 16384,
    }
    result = collect(client)
    # 4 x $0.009 + 16 x $0.0012 = $0.0552 an hour
    assert {line.component for line in result.lines} == {"n2-standard-4 Spot"}
    assert {line.amount_usd for line in result.lines} == {Decimal("1.324800")}


def test_custom_machine_types_are_sized_from_their_names_without_asking_google() -> None:
    client = project(
        instances=[
            instance("c1", "custom-4-8192", "us-west1-a", "1"),
            instance("c2", "n2-custom-2-4096", "us-west1-a", "2"),
            instance("c3", "custom-2-13312-ext", "us-west1-a", "3"),
        ],
        uptime=[up("1"), up("2"), up("3")],
    )
    result = collect(client)
    by_name = {line.resource_name: line for line in result.lines}
    assert by_name["c1"].amount_usd == Decimal("4.032000")  # 4 x 0.033 + 8 x 0.0045, 24 hours
    assert by_name["c2"].amount_usd == Decimal("2.016000")  # 2 x 0.033 + 4 x 0.0045
    assert by_name["c3"].amount_usd is None
    assert "could not be read" in str(by_name["c3"].note)
    assert not any("machineTypes" in url for url, _ in client.calls)


def test_shared_core_and_unknown_sizes_and_missing_prices_are_unavailable_never_zero() -> None:
    client = project(
        instances=[
            instance("tiny", "e2-medium", ident="1"),
            instance("micro", "f1-micro", ident="2"),
            instance("far", "n2-standard-2", "europe-west1-b", "3"),
            instance("odd", "n2-standard-8", ident="4"),
        ],
        uptime=[up("1"), up("2"), up("3"), up("4")],
        machine_types={("europe-west1-b", "n2-standard-2"): (2, 8192)},
    )
    client.routes[f"{ZONES}/us-central1-a/machineTypes/n2-standard-8"] = {"guestCpus": "many"}
    result = collect(client)
    by_name = {line.resource_name: line for line in result.lines}
    assert all(line.amount_usd is None and line.unit_usd is None for line in by_name.values())
    assert "shared-core or unknown type" in str(by_name["tiny"].note)
    assert "e2-medium" in str(by_name["tiny"].note) and "f1-micro" in str(by_name["micro"].note)
    assert by_name["far"].note == (
        "No vm_core price for n2|ondemand in europe-west1 in the price catalog"
    )
    assert "size of machine type n2-standard-8 could not be read" in str(by_name["odd"].note)
    assert len(result.notes) == 4 and all(
        n in result.notes for n in (line.note for line in result.lines)
    )
    assert by_name["tiny"].quantity == Decimal("24.0000")  # the hours are still shown


def test_a_machine_type_google_will_not_describe_costs_only_that_instances_price() -> None:
    client = project(
        instances=[instance("a"), instance("b", "n2-standard-2", ident="222")],
        uptime=[up("111"), up("222")],
        machine_types={("us-central1-a", "n2-standard-4"): (4, 16384)},
    )
    client.routes[f"{ZONES}/us-central1-a/machineTypes/n2-standard-2"] = GcpApiError(
        403, "PERMISSION_DENIED"
    )
    result = collect(client)
    by_name = {line.resource_name: line for line in result.lines}
    assert by_name["a"].amount_usd == Decimal("4.416000") and by_name["b"].amount_usd is None
    assert "Machine type n2-standard-2 in us-central1-a could not be read: PERMISSION_DENIED" in (
        result.notes
    )
    assert not any("was not estimated" in note for note in result.notes)


def test_instances_and_series_that_google_pages_or_garbles_are_read_defensively() -> None:
    first = {
        "items": {
            "zones/us-central1-a": {"instances": [instance("a"), "junk"]},
            "zones/us-central1-b": {"warning": {"code": "NO_RESULTS_ON_PAGE"}},
            "zones/us-central1-c": "nope",
        },
        "nextPageToken": "p2",
    }
    second = {"items": {"zones/us-central1-a": {"instances": [instance("b", ident="222")]}}}

    def instances(params: Mapping[str, str]) -> dict[str, Any]:
        return second if params.get("pageToken") == "p2" else first

    def metrics(params: Mapping[str, str]) -> dict[str, Any]:
        if params.get("pageToken") == "m2":
            return {"timeSeries": [up("222")]}
        garbled = [
            "junk",
            {"metric": "nope", "resource": {"labels": {"instance_id": "x"}}, "points": "nope"},
            {"resource": {"labels": {"instance_id": "111"}}, "points": ["x", {"interval": "x"}]},
            {"resource": {"labels": {}}, "points": []},  # no instance id
            timeseries(
                [
                    {"interval": {"endTime": "yesterday"}, "value": {"int64Value": "3600"}},
                    {
                        "interval": {"endTime": "2026-12-01T01:00:00"},
                        "value": {"int64Value": "abc"},
                    },
                    {"interval": {"endTime": "2026-12-01T02:00:00Z"}, "value": {"boolValue": True}},
                    {
                        "interval": {"endTime": "2026-12-01T03:00:00Z"},
                        "value": {"int64Value": True},
                    },
                    {
                        "interval": {"endTime": "2026-12-01T04:00:00Z"},
                        "value": {"doubleValue": 3600.0},
                    },
                    {
                        "interval": {"endTime": "2026-12-01T05:00:00"},
                        "value": {"int64Value": "3600"},
                    },
                    {"interval": {"endTime": ""}, "value": {"int64Value": "3600"}},
                ],
                resource={"instance_id": "111"},
            ),
        ]
        return {"timeSeries": garbled, "nextPageToken": "m2"}

    base = f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}"
    client = FakeGoogle(
        {
            f"{base}/aggregated/instances": instances,
            f"{base}/aggregated/disks": {},
            f"{STORAGE_HOST}/storage/v1/b": {},
            metrics_url(): metrics,
            f"{ZONES}/us-central1-a/machineTypes/n2-standard-4": {
                "guestCpus": 4,
                "memoryMb": 16384,
            },
        }
    )
    result = collect(client)
    hours = {line.resource_name: line.quantity for line in result.lines}
    assert hours == {"a": Decimal("2.0000"), "b": Decimal("24.0000")}
    assert result.complete and result.notes == []


def test_a_day_is_the_hours_that_end_inside_it() -> None:
    client = project(
        instances=[instance("web1")],
        uptime=[
            timeseries(
                points(day(1), 24, 3600) + points(day(2), 5, 3600), resource={"instance_id": "111"}
            )
        ],
        machine_types={("us-central1-a", "n2-standard-4"): (4, 16384)},
    )
    wide = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 3))
    settings = GcpSettings(enabled=True, projects=[PROJECT])
    lines = GcpCollector(settings, sample_book(), client).collect(wide).lines
    assert [(line.day, line.quantity) for line in lines] == [
        (date(2026, 12, 1), Decimal("24.0000")),
        (date(2026, 12, 2), Decimal("5.0000")),
    ]


def test_a_day_the_instance_was_not_up_has_no_line() -> None:
    client = project(
        instances=[instance("web1")],
        uptime=[up("111", hours=3)],
        machine_types={("us-central1-a", "n2-standard-4"): (4, 16384)},
    )
    wide = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 4))
    settings = GcpSettings(enabled=True, projects=[PROJECT])
    lines = GcpCollector(settings, sample_book(), client).collect(wide).lines
    assert [line.day for line in lines] == [date(2026, 12, 1)]


# ------------------------------------------------------------------------------- disks


def test_a_persistent_disk_costs_its_size_whether_or_not_it_is_attached() -> None:
    created_later = disk("later", creationTimestamp="2026-12-05T00:00:00Z")
    client = project(
        disks=[
            disk("data"),
            disk("fresh", creationTimestamp="2026-12-01T10:00:00Z"),
            disk("ssd", "pd-ssd", 50),
            created_later,
            disk("empty", size="0"),
            disk("nosize", size=None),
            disk("undated", creationTimestamp=None),
        ]
    )
    result = collect(client)
    assert amounts(result, "disk") == {
        "us-central1-a/data": Decimal("0.322581"),  # 100 GB x $0.10 / 31 days
        "us-central1-a/fresh": Decimal("0.322581"),
        "us-central1-a/ssd": Decimal("0.274194"),  # 50 GB x $0.17 / 31 days
        "us-central1-a/undated": Decimal("0.322581"),
    }
    [data] = [line for line in result.lines if line.resource_name == "data"]
    assert (data.component, data.quantity, data.unit) == ("pd-balanced", Decimal(100), "GB")
    assert data.formula == "100 GB / 31 days of a month x $0.1 = $0.322581"


def test_a_regional_disk_is_priced_for_its_region() -> None:
    regional = disk(
        "ha",
        "pd-balanced",
        100,
        region=f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}/regions/us-east1",
    )
    del regional["zone"]
    result = collect(project(disks=[regional]))
    [line] = result.lines
    assert (line.component, line.region, line.resource_id) == (
        "regional pd-balanced",
        "us-east1",
        "us-east1/ha",
    )
    assert line.amount_usd == Decimal("0.645161")  # 100 GB x $0.20 / 31 days


def test_disk_types_with_no_price_are_unavailable_and_say_why() -> None:
    untyped = disk("untyped")
    del untyped["type"]
    far = disk("far", "pd-ssd")
    far["zone"] = f"{ZONES}/europe-west4-a"
    result = collect(
        project(
            disks=[disk("fast", "pd-extreme"), disk("hyper", "hyperdisk-balanced"), untyped, far]
        )
    )
    notes = {line.resource_name: line.note for line in result.lines}
    assert all(line.amount_usd is None for line in result.lines)
    assert notes["fast"] == "No disk price for pd-extreme in us-central1 in the price catalog"
    assert notes["hyper"] == "A hyperdisk-balanced disk is not priced by this estimate"
    assert notes["untyped"] == "A unknown disk is not priced by this estimate"
    # the region comes from the disk's own zone, not from the list call that returned it
    assert notes["far"] == "No disk price for pd-ssd in europe-west4 in the price catalog"


# ----------------------------------------------------------------------------- buckets


def test_bucket_capacity_is_the_daily_average_priced_for_its_class_and_location() -> None:
    client = project(
        buckets=[
            bucket("regional", "US-CENTRAL1", "region", storageClass="STANDARD"),
            bucket("multi", "US", "multi-region"),
            bucket("dual", "NAM4", "dual-region"),
            bucket("cold", "US-CENTRAL1", "region"),
            bucket("legacy", "US-CENTRAL1", "region"),
        ],
        stored=[
            stored("regional", "STANDARD", "us-central1"),
            stored("multi", "STANDARD", "us"),
            stored("dual", "STANDARD", "nam4"),
            stored("cold", "NEARLINE", "us-central1"),
            stored("legacy", "REGIONAL", "us-central1"),
        ],
    )
    result = collect(client)
    assert amounts(result, "storage") == {
        "regional": Decimal("0.064516"),  # 100 GB x $0.02 / 31 days
        "multi": Decimal("0.083871"),  # x $0.026
        "dual": Decimal("0.116129"),  # x $0.036
        "cold": Decimal("0.032258"),  # x $0.01
        "legacy": Decimal("0.064516"),
    }
    by_name = {line.resource_name: line for line in result.lines}
    assert by_name["regional"].component == "standard region capacity"
    assert by_name["multi"].region == "us" and by_name["dual"].component == "standard dual capacity"
    assert (
        by_name["regional"].quantity == Decimal("100.000000") and by_name["regional"].unit == "GB"
    )
    assert (
        by_name["regional"].formula
        == "100.0000 GB average / 31 days of a month x $0.02 = $0.064516"
    )


def test_the_average_covers_the_hours_reported_and_big_buckets_use_every_tier() -> None:
    uneven = timeseries(
        points(day(1), 12, 100 * GIB, key="doubleValue")
        + points(day(1) + timedelta(hours=12), 12, 300 * GIB, key="doubleValue"),
        resource={"bucket_name": "uneven", "location": "us-central1"},
        storage_class="STANDARD",
    )
    client = project(
        buckets=[
            bucket("uneven", "us-central1", "region"),
            bucket("big", "europe-west2", "region"),
        ],
        stored=[uneven, stored("big", "STANDARD", "europe-west2", gib=2048)],
    )
    result = collect(client)
    assert amounts(result, "storage") == {
        "uneven": Decimal("0.129032"),  # (100 + 300) / 2 = 200 GB x $0.02 / 31 days
        "big": Decimal("1.255226"),  # (1024 x $0.02 + 1024 x $0.018) / 31 days
    }


def test_buckets_that_cannot_be_priced_are_named_not_guessed() -> None:
    client = project(
        buckets=[
            bucket("old", "us-central1", "region"),
            bucket("cold", "us-east1", "region"),
            bucket("blank", "us-central1", "region"),
        ],
        stored=[
            stored("old", "DURABLE_REDUCED_AVAILABILITY", "us-central1"),
            stored("cold", "COLDLINE", "us-east1"),
            stored("blank", "", "us-central1"),
            stored("unlisted", "STANDARD", "us-central1"),
            stored("unlisted-legacy", "REGIONAL", "us-central1"),
            stored("empty", "STANDARD", "us-central1", gib=0),
            timeseries(points(day(1), 1, 5.0), resource={"location": "us"}),  # no bucket name
        ],
    )
    result = collect(client)
    notes = {line.resource_name: line.note for line in result.lines}
    assert notes["old"] == (
        "DURABLE_REDUCED_AVAILABILITY storage in a bucket in us-central1 "
        "is not priced by this estimate"
    )
    assert notes["cold"] == "No storage price for coldline|region in us-east1 in the price catalog"
    assert (
        notes["blank"]
        == "Unclassed storage in a bucket in us-central1 is not priced by this estimate"
    )
    # a bucket missing from the list has no location type, so only a legacy class can be placed
    assert (
        notes["unlisted"].startswith("STANDARD storage in a bucket")
        and notes["unlisted-legacy"] is None
    )
    assert "empty" not in notes
    assert amounts(result, "storage")["unlisted-legacy"] == Decimal("0.064516")


# ----------------------------------------------------------------------------- filters


def test_location_and_label_filters_decide_what_is_read() -> None:
    mine = {"labels": {"team": "ml"}}
    client = project(
        instances=[
            instance("keep", labels={"team": "ml"}),
            instance("other-team", ident="2", labels={"team": "web"}),
            instance("unlabelled", ident="3"),
            instance("elsewhere", zone="us-east1-b", ident="4", labels={"team": "ml"}),
        ],
        uptime=[up("111"), up("2"), up("3"), up("4")],
        disks=[disk("d1", labels={"team": "ml"}), disk("d2", labels={"team": "web"})],
        buckets=[
            bucket("b1", "us-central1", "region", **mine),
            bucket("b2", "us-central1", "region", labels={"team": "web"}),
            bucket("b3", "us-east1", "region", **mine),
        ],
        stored=[
            stored("b1", "STANDARD", "us-central1"),
            stored("b2", "STANDARD", "us-central1"),
            stored("b3", "STANDARD", "us-east1"),
        ],
        machine_types={
            ("us-central1-a", "n2-standard-4"): (4, 16384),
            ("us-east1-b", "n2-standard-4"): (4, 16384),
        },
    )
    result = collect(client, label=("team", "ml"), locations=["us-central1"])
    assert sorted(line.resource_name or "" for line in result.lines) == ["b1", "d1", "keep"]
    everywhere = collect(client, locations=["us-east1"])
    assert sorted(line.resource_name or "" for line in everywhere.lines) == ["b3", "elsewhere"]


# ------------------------------------------------------------------- errors and budget


def test_one_service_failing_never_hides_the_others_and_names_only_google_status() -> None:
    client = project(disks=[disk("data")], buckets=[bucket("b", "us-central1", "region")])
    base = f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}"
    client.routes[f"{base}/aggregated/instances"] = GcpApiError(403, "PERMISSION_DENIED")
    client.routes[f"{STORAGE_HOST}/storage/v1/b"] = RuntimeError("secret detail")
    result = collect(client)
    assert [line.service for line in result.lines] == ["disk"]
    assert result.notes == [
        f"Compute Engine instances in {PROJECT} was not estimated: PERMISSION_DENIED",
        f"Cloud Storage in {PROJECT} was not estimated: the call failed",
    ]
    assert "secret detail" not in str(result.notes)
    nothing = collect(FakeGoogle())
    assert len(nothing.notes) == 3 and all("NOT_FOUND" in note for note in nothing.notes)


def test_each_project_is_read_and_a_missing_one_is_one_note() -> None:
    first = project(name=PROJECT, disks=[disk("one")])
    second = project(name=OTHER, disks=[disk("two")])
    both = FakeGoogle(first.routes | second.routes)
    result = collect(both, projects=[PROJECT, OTHER])
    assert {line.resource_name for line in result.lines} == {"one", "two"}
    third = collect(both, projects=[PROJECT, "acme-gone-111111"])
    assert {line.resource_name for line in third.lines} == {"one"}
    assert sum("acme-gone-111111" in note for note in third.notes) == 3


def test_a_sync_that_runs_out_of_time_says_what_it_did_not_read() -> None:
    class Clock:
        now = 0.0

        def __call__(self) -> float:
            return self.now

    clock = Clock()

    def slow(params: Any) -> dict[str, Any]:
        clock.now = 100.0
        return {"timeSeries": [up("111")]}

    client = project(instances=[instance("web1")])
    client.routes[metrics_url()] = slow
    settings = GcpSettings(enabled=True, projects=[PROJECT], sync_seconds=10)
    result = GcpCollector(settings, sample_book(), client, clock=clock).collect(WINDOW)
    assert not result.complete and not result.lines
    assert result.notes[0].startswith("The sync stopped after 10 seconds")
    assert result.not_reached == [
        f"Compute Engine instances in {PROJECT}",
        f"Persistent Disk in {PROJECT}",
        f"Cloud Storage in {PROJECT}",
    ]
    assert result.kept_services == ["compute", "disk", "storage"]


def test_a_budget_spent_between_services_skips_the_rest() -> None:
    class Clock:
        now = 0.0

        def __call__(self) -> float:
            self.now += 6.0
            return self.now

    client = project(disks=[disk("data")])
    settings = GcpSettings(enabled=True, projects=[PROJECT], sync_seconds=10)
    result = GcpCollector(settings, sample_book(), client, clock=Clock()).collect(WINDOW)
    assert not result.complete and result.not_reached


def test_a_list_that_never_ends_is_cut_off() -> None:
    client = project()
    base = f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}"
    client.routes[f"{base}/aggregated/disks"] = {"items": {}, "nextPageToken": "again"}
    original = gcp_usage.MAX_PAGES
    gcp_usage.MAX_PAGES = 3
    try:
        collect(client)
    finally:
        gcp_usage.MAX_PAGES = original
    assert len(client.called(f"{base}/aggregated/disks")) == 3


# --------------------------------------------------------------------- masks and notes


def test_service_account_addresses_and_project_numbers_are_masked() -> None:
    assert mask_ids("by build@my-proj.iam.gserviceaccount.com") == "by <id>"
    assert mask_ids("12345-compute@developer.gserviceaccount.com failed") == "<id> failed"
    assert mask_ids("projects/123456789012/zones/x") == "<id>/zones/x"
    assert mask_ids("project acme-prod-123456") == "project acme-prod-123456"  # ids are public
    result = GcpCollection(notes=["failed for projects/123456789012"])
    assert result.notes[0] == "failed for <id>"
    with pytest.raises(ValueError):
        GcpCollection.model_validate({"notes": "not a list"})
    line = GcpDayLine(
        day=day(1).date(),
        service="compute",
        component="c",
        resource_id="us-central1-a/projects/123456789012",
        resource_name="x@y.gserviceaccount.com",
        region="us-central1",
        quantity=Decimal(1),
        unit="hours",
        formula="f projects/123456789012",
        note=None,
    )
    assert line.resource_id == "us-central1-a/<id>" and line.resource_name == "<id>"
    assert line.formula == "f <id>"


def test_service_notes_cover_only_the_services_present() -> None:
    assert service_notes([]) == []
    notes = service_notes(["storage", "compute", "disk"])
    assert [n.split()[0] for n in notes] == ["Compute", "Persistent", "Cloud"]
    assert "shared-core" in notes[0] and "Snapshots" in notes[1] and "egress" in notes[2]


# ---------------------------------------------------------------------------- settings


def test_settings_are_off_unless_enabled_and_are_checked_when_on() -> None:
    assert GcpSettings.from_env({}) == GcpSettings()
    on = {"SEMOSS_COST_GCP_ENABLED": "true", "SEMOSS_COST_GCP_PROJECTS": f"{PROJECT}, {OTHER}"}
    settings = GcpSettings.from_env(on)
    assert settings.enabled and settings.projects == [PROJECT, OTHER]
    assert settings.sync_seconds == 300 and not settings.price_api
    full = GcpSettings.from_env(
        {
            **on,
            "SEMOSS_COST_GCP_LOCATIONS": "US-Central1, eu",
            "SEMOSS_COST_GCP_LABEL": "team=ml",
            "SEMOSS_COST_GCP_PRICE_FILE": "/tmp/p.json",
            "SEMOSS_COST_GCP_PRICE_API": "true",
            "SEMOSS_COST_GCP_SYNC_SECONDS": "30",
        }
    )
    assert full.locations == ["us-central1", "eu"] and full.label == ("team", "ml")
    assert full.price_api and full.sync_seconds == 30 and str(full.price_file) == "/tmp/p.json"
    for bad in (
        {"SEMOSS_COST_GCP_ENABLED": "yes"},
        {"SEMOSS_COST_GCP_ENABLED": "true"},
        {**on, "SEMOSS_COST_GCP_PROJECTS": "My Project"},
        {**on, "SEMOSS_COST_GCP_PROJECTS": "123456789012"},
        {**on, "SEMOSS_COST_GCP_LOCATIONS": "us central"},
        {**on, "SEMOSS_COST_GCP_LABEL": "novalue"},
        {**on, "SEMOSS_COST_GCP_LABEL": "=x"},
        {**on, "SEMOSS_COST_GCP_PRICE_API": "maybe"},
        {**on, "SEMOSS_COST_GCP_SYNC_SECONDS": "5"},
        {**on, "SEMOSS_COST_GCP_SYNC_SECONDS": "soon"},
    ):
        with pytest.raises(ValueError):
            GcpSettings.from_env(bad)


def test_the_metric_filter_is_exact_to_the_metric_asked_for() -> None:
    answer = by_metric({"a/b": [{"x": 1}]})
    assert answer({"filter": 'metric.type = "a/b"'}) == {"timeSeries": [{"x": 1}]}
    assert answer({"filter": 'metric.type = "a/c"'}) == {}
