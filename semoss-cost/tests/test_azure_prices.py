import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from azure_fakes import SAMPLE, sample_book

from semoss_cost.azure_prices import (
    RETAIL_URL,
    AzureCatalog,
    PriceBook,
    blob_key,
    catalog_from_items,
    db_compute_key,
    disk_key,
    fetch_prices_api,
    load_catalog,
    main,
    save_catalog,
    vm_key,
)

NOW = datetime(2026, 12, 3, tzinfo=UTC)


def price(book: PriceBook, service: Any, key: str, region: str = "eastus") -> Decimal | None:
    entry = book.get(service, key, region)
    return None if entry is None else entry.tiers[0].usd


def test_real_retail_rows_become_the_prices_the_estimate_uses() -> None:
    book = sample_book()
    assert price(book, "vm", vm_key("Standard_D2s_v5", windows=False, spot=False)) == Decimal(
        "0.096"
    )
    assert price(book, "vm", vm_key("Standard_D2s_v5", windows=True, spot=False)) == Decimal(
        "0.188"
    )
    assert price(book, "vm", vm_key("Standard_D2s_v5", windows=False, spot=True)) == Decimal(
        "0.020266"
    )
    assert price(book, "vm", vm_key("Standard_D2s_v5", windows=True, spot=True)) == Decimal(
        "0.039687"
    )
    assert price(book, "disk", "p10|lrs") == Decimal("19.71")
    assert price(book, "disk", "e10|lrs") == Decimal("9.6")
    assert price(book, "disk", "s10|lrs") == Decimal("5.888")
    assert price(book, "blob", "hot|lrs") == Decimal("0.0208")
    assert price(book, "db_storage", "postgresql|storage") == Decimal("0.115")


def test_rows_the_estimate_never_uses_are_left_out() -> None:
    entries = {(e.service, e.key) for e in sample_book().catalog.entries}  # type: ignore[union-attr]
    keys = {key for _, key in entries}
    # low priority machines, disk mounts and operations, blob operations, backup storage
    assert not any("low" in key for key in keys)
    assert not any("mount" in key or "operations" in key for key in keys)
    assert ("blob", "hot|lrs") in entries and not any("write" in key for key in keys)
    assert not any("backup" in key for key in keys)
    # a "16 vCore" row is the price of a whole server, so it never stands in for one vCore
    assert price(sample_book(), "db_compute", "postgresql|mo|edsv5") == Decimal("0.125")
    assert price(sample_book(), "db_compute", "postgresql|gp|ddsv4") == Decimal("0.089")
    assert price(sample_book(), "db_compute", "mysql|gp|ddsv4") == Decimal("0.0855")
    assert price(sample_book(), "db_compute", "postgresql|b|b2ms") == Decimal("0.136")
    assert price(sample_book(), "db_compute", "mysql|b|b2ms") == Decimal("0.136")


def test_blob_capacity_is_tiered_by_size() -> None:
    entry = sample_book().get("blob", "hot|lrs", "eastus")
    assert entry is not None
    assert [(t.from_quantity, t.usd) for t in entry.tiers] == [
        (Decimal("0"), Decimal("0.0208")),
        (Decimal("51200"), Decimal("0.019968")),
        (Decimal("512000"), Decimal("0.019136")),
    ]


def test_disk_tier_is_the_smallest_that_fits() -> None:
    assert disk_key("Premium_LRS", 100) == "p10|lrs"
    assert disk_key("Premium_LRS", 128) == "p10|lrs"
    assert disk_key("Premium_LRS", 129) == "p15|lrs"
    assert disk_key("Premium_ZRS", 4) == "p1|zrs"
    assert disk_key("StandardSSD_LRS", 1000) == "e30|lrs"
    assert disk_key("Standard_LRS", 33) == "s6|lrs"
    # priced per GB, IOPS and throughput rather than by tier, or past the largest tier
    assert disk_key("PremiumV2_LRS", 100) is None
    assert disk_key("UltraSSD_LRS", 100) is None
    assert disk_key("Premium_LRS", 40000) is None


def test_server_sizes_and_blob_accounts_map_to_price_keys() -> None:
    assert db_compute_key("postgresql", "GeneralPurpose", "Standard_D2ds_v4") == (
        "postgresql|gp|ddsv4",
        2,
    )
    assert db_compute_key("mysql", "MemoryOptimized", "Standard_E4ds_v5") == ("mysql|mo|edsv5", 4)
    assert db_compute_key("postgresql", "Burstable", "Standard_B2ms") == ("postgresql|b|b2ms", 1)
    assert db_compute_key("postgresql", "Unknown", "Standard_D2ds_v4") is None
    assert db_compute_key("postgresql", "GeneralPurpose", "weird") is None
    assert blob_key("Hot", "Standard_RAGRS") == "hot|ra-grs"
    assert blob_key("Cool", "Standard_LRS") == "cool|lrs"
    assert blob_key("Premium", "Standard_LRS") is None
    assert blob_key("Hot", "Premium_LRS") is None


def test_a_file_can_be_a_saved_catalog_or_a_raw_retail_answer(tmp_path: Path) -> None:
    raw = load_catalog(SAMPLE)
    assert {(s.group, s.region) for s in raw.sources} == {
        ("vm", "eastus"),
        ("disk", "eastus"),
        ("blob", "eastus"),
        ("postgresql", "eastus"),
        ("mysql", "eastus"),
    }
    saved = tmp_path / "saved.json"
    save_catalog(raw, saved)
    again = load_catalog(saved)
    assert again.entries == raw.entries
    as_list = tmp_path / "list.json"
    as_list.write_text(json.dumps(json.loads(SAMPLE.read_text())["Items"]))
    assert len(load_catalog(as_list).entries) == len(raw.entries)
    bad = tmp_path / "bad.json"
    bad.write_text('{"unexpected": 1}')
    with pytest.raises(ValueError, match="neither a saved catalog"):
        load_catalog(bad)


def test_an_oversized_price_file_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("semoss_cost.azure_prices.MAX_FILE_BYTES", 10)
    big = tmp_path / "big.json"
    big.write_text('{"Items": []}' + " " * 20)
    with pytest.raises(ValueError, match="larger than"):
        load_catalog(big)


def test_a_refresh_replaces_only_its_own_group_and_region() -> None:
    items: list[dict[str, Any]] = json.loads(SAMPLE.read_text())["Items"]
    old = catalog_from_items(items, "file", NOW)
    vm_rows = [
        {**row, "retailPrice": 1.0}
        for row in items
        if row["serviceName"] == "Virtual Machines" and row["skuName"] == "Standard_D2s_v5"
    ]
    merged = old.merged(catalog_from_items(vm_rows, "api", NOW))
    book = PriceBook(merged)
    assert price(book, "vm", vm_key("Standard_D2s_v5", windows=False, spot=False)) == Decimal("1.0")
    assert price(book, "disk", "p10|lrs") == Decimal("19.71")  # other groups are untouched
    assert price(book, "db_storage", "postgresql|storage") == Decimal("0.115")


def page(items: list[dict[str, Any]], next_link: str | None = None) -> dict[str, Any]:
    return {"Items": items, "NextPageLink": next_link}


def test_the_retail_api_is_read_page_by_page_and_sent_only_a_filter() -> None:
    rows: list[dict[str, Any]] = json.loads(SAMPLE.read_text())["Items"]
    vm_rows = [r for r in rows if r["serviceName"] == "Virtual Machines"]
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if len(seen) == 1:
            return httpx.Response(200, json=page(vm_rows[:3], f"{RETAIL_URL}?$skip=100"))
        return httpx.Response(200, json=page(vm_rows[3:]))

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        catalog = fetch_prices_api(client, "vm", "eastus", now=lambda: NOW)
    assert len(seen) == 2
    first = seen[0].url
    assert first.params["currencyCode"] == "USD"
    assert "armRegionName eq 'eastus'" in first.params["$filter"]
    assert "Virtual Machines" in first.params["$filter"]
    assert {key for key in first.params} == {"currencyCode", "$filter"}
    assert catalog.has("vm", "eastus")
    assert PriceBook(catalog).get("vm", "standard_d2s_v5|linux|regular", "eastus") is not None


def test_the_retail_api_cannot_send_the_client_elsewhere() -> None:
    hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hits.append(str(request.url))
        return httpx.Response(200, json=page([], "https://attacker.example/next"))

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        fetch_prices_api(client, "vm", "eastus", now=lambda: NOW)
    assert len(hits) == 1 and all(h.startswith(RETAIL_URL) for h in hits)


def test_the_retail_api_retries_a_busy_answer_and_rejects_a_bad_region() -> None:
    answers = [
        httpx.Response(429, headers={"Retry-After": "1"}),
        httpx.Response(200, json=page([])),
    ]
    waits: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        return answers.pop(0)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        catalog = fetch_prices_api(client, "disk", "eastus", now=lambda: NOW, sleep=waits.append)
        assert waits == [1.0]
        assert catalog.has(
            "disk", "eastus"
        )  # an empty region is remembered, so it is not asked again
        with pytest.raises(ValueError, match="region"):
            fetch_prices_api(client, "disk", "east us'; drop")


def test_a_price_book_fetches_a_region_once_and_says_when_it_cannot() -> None:
    rows: list[dict[str, Any]] = json.loads(SAMPLE.read_text())["Items"]
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.params["$filter"])
        if "westus" in request.url.params["$filter"]:
            return httpx.Response(500)
        return httpx.Response(
            200, json=page([r for r in rows if r["serviceName"] == "Virtual Machines"])
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        book = PriceBook(None, client, sleep=lambda seconds: None)
        book.ensure("vm", "eastus")
        book.ensure("vm", "eastus")
        assert len(calls) == 1 and book.fetched
        assert book.get("vm", "standard_d2s_v5|linux|regular", "eastus") is not None
        book.ensure("vm", "westus")
        book.ensure("vm", "westus")
        assert (
            len(calls) == 1 + 3 and len(book.notes) == 1
        )  # three tries, then it is not asked again
        assert "could not be fetched" in book.notes[0] and "westus" in book.notes[0]


def test_a_price_book_without_a_client_never_guesses() -> None:
    book = sample_book()
    book.ensure("vm", "norwayeast")
    assert book.get("vm", "standard_d2s_v5|linux|regular", "norwayeast") is None
    assert not book.fetched and not book.notes


def test_the_command_saves_what_the_api_returns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows: list[dict[str, Any]] = json.loads(SAMPLE.read_text())["Items"]

    class Client(httpx.Client):
        def __init__(self) -> None:
            super().__init__(
                transport=httpx.MockTransport(lambda r: httpx.Response(200, json=page(rows)))
            )

    monkeypatch.setattr("semoss_cost.azure_prices.httpx.Client", Client)
    target = tmp_path / "prices.json"
    assert main(["--region", "eastus", "--group", "vm", "--output", str(target)]) == 0
    assert isinstance(AzureCatalog.model_validate_json(target.read_text()), AzureCatalog)
