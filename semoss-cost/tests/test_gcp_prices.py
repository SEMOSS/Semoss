"""Price catalog tests.

``gcp_sku_sample.json`` is hand-built from Google's documented ``services.skus.list`` shape, not
downloaded: Google gives no way to read the catalog without signing in. These tests prove the
parser follows the documented shape and skips what it must skip. They do not prove Google's real
SKU wording matches, which is why the status panel shows how many prices were recognised.
"""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from gcp_fakes import SAMPLE, FakeGoogle, sample_book

from semoss_cost import gcp_prices
from semoss_cost.gcp_api import BILLING_HOST
from semoss_cost.gcp_prices import (
    GcpCatalog,
    PriceBook,
    build_entries,
    catalog_from_skus,
    family_of,
    fetch_prices_api,
    load_catalog,
    main,
    save_catalog,
    storage_key,
    vm_key,
)

NOW = datetime(2026, 12, 3, tzinfo=UTC)
COMPUTE_ID, STORAGE_ID = "6F81-5844-456A", "95FF-2EF5-5EA1"


def usd(book: PriceBook, service: Any, key: str, region: str) -> Decimal | None:
    entry = book.get(service, key, region)
    return None if entry is None else entry.tiers[0].usd


def rows() -> list[dict[str, Any]]:
    return json.loads(SAMPLE.read_text())["skus"]  # type: ignore[no-any-return]


def storage_rows() -> list[dict[str, Any]]:
    """The Cloud Storage rows of the sample; the persistent disk rows belong to Compute Engine."""
    return [
        r
        for r in rows()
        if r["category"]["resourceFamily"] == "Storage" and "PD" not in r["description"]
    ]


def compute_rows() -> list[dict[str, Any]]:
    wanted = {r["skuId"] for r in storage_rows()}
    return [r for r in rows() if r["skuId"] not in wanted]


def sku(description: str, **changes: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "description": description,
        "category": {"usageType": "OnDemand"},
        "serviceRegions": ["us-central1"],
        "pricingInfo": [
            {
                "pricingExpression": {
                    "usageUnit": "h",
                    "tieredRates": [
                        {
                            "startUsageAmount": 0,
                            "unitPrice": {"currencyCode": "USD", "units": "0", "nanos": 30000000},
                        }
                    ],
                }
            }
        ],
    }
    return base | changes


def test_constructed_rows_become_the_prices_the_estimate_uses() -> None:
    book = sample_book()
    assert usd(book, "vm_core", vm_key("n2", spot=False), "us-central1") == Decimal("0.03")
    assert usd(book, "vm_ram", vm_key("n2", spot=False), "us-central1") == Decimal("0.004")
    assert usd(book, "vm_core", vm_key("n2", spot=True), "us-east1") == Decimal("0.009")
    assert usd(book, "vm_core", vm_key("e2", spot=False), "us-west1") == Decimal("0.02")
    assert usd(book, "vm_core", vm_key("n1", spot=False), "us-west1") == Decimal("0.031")
    assert usd(book, "vm_core", vm_key("n1-custom", spot=False), "us-west1") == Decimal("0.033")
    assert usd(book, "vm_core", vm_key("n2-custom", spot=False), "us-west1") == Decimal("0.033")
    assert usd(book, "vm_core", vm_key("n2d", spot=False), "us-west1") == Decimal("0.027")
    assert usd(book, "vm_core", vm_key("c2", spot=False), "us-west1") == Decimal("0.035")
    assert usd(book, "disk", "pd-standard", "us-east1") == Decimal("0.04")
    assert usd(book, "disk", "pd-balanced", "us-east1") == Decimal("0.1")
    assert usd(book, "disk", "pd-ssd", "us-east1") == Decimal("0.17")
    assert usd(book, "disk", "regional-pd-balanced", "us-east1") == Decimal("0.2")
    assert usd(book, "storage", storage_key("Standard", "region"), "us-central1") == Decimal("0.02")
    assert usd(book, "storage", storage_key("standard", "multi"), "us") == Decimal("0.026")
    assert usd(book, "storage", storage_key("standard", "dual"), "nam4") == Decimal("0.036")
    assert usd(book, "storage", storage_key("archive", "region"), "us-central1") == Decimal(
        "0.0012"
    )
    assert book.get("vm_core", "n2|ondemand", "US-CENTRAL1") is not None  # regions are lowercased


def test_rows_the_estimate_never_uses_are_left_out() -> None:
    catalog = load_catalog(SAMPLE)
    assert catalog.recognised() == {"disk": 12, "vm_core": 24, "vm_ram": 24, "storage": 7}
    assert {source.origin for source in catalog.sources} == {"file"}
    book = PriceBook(catalog)
    # commitments, licences, sole tenancy, shared-core and the wrong unit never become a price
    assert usd(book, "vm_core", "n2|ondemand", "asia-east1") is None
    keys = {entry.key for entry in catalog.entries}
    assert not any("commit" in key or "licens" in key or "micro" in key for key in keys)
    assert not any("snapshot" in key or "operations" in key for key in keys)


def test_a_tiered_price_keeps_every_tier() -> None:
    entry = sample_book().get("storage", "standard|region", "europe-west2")
    assert entry is not None
    assert [(t.from_quantity, t.usd) for t in entry.tiers] == [
        (Decimal("0"), Decimal("0.02")),
        (Decimal("1024"), Decimal("0.018")),
    ]


def test_a_machine_type_names_its_price_family() -> None:
    assert family_of("n2-standard-4") == "n2"
    assert family_of("c2d-standard-16") == "c2d"
    assert family_of("m1-megamem-96") == "m1"
    assert family_of("custom-4-8192") == "n1-custom"
    assert family_of("n2-custom-4-8192") == "n2-custom"
    assert family_of("e2-highcpu-8") == "e2"
    for shared in ("f1-micro", "g1-small", "e2-micro", "e2-small", "E2-MEDIUM"):
        assert family_of(shared) is None
    assert family_of("???") is None


def test_the_family_wording_google_uses_is_normalised() -> None:
    for text, family in (
        ("N2 Instance Core running in Americas", "n2"),
        ("N2D AMD Instance Core running in Americas", "n2d"),
        ("N1 Predefined Instance Core running in Americas", "n1"),
        ("Custom Instance Core running in Americas", "n1-custom"),
        ("N2 Custom Instance Core running in Americas", "n2-custom"),
        ("Compute optimized Instance Core running in Americas", "c2"),
        ("Memory-optimized Instance Core running in Americas", "m1"),
        ("Memory optimized Instance Core running in Americas", "m1"),
        ("C3 Instance Core running in Americas", "c3"),
    ):
        [entry] = build_entries([sku(text)], "compute")
        assert entry.key == f"{family}|ondemand", text
    # words that are not a machine family are not guessed at
    assert build_entries([sku("Network Instance Core running in Americas")], "compute") == []
    assert build_entries([sku("Foo Bar Baz Instance Core running in Americas")], "compute") == []
    assert build_entries([sku("Gadget Instance Core running in Americas")], "compute") == []


def test_spot_is_read_from_the_usage_type_or_the_description() -> None:
    by_usage = sku("N2 Instance Core running in Americas", category={"usageType": "Preemptible"})
    by_words = sku("Spot Preemptible N2 Instance Core running in Americas")
    for item in (by_usage, by_words):
        [entry] = build_entries([item], "compute")
        assert entry.key == "n2|spot"
    committed = sku("N2 Instance Core running in Americas", category={"usageType": "Commit1Yr"})
    assert build_entries([committed], "compute") == []


def bad(**changes: Any) -> dict[str, Any]:
    return sku("N2 Instance Core running in Americas", **changes)


def test_a_price_that_is_not_plain_us_dollars_per_the_expected_unit_is_ignored() -> None:
    def priced(unit: str = "h", **money: Any) -> list[dict[str, Any]]:
        unit_price = {"currencyCode": "USD", "units": "0", "nanos": 1} | money
        return [
            {
                "pricingExpression": {
                    "usageUnit": unit,
                    "tieredRates": [{"startUsageAmount": 0, "unitPrice": unit_price}],
                }
            }
        ]

    assert len(build_entries([bad(pricingInfo=priced())], "compute")) == 1
    for broken in (
        priced(currencyCode="EUR"),
        priced(units="abc"),
        priced(units="-1"),
        priced(unit="mo"),
        priced(unit="GiBy.h"),  # a core is priced per hour, not per GiB hour
        [],
        ["not a mapping"],
        [{"pricingExpression": "nope"}],
        [{"pricingExpression": {"usageUnit": "h", "tieredRates": []}}],
        [{"pricingExpression": {"usageUnit": "h", "tieredRates": ["x"]}}],
        [{"pricingExpression": {"usageUnit": "h", "tieredRates": [{"unitPrice": "x"}]}}],
        [
            {
                "pricingExpression": {
                    "usageUnit": "h",
                    "tieredRates": [
                        {"startUsageAmount": -1, "unitPrice": {"currencyCode": "USD", "units": "1"}}
                    ],
                }
            }
        ],
        [
            {
                "pricingExpression": {
                    "usageUnit": "h",
                    "tieredRates": [
                        {
                            "startUsageAmount": "x",
                            "unitPrice": {"currencyCode": "USD", "units": "1"},
                        }
                    ],
                }
            }
        ],
    ):
        assert build_entries([bad(pricingInfo=broken)], "compute") == [], broken
    assert build_entries([bad(serviceRegions=None)], "compute") == []
    assert build_entries([bad(serviceRegions=["Not A Region", 4])], "compute") == []
    assert build_entries([bad(category="nope")], "compute")[0].key == "n2|ondemand"
    assert build_entries([bad(pricingInfo="nope")], "compute") == []


def test_storage_rows_for_operations_retrieval_or_other_units_are_ignored() -> None:
    month = {
        "pricingExpression": {
            "usageUnit": "GiBy.mo",
            "tieredRates": [
                {
                    "startUsageAmount": 0,
                    "unitPrice": {"currencyCode": "USD", "units": "0", "nanos": 20000000},
                }
            ],
        }
    }
    good = sku("Standard Storage Iowa", pricingInfo=[month])
    assert [e.key for e in build_entries([good], "storage")] == ["standard|region"]
    for text in (
        "Standard Storage Iowa Class A Operations",
        "Nearline Storage Data Retrieval Iowa",
        "Standard Storage Early Delete Iowa",
        "Standard Storage Iowa to Iowa replication",
        "Autoclass Management Fee",
        "Something Storage Iowa",
    ):
        assert build_entries([sku(text, pricingInfo=[month])], "storage") == [], text
    assert build_entries([sku("Standard Storage Iowa")], "storage") == []  # per hour, not per month


def test_a_catalog_is_saved_and_read_back_and_a_group_is_replaced_whole(tmp_path: Path) -> None:
    catalog = load_catalog(SAMPLE)
    target = tmp_path / "saved.json"
    save_catalog(catalog, target)
    again = load_catalog(target)
    assert again.entries == catalog.entries and again.sources == catalog.sources
    storage_only = catalog_from_skus(rows(), "storage", "api", NOW)
    merged = catalog.merged(storage_only)
    assert {s.group: s.origin for s in merged.sources} == {"compute": "file", "storage": "api"}
    assert merged.recognised() == catalog.recognised()
    assert merged.retrieved_at == max(catalog.retrieved_at, NOW)


def test_a_price_file_has_to_look_like_one(tmp_path: Path) -> None:
    listing = tmp_path / "list.json"
    listing.write_text(json.dumps(rows()))  # a bare list is fine
    assert load_catalog(listing).recognised()["vm_core"] == 24
    only_storage = tmp_path / "storage.json"
    only_storage.write_text(json.dumps({"skus": storage_rows()}))
    assert {s.group for s in load_catalog(only_storage).sources} == {"storage"}
    nothing = tmp_path / "nothing.json"
    nothing.write_text(json.dumps({"skus": [{"description": "Unrecognised"}, "junk"]}))
    empty = load_catalog(nothing)
    assert empty.entries == [] and [s.group for s in empty.sources] == ["compute"]
    wrong = tmp_path / "wrong.json"
    wrong.write_text(json.dumps({"skus": "nope"}))
    with pytest.raises(ValueError, match="neither a saved catalog"):
        load_catalog(wrong)
    wrong.write_text(json.dumps("nope"))
    with pytest.raises(ValueError, match="neither a saved catalog"):
        load_catalog(wrong)


def test_a_price_file_over_the_size_limit_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gcp_prices, "MAX_FILE_BYTES", 10)
    with pytest.raises(ValueError, match="larger than"):
        load_catalog(SAMPLE)


def test_a_book_with_no_catalog_has_no_prices() -> None:
    assert PriceBook(None).get("disk", "pd-ssd", "us-east1") is None


# ------------------------------------------------------------------------------ the API


def billing(group_rows: dict[str, list[dict[str, Any]]], *, pages: int = 1) -> FakeGoogle:
    services = [
        {"serviceId": COMPUTE_ID, "displayName": "Compute Engine"},
        {"serviceId": STORAGE_ID, "displayName": "Cloud Storage"},
        {"serviceId": "AAAA-BBBB-CCCC", "displayName": "Cloud SQL"},
        {"displayName": "No id"},
        "junk",
    ]

    def listing(params: Any) -> dict[str, Any]:
        if pages == 1 or params.get("pageToken"):
            return {"services": services[2:] if pages > 1 else services}
        return {"services": services[:2], "nextPageToken": "more"}

    def skus(service: str) -> Any:
        def answer(params: Any) -> dict[str, Any]:
            assert params["currencyCode"] == "USD" and params["pageSize"] == "5000"
            items = group_rows[service]
            if params.get("pageToken"):
                return {"skus": items[len(items) // 2 :]}
            return {"skus": items[: len(items) // 2], "nextPageToken": "next"}

        return answer

    return FakeGoogle(
        {
            f"{BILLING_HOST}/v1/services": listing,
            f"{BILLING_HOST}/v1/services/{COMPUTE_ID}/skus": skus(COMPUTE_ID),
            f"{BILLING_HOST}/v1/services/{STORAGE_ID}/skus": skus(STORAGE_ID),
        }
    )


def test_one_services_catalog_is_listed_then_read_page_by_page() -> None:
    compute = compute_rows()
    client = billing({COMPUTE_ID: compute, STORAGE_ID: []})
    catalog = fetch_prices_api(client, "compute", now=lambda: NOW)
    assert catalog.retrieved_at == NOW
    assert [(s.group, s.origin, s.skus_seen) for s in catalog.sources] == [
        ("compute", "api", len(compute))
    ]
    assert catalog.recognised() == {"disk": 12, "vm_core": 24, "vm_ram": 24}
    assert len(client.called(f"{BILLING_HOST}/v1/services/{COMPUTE_ID}/skus")) == 2


def test_the_service_is_found_on_a_later_page_and_a_missing_one_is_an_error() -> None:
    storage = storage_rows()
    paged = billing({COMPUTE_ID: [], STORAGE_ID: storage}, pages=2)
    # the second page holds neither service, so the first page's two are found before it
    assert fetch_prices_api(paged, "storage").recognised() == {"storage": 7}
    only_sql = FakeGoogle(
        {
            f"{BILLING_HOST}/v1/services": {
                "services": [{"serviceId": "AAAA-BBBB-CCCC", "displayName": "Cloud SQL"}]
            }
        }
    )
    with pytest.raises(LookupError, match="Compute Engine is not in the Cloud Billing catalog"):
        fetch_prices_api(only_sql, "compute")
    odd_id = FakeGoogle(
        {
            f"{BILLING_HOST}/v1/services": {
                "services": [{"serviceId": "../x", "displayName": "Cloud Storage"}]
            }
        }
    )
    with pytest.raises(LookupError):
        fetch_prices_api(odd_id, "storage")


def test_the_command_line_saves_both_services_to_a_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    every = rows()
    client = billing({COMPUTE_ID: every, STORAGE_ID: every})
    monkeypatch.setattr(gcp_prices, "default_client", lambda: client)
    target = tmp_path / "out.json"
    assert main(["--output", str(target)]) == 0
    saved = GcpCatalog.model_validate_json(target.read_text())
    assert {s.group for s in saved.sources} == {"compute", "storage"}
    assert saved.recognised()["storage"] == 7
    assert "prices saved to" in capsys.readouterr().out
