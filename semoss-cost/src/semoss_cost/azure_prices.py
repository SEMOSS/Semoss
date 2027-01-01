"""Azure list prices, from the public Azure Retail Prices API or a saved copy of its answer.

The Retail Prices API needs no sign-in and is sent nothing but a service name and a region.
Rows are reduced to the few prices the usage estimate needs: virtual machine hours, managed
disk tiers, blob capacity, and flexible-server compute and storage. Everything else in the
API (operations, bandwidth, reservations, dev/test, low priority) is left out on purpose, so
a figure built from this catalog is a list-price estimate and never an invoice.
"""

import argparse
import json
import re
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import httpx
from pydantic import AwareDatetime, Field

from semoss_cost.aws_prices import Tier
from semoss_cost.models import Model

CATALOG_FORMAT: Literal["semoss-cost-azure-prices/1"] = "semoss-cost-azure-prices/1"
RETAIL_URL = "https://prices.azure.com/api/retail/prices"
MAX_FILE_BYTES = 64 * 1024 * 1024
MAX_ENTRIES = 200_000
MAX_PAGES = 200

# One fetch group is one question to the API: a service (and, for Storage, a product family)
# in one region. A catalog remembers which groups it holds, so a sync fetches each only once.
Group = Literal["vm", "disk", "blob", "postgresql", "mysql"]
GROUPS: tuple[Group, ...] = ("vm", "disk", "blob", "postgresql", "mysql")
PriceService = Literal["vm", "disk", "blob", "db_compute", "db_storage"]
PriceUnit = Literal["hour", "month", "gb_month"]
REGION = re.compile(r"^[a-z0-9]{3,40}$")

_FILTERS: dict[Group, str] = {
    "vm": "serviceName eq 'Virtual Machines'",
    "disk": "serviceName eq 'Storage' and contains(productName,'Managed Disks')",
    "blob": (
        "serviceName eq 'Storage' and (contains(productName,'Block Blob') "
        "or productName eq 'Blob Storage')"
    ),
    "postgresql": "serviceName eq 'Azure Database for PostgreSQL'",
    "mysql": "serviceName eq 'Azure Database for MySQL'",
}

# Provisioned size (GiB) to the tier a managed disk is billed at, smallest tier that fits.
_DISK_TIERS: dict[str, list[tuple[int, str]]] = {
    "premium": [
        (4, "p1"),
        (8, "p2"),
        (16, "p3"),
        (32, "p4"),
        (64, "p6"),
        (128, "p10"),
        (256, "p15"),
        (512, "p20"),
        (1024, "p30"),
        (2048, "p40"),
        (4096, "p50"),
        (8192, "p60"),
        (16384, "p70"),
        (32768, "p80"),
    ],
    "ssd": [
        (4, "e1"),
        (8, "e2"),
        (16, "e3"),
        (32, "e4"),
        (64, "e6"),
        (128, "e10"),
        (256, "e15"),
        (512, "e20"),
        (1024, "e30"),
        (2048, "e40"),
        (4096, "e50"),
        (8192, "e60"),
        (16384, "e70"),
        (32768, "e80"),
    ],
    "hdd": [
        (4, "s1"),
        (8, "s2"),
        (16, "s3"),
        (32, "s4"),
        (64, "s6"),
        (128, "s10"),
        (256, "s15"),
        (512, "s20"),
        (1024, "s30"),
        (2048, "s40"),
        (4096, "s50"),
        (8192, "s60"),
        (16384, "s70"),
        (32768, "s80"),
    ],
}
_DISK_SKUS = {
    "premium_lrs": ("premium", "lrs"),
    "premium_zrs": ("premium", "zrs"),
    "standardssd_lrs": ("ssd", "lrs"),
    "standardssd_zrs": ("ssd", "zrs"),
    "standard_lrs": ("hdd", "lrs"),
}
_BLOB_REDUNDANCY = {
    "standard_lrs": "lrs",
    "standard_grs": "grs",
    "standard_ragrs": "ra-grs",
    "standard_zrs": "zrs",
    "standard_gzrs": "gzrs",
    "standard_ragzrs": "ra-gzrs",
}
_SERIES = re.compile(r"(?<![A-Za-z])((?:EC|DC|[DE])[a-z]*v\d)(?!\d)")
_SERVER_SKU = re.compile(r"^standard_([a-z]+)(\d+)([a-z]*)_v(\d+)$", re.IGNORECASE)
_TIER_WORDS = (
    ("general purpose", "gp"),
    ("gen purpose", "gp"),
    ("memory optimized", "mo"),
    ("memory opt", "mo"),
    ("business critical", "bc"),
    ("burstable", "b"),
)
_SERVER_TIERS = {
    "generalpurpose": "gp",
    "memoryoptimized": "mo",
    "businesscritical": "bc",
    "burstable": "b",
}


class AzurePrice(Model):
    service: PriceService
    key: str = Field(min_length=1, max_length=256)
    region: str = Field(min_length=1, max_length=64)
    unit: PriceUnit
    tiers: list[Tier] = Field(min_length=1, max_length=20)
    label: str | None = Field(default=None, max_length=256)


class AzureSource(Model):
    group: Group
    region: str
    origin: Literal["file", "api"]


class AzureCatalog(Model):
    format: Literal["semoss-cost-azure-prices/1"] = CATALOG_FORMAT
    retrieved_at: AwareDatetime
    sources: list[AzureSource] = Field(default_factory=list, max_length=500)
    entries: list[AzurePrice] = Field(default_factory=list, max_length=MAX_ENTRIES)
    note: str = (
        "Retail list prices in USD. Discounts, reservations, savings plans, credits, taxes and "
        "support are not included. Estimates, not invoices."
    )

    def has(self, group: Group, region: str) -> bool:
        return any(item.group == group and item.region == region for item in self.sources)

    def merged(self, other: "AzureCatalog") -> "AzureCatalog":
        """Combine catalogs: ``other`` replaces everything here from the same group and region."""
        refreshed = {(item.group, item.region) for item in other.sources}
        return AzureCatalog(
            retrieved_at=max(self.retrieved_at, other.retrieved_at),
            sources=[s for s in self.sources if (s.group, s.region) not in refreshed]
            + other.sources,
            entries=[e for e in self.entries if (group_of_service(e), e.region) not in refreshed]
            + other.entries,
        )


def group_of_service(entry: AzurePrice) -> Group:
    """Which fetch group an entry came from, so a refresh replaces the right ones."""
    if entry.service == "vm":
        return "vm"
    if entry.service == "disk":
        return "disk"
    if entry.service == "blob":
        return "blob"
    return "mysql" if entry.key.startswith("mysql|") else "postgresql"


# ------------------------------------------------------------------------- keys the collector uses


def vm_key(size: str, *, windows: bool, spot: bool) -> str:
    return f"{size.lower()}|{'windows' if windows else 'linux'}|{'spot' if spot else 'regular'}"


def disk_key(sku_name: str, size_gb: int) -> str | None:
    """The price key for a managed disk, or None for a kind that is not priced by tier."""
    found = _DISK_SKUS.get(sku_name.lower())
    if found is None:
        return None
    family, redundancy = found
    for limit, tier in _DISK_TIERS[family]:
        if size_gb <= limit:
            return f"{tier}|{redundancy}"
    return None


def blob_key(tier: str, account_sku: str) -> str | None:
    redundancy = _BLOB_REDUNDANCY.get(account_sku.lower())
    if redundancy is None or tier.lower() not in ("hot", "cool", "cold", "archive"):
        return None
    return f"{tier.lower()}|{redundancy}"


def db_compute_key(engine: str, tier: str, size: str) -> tuple[str, int] | None:
    """The price key and vCore count for a flexible server size such as ``Standard_D2ds_v4``."""
    group = _SERVER_TIERS.get(tier.lower().replace(" ", ""))
    if group is None:
        return None
    if group == "b":
        return f"{engine}|b|{size.lower().removeprefix('standard_')}", 1
    found = _SERVER_SKU.match(size)
    if found is None:
        return None
    family, vcores, suffix, version = found.groups()
    return f"{engine}|{group}|{family}{suffix}v{version}".lower(), int(vcores)


def db_storage_key(engine: str) -> str:
    return f"{engine}|storage"


# ------------------------------------------------------------------------- reading retail rows


def _text(item: Mapping[str, Any], name: str) -> str:
    value = item.get(name)
    return value if isinstance(value, str) else ""


def group_of(item: Mapping[str, Any]) -> Group | None:
    service, product = _text(item, "serviceName"), _text(item, "productName")
    if service == "Virtual Machines":
        return "vm"
    if service == "Storage":
        if "Managed Disks" in product:
            return "disk"
        if "Block Blob" in product or product == "Blob Storage":
            return "blob"
    if service == "Azure Database for PostgreSQL":
        return "postgresql"
    if service == "Azure Database for MySQL":
        return "mysql"
    return None


def _server_tier(product: str) -> str | None:
    lowered = product.lower()
    return next((code for words, code in _TIER_WORDS if words in lowered), None)


def _classify(item: Mapping[str, Any]) -> tuple[PriceService, str, PriceUnit] | None:
    """What one retail row prices, as (service, key, unit); None for rows we never use."""
    if _text(item, "type") != "Consumption" or _text(item, "currencyCode") != "USD":
        return None
    group = group_of(item)
    product, sku, meter = (
        _text(item, "productName"),
        _text(item, "skuName"),
        _text(item, "meterName"),
    )
    unit = _text(item, "unitOfMeasure")
    arm = _text(item, "armSkuName")
    if group == "vm":
        if not arm or unit != "1 Hour" or sku.endswith(" Low Priority"):
            return None
        key = vm_key(arm, windows=product.endswith(" Windows"), spot=sku.endswith(" Spot"))
        return "vm", key, "hour"
    if group == "disk":
        found = re.fullmatch(r"([A-Z]\d+) (LRS|ZRS)", sku)
        if not found or not meter.endswith(" Disk") or unit != "1/Month":
            return None
        return "disk", f"{found.group(1).lower()}|{found.group(2).lower()}", "month"
    if group == "blob":
        found = re.fullmatch(
            r"(Hot|Cool|Cold|Archive) (LRS|GRS|RA-GRS|ZRS|GZRS|RA-GZRS) Data Stored", meter
        )
        if not found or product != "General Block Blob v2" or unit != "1 GB/Month":
            return None
        return "blob", f"{found.group(1).lower()}|{found.group(2).lower()}", "gb_month"
    if group in ("postgresql", "mysql"):
        if "Cosmos" in product or "Backup" in product:
            return None
        if "Storage" in product:
            if sku == "Storage" and meter == "Storage Data Stored" and unit == "1 GB/Month":
                return "db_storage", db_storage_key(group), "gb_month"
            return None
        tier = _server_tier(product)
        if tier is None or unit != "1 Hour":
            return None
        if tier == "b":
            name = arm or sku
            if not re.fullmatch(r"(?i)(standard_)?b\d+[a-z]*\d*", name):
                return None
            return "db_compute", f"{group}|b|{name.lower().removeprefix('standard_')}", "hour"
        # "16 vCore" rows are the price of a whole 16-vCore server; only the one-vCore rows are
        # a rate per vCore, which is what a server of any size is priced from
        if sku.lower() not in ("vcore", "1 vcore") or meter.lower() not in ("vcore", "1 vcore"):
            return None
        series = _SERIES.search(f"{product} {arm}")
        if series is None:
            return None
        return "db_compute", f"{group}|{tier}|{series.group(1).lower()}", "hour"
    return None


def build_entries(items: Iterable[Mapping[str, Any]]) -> list[AzurePrice]:
    """Group retail rows into entries; rows that differ only by tier become one tiered entry."""
    grouped: dict[tuple[PriceService, str, str], dict[Decimal, Decimal]] = {}
    units: dict[tuple[PriceService, str, str], PriceUnit] = {}
    labels: dict[tuple[PriceService, str, str], str] = {}
    for item in items:
        classified = _classify(item)
        region = _text(item, "armRegionName")
        price = item.get("retailPrice")
        if classified is None or not REGION.match(region) or not isinstance(price, int | float):
            continue
        if price < 0:
            continue
        service, key, unit = classified
        slot = (service, key, region)
        minimum = Decimal(str(item.get("tierMinimumUnits") or 0))
        grouped.setdefault(slot, {}).setdefault(minimum, Decimal(str(price)))
        units[slot] = unit
        labels.setdefault(slot, (_text(item, "skuName") or key)[:256])
    entries = [
        AzurePrice(
            service=service,
            key=key,
            region=region,
            unit=units[(service, key, region)],
            tiers=[Tier(from_quantity=low, usd=usd) for low, usd in sorted(tiers.items())],
            label=labels[(service, key, region)],
        )
        for (service, key, region), tiers in sorted(grouped.items())
    ]
    return entries


def catalog_from_items(
    items: Sequence[Mapping[str, Any]], origin: Literal["file", "api"], retrieved_at: datetime
) -> AzureCatalog:
    sources = sorted(
        {
            (group, _text(item, "armRegionName"))
            for item in items
            if (group := group_of(item)) is not None and REGION.match(_text(item, "armRegionName"))
        }
    )
    return AzureCatalog(
        retrieved_at=retrieved_at,
        sources=[
            AzureSource(group=group, region=region, origin=origin) for group, region in sources
        ],
        entries=build_entries(items),
    )


def _filter(group: Group, region: str) -> str:
    return f"{_FILTERS[group]} and armRegionName eq '{region}' and priceType eq 'Consumption'"


def _wait(response: httpx.Response) -> float:
    """Seconds to wait before asking again, from Retry-After, never more than ten."""
    try:
        return min(max(float(response.headers.get("Retry-After", "2")), 0.0), 10.0)
    except ValueError:
        return 2.0


def fetch_prices_api(
    client: httpx.Client,
    group: Group,
    region: str,
    *,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    sleep: Callable[[float], None] = time.sleep,
) -> AzureCatalog:
    """One group in one region from the Retail Prices API. Raises on a failed request.

    Only the service filter and the region are sent. A next-page link is followed only when it
    stays on the API's own address, so a changed answer cannot send the client elsewhere."""
    if not REGION.match(region):
        raise ValueError("Not an Azure region name")
    items: list[Mapping[str, Any]] = []
    url: str | None = RETAIL_URL
    params: dict[str, str] | None = {"currencyCode": "USD", "$filter": _filter(group, region)}
    for _ in range(MAX_PAGES):
        if url is None:
            break
        for attempt in range(3):
            response = client.get(url, params=params, timeout=30)
            if response.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                sleep(_wait(response))
                continue
            response.raise_for_status()
            break
        body = response.json()
        page = body.get("Items", []) if isinstance(body, dict) else []
        items.extend(row for row in page if isinstance(row, dict))
        next_link = body.get("NextPageLink") if isinstance(body, dict) else None
        url = next_link if isinstance(next_link, str) and next_link.startswith(RETAIL_URL) else None
        params = None
    catalog = catalog_from_items(items, "api", now())
    # a region with no rows is still recorded, so one sync asks only once
    if not catalog.has(group, region):
        catalog.sources.append(AzureSource(group=group, region=region, origin="api"))
    return catalog


def load_catalog(path: Path) -> AzureCatalog:
    """A catalog saved by this add-on, or a raw Retail Prices answer (``{"Items": [...]}``)."""
    if path.stat().st_size > MAX_FILE_BYTES:
        raise ValueError("The Azure price file is larger than 64 MiB")
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, dict) and data.get("format") == CATALOG_FORMAT:
        return AzureCatalog.model_validate(data)
    items = data.get("Items") if isinstance(data, dict) else data
    if not isinstance(items, list):
        raise ValueError(
            "The Azure price file is neither a saved catalog nor a Retail Prices answer"
        )
    return catalog_from_items(
        [row for row in items if isinstance(row, dict)], "file", datetime.now(UTC)
    )


def save_catalog(catalog: AzureCatalog, path: Path) -> None:
    path.write_text(catalog.model_dump_json(indent=1), encoding="utf-8")


class PriceBook:
    """Lookups over a catalog that can fetch a region it does not hold yet.

    Without ``client`` the book answers only from what it holds, and a missing region is a
    missing price (an unpriced line), never a guess."""

    def __init__(
        self,
        catalog: AzureCatalog | None,
        client: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.catalog = catalog
        self.client = client
        self.sleep = sleep
        self.notes: list[str] = []
        self.fetched = False
        self._index: dict[tuple[str, str, str], AzurePrice] = {}
        self._indexed = 0
        self._failed: set[tuple[Group, str]] = set()

    def _reindex(self) -> None:
        if self.catalog is not None and self._indexed != len(self.catalog.entries):
            self._index = {(e.service, e.key, e.region): e for e in self.catalog.entries}
            self._indexed = len(self.catalog.entries)

    def ensure(self, group: Group, region: str) -> None:
        if self.client is None or (group, region) in self._failed:
            return
        if self.catalog is not None and self.catalog.has(group, region):
            return
        try:
            fresh = fetch_prices_api(self.client, group, region, sleep=self.sleep)
        except Exception as exc:
            self._failed.add((group, region))
            self.notes.append(
                f"Azure retail prices for {group} in {region} could not be fetched: "
                f"{type(exc).__name__}"
            )
            return
        self.catalog = fresh if self.catalog is None else self.catalog.merged(fresh)
        self.fetched = True

    def get(self, service: PriceService, key: str, region: str) -> AzurePrice | None:
        self._reindex()
        return self._index.get((service, key, region))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Save Azure retail list prices for the regions you use (no sign-in needed)."
    )
    parser.add_argument("--region", action="append", required=True, help="for example eastus")
    parser.add_argument("--group", action="append", choices=GROUPS, help="default: all")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    catalog: AzureCatalog | None = None
    with httpx.Client() as client:
        for region in args.region:
            for group in args.group or GROUPS:
                fresh = fetch_prices_api(client, group, region)
                catalog = fresh if catalog is None else catalog.merged(fresh)
    assert catalog is not None
    save_catalog(catalog, args.output)
    print(f"{len(catalog.entries)} prices saved to {args.output}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
