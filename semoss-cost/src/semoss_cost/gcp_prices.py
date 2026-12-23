"""Google Cloud list prices, from the Cloud Billing Catalog or a saved copy of its answer.

The catalog lists every public SKU of a service. This reads Compute Engine and Cloud Storage
and keeps only the prices the usage estimate needs: virtual machine vCPU and memory by machine
family, persistent disk capacity, and bucket capacity by storage class and location. Everything
else (operations, egress, commitments, GPUs, licences) is left out on purpose, so a figure built
from this catalog is a list-price estimate and never an invoice.

Google gives no way to read the catalog without signing in, so it is fetched with the process's
own identity, or read from a file saved earlier (the answer of ``services.skus.list`` as
``{"skus": [...]}``, or a catalog saved by this add-on).

Recognising SKUs works from their descriptions and categories, and Google words those freely.
A SKU that is not recognised is a missing price (an unavailable line), never a guess, and the
catalog counts what it saw against what it recognised so the panel can show it.
"""

import argparse
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

from pydantic import AwareDatetime, Field

from semoss_cost.aws_prices import Tier
from semoss_cost.gcp_api import BILLING_HOST, ApiClient, default_client, pages
from semoss_cost.models import Model

CATALOG_FORMAT: Literal["semoss-cost-gcp-prices/1"] = "semoss-cost-gcp-prices/1"
MAX_FILE_BYTES = 128 * 1024 * 1024
MAX_ENTRIES = 400_000

Group = Literal["compute", "storage"]
GROUPS: tuple[Group, ...] = ("compute", "storage")
SERVICE_NAMES: dict[Group, str] = {"compute": "Compute Engine", "storage": "Cloud Storage"}
PriceService = Literal["vm_core", "vm_ram", "disk", "storage"]
PriceUnit = Literal["hour", "gib_hour", "gib_month"]
_UNITS: dict[str, PriceUnit] = {"h": "hour", "GiBy.h": "gib_hour", "GiBy.mo": "gib_month"}
REGION = re.compile(r"^[a-z0-9-]{2,40}$")

_SKIP_COMPUTE = (
    "sole tenancy",
    "commitment",
    "licens",
    "gpu",
    "tpu",
    "local ssd",
    "reserved",
    "extended",
    "confidential",
    "burstable",
    "micro",
    "small",
    "shared",
    "network",
    "flex-start",
)
_SKIP_STORAGE = (
    "operation",
    "retrieval",
    "egress",
    "early",
    "class a",
    "class b",
    "replication",
    "transfer",
    "inventory",
    "bucket",
    "autoclass",
    "management",
    "dormant",
)
_CORE_RAM = re.compile(
    r"^(?:(?:Spot )?Preemptible )?(?P<family>.+?) Instance (?P<kind>Core|Ram) running in .+$",
    re.IGNORECASE,
)
_DISK = re.compile(
    r"^(?P<regional>Regional )?(?P<type>Storage|Balanced|SSD backed|Extreme) PD Capacity",
    re.IGNORECASE,
)
_STORAGE = re.compile(
    r"^(?P<class>Standard|Nearline|Coldline|Archive) Storage(?P<rest>.*)$", re.IGNORECASE
)
_DISK_TYPES = {
    "storage": "pd-standard",
    "balanced": "pd-balanced",
    "ssd backed": "pd-ssd",
    "extreme": "pd-extreme",
}
_FAMILY_WORDS = {"predefined", "amd", "arm", "intel", "spot", "preemptible"}
_FAMILY_NAMES = {
    ("compute", "optimized"): "c2",
    ("memory-optimized",): "m1",
    ("memory", "optimized"): "m1",
}


class GcpPrice(Model):
    service: PriceService
    key: str = Field(min_length=1, max_length=256)
    region: str = Field(min_length=1, max_length=64)
    unit: PriceUnit
    tiers: list[Tier] = Field(min_length=1, max_length=20)
    label: str | None = Field(default=None, max_length=256)


class GcpSource(Model):
    group: Group
    origin: Literal["file", "api"]
    skus_seen: int = Field(ge=0)


class GcpCatalog(Model):
    format: Literal["semoss-cost-gcp-prices/1"] = CATALOG_FORMAT
    retrieved_at: AwareDatetime
    sources: list[GcpSource] = Field(default_factory=list, max_length=10)
    entries: list[GcpPrice] = Field(default_factory=list, max_length=MAX_ENTRIES)
    note: str = (
        "Public list prices in USD. Sustained-use and committed-use discounts, credits, taxes "
        "and support are not included. Estimates, not invoices."
    )

    def merged(self, other: "GcpCatalog") -> "GcpCatalog":
        """Combine catalogs: ``other`` replaces everything here from the same groups."""
        refreshed = {item.group for item in other.sources}
        return GcpCatalog(
            retrieved_at=max(self.retrieved_at, other.retrieved_at),
            sources=[s for s in self.sources if s.group not in refreshed] + other.sources,
            entries=[e for e in self.entries if group_of_service(e.service) not in refreshed]
            + other.entries,
        )

    def recognised(self) -> dict[str, int]:
        """How many distinct SKU prices were recognised per service, for the status panel."""
        counts: dict[str, int] = {}
        for entry in self.entries:
            counts[entry.service] = counts.get(entry.service, 0) + 1
        return counts


def group_of_service(service: PriceService) -> Group:
    return "storage" if service == "storage" else "compute"


# ------------------------------------------------------------------------- keys the collector uses


def family_of(machine_type: str) -> str | None:
    """The price family of a machine type: ``n2-standard-4`` is ``n2``, ``custom-4-8192`` is
    ``n1-custom``. None for shared-core types, which are one flat SKU and not estimated."""
    name = machine_type.lower()
    if name in ("f1-micro", "g1-small") or re.fullmatch(r"e2-(micro|small|medium)", name):
        return None
    if name.startswith("custom-"):
        return "n1-custom"
    found = re.fullmatch(r"([a-z0-9]+)-custom-.*", name)
    if found:
        return f"{found.group(1)}-custom"
    found = re.match(r"([a-z]\d[a-z0-9]*)-", name)
    return found.group(1) if found else None


def vm_key(family: str, *, spot: bool) -> str:
    return f"{family}|{'spot' if spot else 'ondemand'}"


def storage_key(storage_class: str, scope: str) -> str:
    return f"{storage_class.lower()}|{scope}"


# ------------------------------------------------------------------------- reading SKUs


def _normal_family(text: str) -> str | None:
    words = tuple(word for word in text.lower().split() if word not in _FAMILY_WORDS)
    if words in _FAMILY_NAMES:
        return _FAMILY_NAMES[words]
    if words == ("custom",):
        return "n1-custom"
    if len(words) == 2 and words[1] == "custom":
        return f"{words[0]}-custom"
    if len(words) == 1 and re.fullmatch(r"[a-z]\d[a-z0-9]*", words[0]):
        return words[0]
    return None


def _price(info: Mapping[str, Any]) -> tuple[PriceUnit, list[Tier]] | None:
    expression = info.get("pricingExpression")
    if not isinstance(expression, Mapping):
        return None
    unit = _UNITS.get(str(expression.get("usageUnit", "")))
    rates = expression.get("tieredRates")
    if unit is None or not isinstance(rates, list) or not rates:
        return None
    tiers: list[Tier] = []
    for rate in rates:
        if not isinstance(rate, Mapping) or not isinstance(rate.get("unitPrice"), Mapping):
            return None
        money = rate["unitPrice"]
        if money.get("currencyCode") != "USD":
            return None
        try:
            usd = Decimal(str(money.get("units") or 0)) + Decimal(
                int(money.get("nanos") or 0)
            ) / Decimal(1_000_000_000)
            start = Decimal(str(rate.get("startUsageAmount") or 0))
        except (ValueError, ArithmeticError):
            return None
        if usd < 0 or start < 0:
            return None
        tiers.append(
            Tier(from_quantity=start, usd=usd.quantize(Decimal("0.000000001")).normalize())
        )
    return unit, sorted(tiers, key=lambda tier: tier.from_quantity)


def _regions(sku: Mapping[str, Any]) -> list[str]:
    found = sku.get("serviceRegions")
    return sorted(
        {item.lower() for item in found if isinstance(item, str) and REGION.match(item.lower())}
        if isinstance(found, list)
        else set()
    )


def _classify(sku: Mapping[str, Any], group: Group) -> tuple[PriceService, str, PriceUnit] | None:
    description = str(sku.get("description") or "")
    lowered = description.lower()
    category = sku.get("category") if isinstance(sku.get("category"), Mapping) else {}
    usage = str(category.get("usageType") or "")  # type: ignore[union-attr]
    infos = sku.get("pricingInfo")
    priced = (
        _price(infos[-1])
        if isinstance(infos, list) and infos and isinstance(infos[-1], Mapping)
        else None
    )
    if priced is None:
        return None
    unit, _ = priced
    if group == "compute":
        found = _DISK.match(description)
        if found and unit == "gib_month":
            kind = _DISK_TYPES[found.group("type").lower()]
            return "disk", f"{'regional-' if found.group('regional') else ''}{kind}", unit
        match = _CORE_RAM.match(description)
        if not match or any(word in lowered for word in _SKIP_COMPUTE):
            return None
        if usage and usage not in ("OnDemand", "Preemptible"):
            return None
        family = _normal_family(match.group("family"))
        if family is None:
            return None
        spot = usage == "Preemptible" or lowered.startswith(("spot ", "preemptible "))
        core = match.group("kind").lower() == "core"
        if unit != ("hour" if core else "gib_hour"):
            return None
        return ("vm_core" if core else "vm_ram"), vm_key(family, spot=spot), unit
    match = _STORAGE.match(description)
    if not match or unit != "gib_month" or any(word in lowered for word in _SKIP_STORAGE):
        return None
    rest = match.group("rest").lower()
    scope = "multi" if "multi-region" in rest else "dual" if "dual-region" in rest else "region"
    return "storage", storage_key(match.group("class"), scope), unit


def build_entries(skus: Iterable[Mapping[str, Any]], group: Group) -> list[GcpPrice]:
    """One entry per recognised price and region."""
    found: dict[tuple[PriceService, str, str], GcpPrice] = {}
    for sku in skus:
        classified = _classify(sku, group)
        if classified is None:
            continue
        service, key, unit = classified
        infos = sku["pricingInfo"]
        priced = _price(infos[-1])
        assert priced is not None
        for region in _regions(sku):
            found.setdefault(
                (service, key, region),
                GcpPrice(
                    service=service,
                    key=key,
                    region=region,
                    unit=unit,
                    tiers=priced[1],
                    label=str(sku.get("description") or "")[:256] or None,
                ),
            )
    return [found[slot] for slot in sorted(found)]


def catalog_from_skus(
    skus: Sequence[Mapping[str, Any]],
    group: Group,
    origin: Literal["file", "api"],
    retrieved_at: datetime,
) -> GcpCatalog:
    return GcpCatalog(
        retrieved_at=retrieved_at,
        sources=[GcpSource(group=group, origin=origin, skus_seen=len(skus))],
        entries=build_entries(skus, group),
    )


def fetch_prices_api(
    client: ApiClient,
    group: Group,
    *,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> GcpCatalog:
    """One service's whole public catalog. Raises on a failed request."""
    wanted = SERVICE_NAMES[group]
    service_id = next(
        (
            str(item["serviceId"])
            for item in pages(
                client, f"{BILLING_HOST}/v1/services", {"pageSize": "500"}, "services"
            )
            if item.get("displayName") == wanted and isinstance(item.get("serviceId"), str)
        ),
        None,
    )
    if service_id is None or not re.fullmatch(r"[A-Za-z0-9-]{8,32}", service_id):
        raise LookupError(f"{wanted} is not in the Cloud Billing catalog")
    skus = list(
        pages(
            client,
            f"{BILLING_HOST}/v1/services/{service_id}/skus",
            {"currencyCode": "USD", "pageSize": "5000"},
            "skus",
        )
    )
    return catalog_from_skus(skus, group, "api", now())


def load_catalog(path: Path) -> GcpCatalog:
    """A catalog saved by this add-on, or a ``skus.list`` answer (``{"skus": [...]}``).

    A raw answer holds one service, so its group is read from the SKUs themselves: a catalog of
    disks and machines is Compute Engine, one of storage classes is Cloud Storage."""
    import json

    if path.stat().st_size > MAX_FILE_BYTES:
        raise ValueError("The GCP price file is larger than 128 MiB")
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, dict) and data.get("format") == CATALOG_FORMAT:
        return GcpCatalog.model_validate(data)
    skus = data.get("skus") if isinstance(data, dict) else data
    if not isinstance(skus, list):
        raise ValueError("The GCP price file is neither a saved catalog nor a SKU list")
    rows = [row for row in skus if isinstance(row, dict)]
    now = datetime.now(UTC)
    catalogs = [catalog_from_skus(rows, group, "file", now) for group in GROUPS]
    with_prices = [item for item in catalogs if item.entries]
    return GcpCatalog(
        retrieved_at=now,
        sources=[source for item in (with_prices or catalogs[:1]) for source in item.sources],
        entries=[entry for item in with_prices for entry in item.entries],
    )


def save_catalog(catalog: GcpCatalog, path: Path) -> None:
    path.write_text(catalog.model_dump_json(indent=1), encoding="utf-8")


class PriceBook:
    def __init__(self, catalog: GcpCatalog | None) -> None:
        self.catalog = catalog
        self._index: dict[tuple[str, str, str], GcpPrice] = {}
        if catalog is not None:
            self._index = {(e.service, e.key, e.region): e for e in catalog.entries}

    def get(self, service: PriceService, key: str, region: str) -> GcpPrice | None:
        return self._index.get((service, key, region.lower()))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Save Google Cloud list prices for Compute Engine and Cloud Storage. "
        "Needs a Google sign-in (Application Default Credentials) and the gcp extra."
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    client = default_client()
    catalog: GcpCatalog | None = None
    for group in GROUPS:
        fresh = fetch_prices_api(client, group)
        catalog = fresh if catalog is None else catalog.merged(fresh)
    assert catalog is not None
    save_catalog(catalog, args.output)
    print(f"{len(catalog.entries)} prices saved to {args.output}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
