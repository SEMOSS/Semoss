"""Stand-ins for Azure Resource Manager and Azure Monitor, shaped like the real responses."""

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from semoss_cost.azure_prices import PriceBook, load_catalog
from semoss_cost.azure_usage import ArmError

SUB = "11111111-2222-3333-4444-555555555555"
OTHER_SUB = "99999999-8888-7777-6666-555555555555"
SAMPLE = Path(__file__).parent / "azure_retail_sample.json"
PROVIDERS = {
    "vms": "Microsoft.Compute/virtualMachines",
    "scale_sets": "Microsoft.Compute/virtualMachineScaleSets",
    "disks": "Microsoft.Compute/disks",
    "accounts": "Microsoft.Storage/storageAccounts",
    "postgres": "Microsoft.DBforPostgreSQL/flexibleServers",
    "mysql": "Microsoft.DBforMySQL/flexibleServers",
}


def rid(kind: str, name: str, group: str = "rg1", sub: str = SUB) -> str:
    return f"/subscriptions/{sub}/resourceGroups/{group}/providers/{kind}/{name}"


def hourly(
    first: datetime, hours: int, key: str = "count", value: float = 60.0
) -> list[dict[str, Any]]:
    return [
        {"timeStamp": (first + timedelta(hours=n)).isoformat(), key: value} for n in range(hours)
    ]


def day(n: int = 1) -> datetime:
    return datetime(2026, 12, n, tzinfo=UTC)


def series(data: list[dict[str, Any]], **dimensions: str) -> dict[str, Any]:
    return {
        "metadatavalues": [{"name": {"value": k}, "value": v} for k, v in dimensions.items()],
        "data": data,
    }


def metric(*timeseries: dict[str, Any]) -> dict[str, Any]:
    return {"value": [{"timeseries": list(timeseries)}]}


class FakeArm:
    """Answers GETs from a table of path -> body, error or function, and records every call."""

    def __init__(self, routes: Mapping[str, Any] | None = None) -> None:
        self.routes = dict(routes or {})
        self.calls: list[tuple[str, dict[str, str]]] = []

    def get(self, target: str, params: Mapping[str, str] | None = None) -> Mapping[str, Any]:
        self.calls.append((target, dict(params or {})))
        if target not in self.routes:
            if target.endswith("/providers/microsoft.insights/metrics"):
                return {"value": []}
            raise ArmError(404, "NotFound")
        found = self.routes[target]
        if isinstance(found, Exception):
            raise found
        result = found(params) if callable(found) else found
        return result  # type: ignore[no-any-return]

    def metric_calls(self) -> list[dict[str, str]]:
        return [p for t, p in self.calls if t.endswith("/providers/microsoft.insights/metrics")]


def estate(
    *,
    sub: str = SUB,
    metrics: Mapping[str, dict[str, Any]] | None = None,
    **resources: list[dict[str, Any]],
) -> FakeArm:
    """One subscription: lists of resources by kind, and metric answers by resource id."""
    routes: dict[str, Any] = {
        f"/subscriptions/{sub}/providers/{provider}": {"value": resources.get(kind, [])}
        for kind, provider in PROVIDERS.items()
    }
    for resource_id, body in (metrics or {}).items():
        routes[f"{resource_id}/providers/microsoft.insights/metrics"] = body
    return FakeArm(routes)


def sample_book() -> PriceBook:
    return PriceBook(load_catalog(SAMPLE))
