"""Stand-ins for the Google Cloud REST APIs, shaped like the documented responses."""

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from semoss_cost.gcp_api import (
    COMPUTE_HOST,
    MONITORING_HOST,
    STORAGE_HOST,
    GcpApiError,
)
from semoss_cost.gcp_prices import PriceBook, load_catalog

PROJECT = "acme-prod-123456"
OTHER = "acme-dev-654321"
SAMPLE = Path(__file__).parent / "gcp_sku_sample.json"
GIB = 1024**3


def day(n: int = 1) -> datetime:
    return datetime(2026, 12, n, tzinfo=UTC)


def points(
    first: datetime, hours: int, value: float, key: str = "int64Value"
) -> list[dict[str, Any]]:
    """One point per hour, stamped (as Google does) with the end of the hour it covers."""
    out = []
    for n in range(hours):
        end = first + timedelta(hours=n + 1)
        out.append(
            {
                "interval": {
                    "startTime": (end - timedelta(hours=1)).isoformat(),
                    "endTime": end.isoformat(),
                },
                "value": {key: str(int(value)) if key == "int64Value" else value},
            }
        )
    return out


def timeseries(
    pts: list[dict[str, Any]], *, resource: Mapping[str, str] | None = None, **metric: str
) -> dict[str, Any]:
    return {
        "metric": {"labels": metric},
        "resource": {"labels": dict(resource or {})},
        "points": pts,
    }


class FakeGoogle:
    """Answers GETs from a table of url -> body, error or function; records every call."""

    def __init__(self, routes: Mapping[str, Any] | None = None) -> None:
        self.routes = dict(routes or {})
        self.calls: list[tuple[str, dict[str, str]]] = []

    def get(self, url: str, params: Mapping[str, str] | None = None) -> Mapping[str, Any]:
        self.calls.append((url, dict(params or {})))
        if url not in self.routes:
            raise GcpApiError(404, "NOT_FOUND")
        found = self.routes[url]
        if isinstance(found, Exception):
            raise found
        return found(params or {}) if callable(found) else found  # type: ignore[no-any-return]

    def called(self, url: str) -> list[dict[str, str]]:
        return [p for u, p in self.calls if u == url]


def metrics_url(project: str = PROJECT) -> str:
    return f"{MONITORING_HOST}/v3/projects/{project}/timeSeries"


def by_metric(table: Mapping[str, list[dict[str, Any]]]) -> Any:
    """A Cloud Monitoring answer that depends on which metric was asked for."""

    def answer(params: Mapping[str, str]) -> dict[str, Any]:
        for name, series in table.items():
            if f'"{name}"' in params["filter"]:
                return {"timeSeries": series}
        return {}

    return answer


def project(
    *,
    name: str = PROJECT,
    instances: list[dict[str, Any]] | None = None,
    disks: list[dict[str, Any]] | None = None,
    buckets: list[dict[str, Any]] | None = None,
    uptime: list[dict[str, Any]] | None = None,
    stored: list[dict[str, Any]] | None = None,
    machine_types: Mapping[tuple[str, str], tuple[int, int]] | None = None,
) -> FakeGoogle:
    base = f"{COMPUTE_HOST}/compute/v1/projects/{name}"
    routes: dict[str, Any] = {
        f"{base}/aggregated/instances": {
            "items": {"zones/us-central1-a": {"instances": instances or []}}
        },
        f"{base}/aggregated/disks": {"items": {"zones/us-central1-a": {"disks": disks or []}}},
        f"{STORAGE_HOST}/storage/v1/b": {"items": buckets or []},
        metrics_url(name): by_metric(
            {
                "compute.googleapis.com/instance/uptime": uptime or [],
                "storage.googleapis.com/storage/total_bytes": stored or [],
            }
        ),
    }
    for (zone, machine), (cpus, memory) in (machine_types or {}).items():
        routes[f"{base}/zones/{zone}/machineTypes/{machine}"] = {
            "guestCpus": cpus,
            "memoryMb": memory,
        }
    return FakeGoogle(routes)


def sample_book() -> PriceBook:
    return PriceBook(load_catalog(SAMPLE))
