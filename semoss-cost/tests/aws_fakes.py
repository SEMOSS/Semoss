"""Small stand-ins for AWS clients and price files, shaped like the real responses."""

import json
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Any

REGION = "us-gov-west-1"


def utc(year: int, month: int, day: int, hour: int = 0) -> datetime:
    return datetime(year, month, day, hour, tzinfo=UTC)


class Paginated:
    def __init__(self, pages: list[Mapping[str, Any]]) -> None:
        self.pages = pages

    def paginate(self, **kwargs: Any) -> Iterable[Mapping[str, Any]]:
        self.kwargs = kwargs
        return self.pages


class FakeClient:
    """Answers get_paginator and named calls from tables the test fills in."""

    def __init__(self, **responses: Any) -> None:
        self.responses = responses
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.pagers: dict[str, Paginated] = {}

    def get_paginator(self, operation: str) -> Paginated:
        pager = Paginated(self.responses.get(operation, []))
        self.pagers[operation] = pager
        return pager

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_") or name not in self.responses:
            raise AttributeError(name)

        def call(**kwargs: Any) -> Any:
            self.calls.append((name, kwargs))
            value = self.responses[name]
            return value(**kwargs) if callable(value) else value

        return call


class EmptyClient:
    """A service the test does not care about: it exists and has nothing in it."""

    def get_paginator(self, operation: str) -> Paginated:
        return Paginated([])

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        return lambda **kwargs: {}


class FakeSession:
    def __init__(self, **clients: FakeClient | Exception) -> None:
        self.clients = clients
        self.requested: list[tuple[str, str | None]] = []

    def client(self, service: str, region_name: str | None = None) -> Any:
        self.requested.append((service, region_name))
        found = self.clients.get(service) or EmptyClient()
        if isinstance(found, Exception):
            raise found
        return found


def hourly(day: datetime, hours: int) -> list[dict[str, Any]]:
    return [{"Timestamp": day.replace(hour=hour), "SampleCount": 1.0} for hour in range(hours)]


def term(*dimensions: tuple[str, str, str, str]) -> dict[str, Any]:
    """One on-demand term from (unit, begin, end, usd) price dimensions."""
    return {
        "offerTermCode": "JRTCKXETXF",
        "priceDimensions": {
            f"rate{index}": {
                "unit": unit,
                "beginRange": begin,
                "endRange": end,
                "pricePerUnit": {"USD": usd},
            }
            for index, (unit, begin, end, usd) in enumerate(dimensions)
        },
    }


def product(family: str | None, **attributes: str) -> dict[str, Any]:
    attrs = {"regionCode": REGION, **attributes}
    return {"productFamily": family, "attributes": attrs}


def offer(
    products: dict[str, dict[str, Any]], terms: dict[str, dict[str, Any]], date: str = "2026-12-10"
) -> dict[str, Any]:
    for sku, item in products.items():
        item["sku"] = sku
    return {
        "publicationDate": f"{date}T00:00:00Z",
        "products": products,
        "terms": {"OnDemand": {sku: {f"{sku}.T": value} for sku, value in terms.items()}},
    }


def write_offer(path: Any, document: dict[str, Any]) -> None:
    path.write_text(json.dumps(document))
