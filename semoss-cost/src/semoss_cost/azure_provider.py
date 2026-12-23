"""Azure, as one cloud behind the common ``CloudProvider`` interface.

This is the only place that knows how Azure is configured and where its price catalog comes
from. The collector itself stays in ``azure_usage``.
"""

from collections.abc import Callable, Iterable
from datetime import datetime

import httpx

from semoss_cost.azure_prices import AzureCatalog, PriceBook, load_catalog
from semoss_cost.azure_usage import (
    AZURE_POOL_EXCLUDED,
    ArmClient,
    AzureCollector,
    AzureDayLine,
    AzureSettings,
    default_client,
    service_notes,
)
from semoss_cost.cloud import CloudCollection, CloudId, CloudSyncRefused
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.semoss_usage import SyncWindow
from semoss_cost.series_forecast import BASIS_TEXT, SeriesBasis

COVERED = (
    "virtual machines and scale sets, managed disks, blob storage and PostgreSQL and MySQL "
    "flexible servers"
)


class AzureProvider:
    id: CloudId = "azure"
    label = "Azure"
    basis: SeriesBasis = "azure_usage_estimate"
    basis_text = BASIS_TEXT["azure_usage_estimate"]
    price_basis = "retail list price"
    exclusions = (
        "Discounts, reservations, savings plans, credits, taxes, support and software "
        "licences are excluded."
    )
    pool_excluded = AZURE_POOL_EXCLUDED
    line_type = AzureDayLine

    def __init__(
        self,
        settings: AzureSettings,
        ledger: OperationsLedger,
        client: ArmClient | None = None,
        price_client: httpx.Client | None = None,
    ) -> None:
        self.settings = settings
        self.ledger = ledger
        self.client = client
        self.price_client = price_client

    @property
    def enabled(self) -> bool:
        return self.settings.enabled

    def _stored(self) -> AzureCatalog | None:
        payload = self.ledger.cloud_catalog_json("azure")
        return None if payload is None else AzureCatalog.model_validate_json(payload)

    def _save(self, catalog: AzureCatalog) -> None:
        self.ledger.save_cloud_catalog_json("azure", catalog.model_dump_json())

    def load_prices(self) -> None:
        if self.settings.enabled and self.settings.price_file is not None:
            loaded = load_catalog(self.settings.price_file)
            existing = self._stored()
            self._save(loaded if existing is None else existing.merged(loaded))

    def status(self) -> dict[str, object]:
        catalog = self._stored()
        subscriptions = self.settings.subscriptions
        tag, locations = self.settings.tag, self.settings.locations
        return {
            "summary": f"{len(subscriptions)} subscription{'' if len(subscriptions) == 1 else 's'}"
            + (f" in {', '.join(locations)}" if locations else "")
            + (f"; only resources tagged {tag[0]}={tag[1]}" if tag else "")
            + ".",
            "details": [
                f"Reads {COVERED} with read-only calls to Azure Resource Manager and Azure "
                "Monitor, using the process's own Azure identity (it needs Reader and "
                "Monitoring Reader). Keys are never accepted or stored.",
                "Prices come from the public Azure Retail Prices API"
                + (
                    ", fetched for each region as needed."
                    if self.settings.price_api
                    else ", from the saved price file only."
                ),
                "Not yet checked against a live Azure subscription.",
            ],
            "subscriptions": len(subscriptions),
            "locations": locations,
            "tag": list(tag) if tag else None,
            "price_api": self.settings.price_api,
            "prices": None
            if catalog is None
            else {
                "retrieved_at": catalog.retrieved_at.isoformat(),
                "entries": len(catalog.entries),
                "sources": [item.model_dump(mode="json") for item in catalog.sources],
            },
        }

    def sync(self, window: SyncWindow, now: Callable[[], datetime]) -> CloudCollection:
        stored = self._stored()
        if stored is None and not self.settings.price_api:
            raise CloudSyncRefused(
                409,
                "No Azure price catalog. Set SEMOSS_COST_AZURE_PRICE_FILE "
                "or enable the Retail Prices API (SEMOSS_COST_AZURE_PRICE_API=true).",
            )
        owned = None
        fetcher = self.price_client
        if self.settings.price_api and fetcher is None:
            fetcher = owned = httpx.Client(timeout=30)
        try:
            client = self.client if self.client is not None else default_client(self.settings)
        except RuntimeError as exc:
            if owned is not None:
                owned.close()
            raise CloudSyncRefused(501, str(exc)) from exc
        book = PriceBook(stored, fetcher if self.settings.price_api else None)
        try:
            collection = AzureCollector(self.settings, book, client).collect(window)
        finally:
            if owned is not None:
                owned.close()
        if book.fetched and book.catalog is not None:
            self._save(book.catalog)
        return collection

    def service_notes(self, services: Iterable[str]) -> list[str]:
        return service_notes(services)
