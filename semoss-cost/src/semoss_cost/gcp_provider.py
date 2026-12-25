"""Google Cloud, as one cloud behind the common ``CloudProvider`` interface.

This is the only place that knows how Google Cloud is configured and where its price catalog
comes from. The collector itself stays in ``gcp_usage``.
"""

from collections.abc import Callable, Iterable
from datetime import datetime

from semoss_cost.cloud import CloudCollection, CloudId, CloudSyncRefused
from semoss_cost.failures import plain_failure
from semoss_cost.gcp_api import ApiClient, GcpApiError, default_client
from semoss_cost.gcp_prices import (
    GROUPS,
    GcpCatalog,
    PriceBook,
    fetch_prices_api,
    load_catalog,
)
from semoss_cost.gcp_usage import (
    GCP_POOL_EXCLUDED,
    GcpCollector,
    GcpDayLine,
    GcpSettings,
    service_notes,
)
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.semoss_usage import SyncWindow
from semoss_cost.series_forecast import BASIS_TEXT, SeriesBasis

COVERED = "Compute Engine instances, Persistent Disk and Cloud Storage buckets"


class GcpProvider:
    id: CloudId = "gcp"
    label = "GCP"
    basis: SeriesBasis = "gcp_usage_estimate"
    basis_text = BASIS_TEXT["gcp_usage_estimate"]
    price_basis = "public list price"
    exclusions = (
        "Sustained-use and committed-use discounts, credits, taxes and support are excluded."
    )
    pool_excluded = GCP_POOL_EXCLUDED
    line_type = GcpDayLine

    def __init__(
        self, settings: GcpSettings, ledger: OperationsLedger, client: ApiClient | None = None
    ) -> None:
        self.settings = settings
        self.ledger = ledger
        self.client = client

    @property
    def enabled(self) -> bool:
        return self.settings.enabled

    def _stored(self) -> GcpCatalog | None:
        payload = self.ledger.cloud_catalog_json("gcp")
        return None if payload is None else GcpCatalog.model_validate_json(payload)

    def _save(self, catalog: GcpCatalog) -> None:
        self.ledger.save_cloud_catalog_json("gcp", catalog.model_dump_json())

    def load_prices(self) -> None:
        if self.settings.enabled and self.settings.price_file is not None:
            loaded = load_catalog(self.settings.price_file)
            existing = self._stored()
            self._save(loaded if existing is None else existing.merged(loaded))

    def status(self) -> dict[str, object]:
        catalog = self._stored()
        projects, label = self.settings.projects, self.settings.label
        locations = self.settings.locations
        recognised = {} if catalog is None else catalog.recognised()
        return {
            "summary": f"{len(projects)} project{'' if len(projects) == 1 else 's'}"
            + (f" in {', '.join(locations)}" if locations else "")
            + (f"; only resources labelled {label[0]}={label[1]}" if label else "")
            + ".",
            "details": [
                f"Reads {COVERED} with read-only calls to the Compute Engine, Cloud Storage and "
                "Cloud Monitoring APIs, using the process's own Google identity (it needs "
                "Compute Viewer, Monitoring Viewer and permission to list buckets). Keys are "
                "never accepted or stored.",
                "Prices come from the Cloud Billing Catalog"
                + (
                    ", fetched on each sync with that identity."
                    if self.settings.price_api
                    else ", from the saved price file only."
                ),
                "Not yet checked against a live Google Cloud project.",
                *(
                    []
                    if catalog is None
                    else [
                        "Recognised prices: "
                        + (
                            ", ".join(
                                f"{count} {name}" for name, count in sorted(recognised.items())
                            )
                            or "none"
                        )
                        + ". If a count is 0 or far lower than expected, Google's SKU wording "
                        "was not matched and those lines are unavailable."
                    ]
                ),
            ],
            "projects": len(projects),
            "locations": locations,
            "resource_label": list(label) if label else None,
            "price_api": self.settings.price_api,
            "prices": None
            if catalog is None
            else {
                "retrieved_at": catalog.retrieved_at.isoformat(),
                "entries": len(catalog.entries),
                "recognised": recognised,
                "sources": [item.model_dump(mode="json") for item in catalog.sources],
            },
        }

    def sync(self, window: SyncWindow, now: Callable[[], datetime]) -> CloudCollection:
        stored = self._stored()
        if stored is None and not self.settings.price_api:
            raise CloudSyncRefused(
                409,
                "No GCP price catalog. Set SEMOSS_COST_GCP_PRICE_FILE "
                "or enable the Cloud Billing Catalog (SEMOSS_COST_GCP_PRICE_API=true).",
            )
        try:
            client = self.client if self.client is not None else default_client()
        except RuntimeError as exc:
            raise CloudSyncRefused(501, str(exc)) from exc
        notes: list[str] = []
        catalog = stored
        if self.settings.price_api:
            for group in GROUPS:
                try:
                    fresh = fetch_prices_api(client, group, now=now)
                except GcpApiError as exc:
                    notes.append(f"Cloud Billing Catalog for {group} failed: {exc.code}")
                except LookupError as exc:  # our own wording: which service was not found
                    notes.append(f"Cloud Billing Catalog for {group} failed: {exc}")
                except Exception as exc:
                    notes.append(f"Cloud Billing Catalog for {group} failed: {plain_failure(exc)}")
                else:
                    catalog = fresh if catalog is None else catalog.merged(fresh)
            if catalog is not None and catalog is not stored:
                self._save(catalog)
        collection = GcpCollector(self.settings, PriceBook(catalog), client).collect(window)
        # price-catalog notes come first, but never above the note that the sync stopped early
        lead = 1 if not collection.complete and collection.notes else 0
        collection.notes[lead:lead] = notes
        return collection

    def service_notes(self, services: Iterable[str]) -> list[str]:
        return service_notes(services)
