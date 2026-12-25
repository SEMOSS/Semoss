"""AWS, as one cloud behind the common ``CloudProvider`` interface.

This is the only place that knows how AWS is configured, which partition it is in and how its
price catalog is refreshed. The collector itself stays in ``aws_usage``.
"""

from collections.abc import Callable, Iterable
from datetime import datetime

from semoss_cost.aws_partition import PartitionInfo, detect_partition
from semoss_cost.aws_prices import (
    OFFER_CODES,
    IndexedCatalog,
    fetch_prices_api,
    load_catalog,
)
from semoss_cost.aws_usage import (
    AWS_POOL_EXCLUDED,
    AwsCollector,
    AwsDayLine,
    AwsSettings,
    Session,
    default_session,
    service_notes,
)
from semoss_cost.cloud import CloudCollection, CloudId, CloudSyncRefused
from semoss_cost.failures import aws_code, plain_failure
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.semoss_usage import SyncWindow
from semoss_cost.series_forecast import BASIS_TEXT, SeriesBasis


class AwsProvider:
    id: CloudId = "aws"
    label = "AWS"
    basis: SeriesBasis = "aws_usage_estimate"
    basis_text = BASIS_TEXT["aws_usage_estimate"]
    price_basis = "on-demand list price"
    exclusions = "Discounts, reservations, savings plans, credits, taxes and support are excluded."
    pool_excluded = AWS_POOL_EXCLUDED
    line_type = AwsDayLine

    def __init__(
        self, settings: AwsSettings, ledger: OperationsLedger, session: Session | None
    ) -> None:
        self.settings = settings
        self.ledger = ledger
        self.session = session
        self._partition: list[PartitionInfo] = []

    @property
    def enabled(self) -> bool:
        return self.settings.enabled

    def partition(self) -> PartitionInfo:
        """The partition, confirmed once with the credentials (a failed check is retried)."""
        if self._partition:
            return self._partition[0]
        session = self.session
        if session is None and self.settings.enabled:
            try:
                session = default_session()
            except Exception:
                session = None
        info = detect_partition(self.settings.regions, session)
        if info.decided_by == "credentials":
            self._partition.append(info)
        return info

    def refresh_prices(self, notes: list[str]) -> None:
        """Optional live refresh; any failure keeps the stored catalog and says so."""
        if not (self.settings.enabled and self.settings.price_api):
            return
        info = self.partition()
        if info.decided_by == "credentials" and any(
            path.id == "price_list_api" and path.reachable == "no" for path in info.paths
        ):
            fallback = (
                "Using the price catalog already stored."
                if self.ledger.aws_catalog() is not None
                else "No price catalog is stored either: set SEMOSS_COST_AWS_PRICE_FILE to a file "
                "built with `python -m semoss_cost.aws_prices`."
            )
            notes.append(
                f"Price List API skipped: it is not served in {info.partition}. {fallback}"
            )
            return
        try:
            session = self.session if self.session is not None else default_session()
            client = session.client("pricing", region_name="us-east-1")
        except Exception as exc:
            notes.append(f"Price List API unavailable: {plain_failure(exc)}")
            return
        current = self.ledger.aws_catalog()
        for region in self.settings.regions:
            for offer in OFFER_CODES:
                try:
                    fresh = fetch_prices_api(client, offer, region)
                except Exception as exc:
                    notes.append(
                        f"Price List API for {offer} in {region} failed: "
                        f"{aws_code(exc) or plain_failure(exc)}"
                    )
                    continue
                if fresh.entries:
                    current = fresh if current is None else current.merged(fresh)
        if current is not None:
            self.ledger.save_aws_catalog(current)

    def load_prices(self) -> None:
        if self.settings.enabled and self.settings.price_file is not None:
            loaded = load_catalog(self.settings.price_file)
            existing = self.ledger.aws_catalog()
            self.ledger.save_aws_catalog(loaded if existing is None else existing.merged(loaded))

    def status(self) -> dict[str, object]:
        catalog = self.ledger.aws_catalog()
        partition = self.partition()
        reach = {"yes": "available", "no": "not reachable from here", "unknown": "not verified"}
        tag = self.settings.tag
        return {
            "summary": f"Regions: {', '.join(self.settings.regions)}"
            + (f"; only resources tagged {tag[0]}={tag[1]}" if tag else "")
            + ".",
            "details": [
                f"{partition.label}, "
                + (
                    "confirmed with the credentials"
                    if partition.decided_by == "credentials"
                    else "taken from the configured regions"
                )
                + f". {' '.join(partition.notes)}",
                *(
                    f"{path.name}: {reach[path.reachable]}"
                    + ("" if path.in_this_add_on else "; this add-on does not read it yet")
                    + f". {path.detail}"
                    for path in partition.paths
                ),
            ],
            "regions": self.settings.regions,
            "tag": list(self.settings.tag) if self.settings.tag else None,
            "price_api": self.settings.price_api,
            "bedrock_calls": self.settings.bedrock_log_group is not None,
            "partition": partition.model_dump(mode="json"),
            "prices": None
            if catalog is None
            else {
                "retrieved_at": catalog.retrieved_at.isoformat(),
                "entries": len(catalog.entries),
                "sources": [item.model_dump(mode="json") for item in catalog.sources],
            },
        }

    def sync(self, window: SyncWindow, now: Callable[[], datetime]) -> CloudCollection:
        notes: list[str] = []
        self.refresh_prices(notes)
        catalog = self.ledger.aws_catalog()
        if catalog is None:
            raise CloudSyncRefused(409, self.no_catalog_message(notes))
        collection = AwsCollector(
            self.settings, IndexedCatalog(catalog), self.session, now=now
        ).collect(window)
        # price-catalog notes come first, but never above the note that the sync stopped early
        lead = 1 if not collection.complete and collection.notes else 0
        collection.notes[lead:lead] = notes
        if collection.not_reached and collection.notes and not collection.lines:
            # refused credentials may be valid in the other partition: say so when it is known
            mismatch = [
                note for note in self.partition().notes if note.startswith("The credentials are in")
            ]
            if mismatch:
                collection.notes.insert(1, mismatch[0])
        return collection

    def no_catalog_message(self, notes: list[str]) -> str:
        """Why there is no price catalog, and the one thing that fixes it in this partition."""
        info = self.partition()
        api_closed = any(
            path.id == "price_list_api" and path.reachable == "no" for path in info.paths
        )
        head = "No AWS price catalog."
        if api_closed:
            return (
                f"{head} The Price List API is not served in {info.partition}, so a price file "
                "is needed: build one with `python -m semoss_cost.aws_prices` and set "
                "SEMOSS_COST_AWS_PRICE_FILE to it."
            )
        if self.settings.price_api:
            tried = f" ({'; '.join(notes[:2])})" if notes else ""
            return (
                f"{head} The Price List API was tried and gave no prices{tried}. Fix that, or "
                "set SEMOSS_COST_AWS_PRICE_FILE to a price file."
            )
        return (
            f"{head} Set SEMOSS_COST_AWS_PRICE_FILE to a price file, or turn on the Price "
            "List API with SEMOSS_COST_AWS_PRICE_API=true."
        )

    def service_notes(self, services: Iterable[str]) -> list[str]:
        return service_notes(services)
