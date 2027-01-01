from typing import Protocol

from semoss_cost.models import BillingBatch


class BillingAdapter(Protocol):
    """Translate provider input into validated, source-keyed ledger changes."""

    def normalize(self, batch: BillingBatch) -> BillingBatch: ...


class FixtureAdapter:
    """Accept synthetic normalized records without contacting a provider."""

    def normalize(self, batch: BillingBatch) -> BillingBatch:
        return batch.model_copy(deep=True)


ADAPTERS: dict[str, BillingAdapter] = {"fixture": FixtureAdapter()}
