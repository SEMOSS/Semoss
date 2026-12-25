"""What every cloud's usage estimate has in common.

A cloud (AWS today; Azure and GCP are meant to follow) is read with the process's own
identity, never from an invoice. Each one turns what it observes into the same shape, one
``CloudDayLine`` per day and resource, priced at list price, and each one answers the same
few questions behind a ``CloudProvider``. Everything after that point (stored lines,
shared-cost pools, forecast series, the Cost tab) works from that shape and does not know
which cloud made it.

A line with no price is unavailable, not zero. Estimates from different clouds are separate
series and are never added into one total.
"""

from collections import defaultdict
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import TYPE_CHECKING, Annotated, Literal, Protocol

from pydantic import Field

from semoss_cost.costing import CostPool
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

if TYPE_CHECKING:
    from semoss_cost.series_forecast import SeriesBasis

# The clouds the add-on has a name for. Which of them can actually be read is decided by the
# providers a deployment registers, not by this list.
CloudId = Literal["aws", "azure", "gcp"]

CLOUD_LABELS: dict[CloudId, str] = {"aws": "AWS", "azure": "Azure", "gcp": "GCP"}

NOTE_LIMIT = 200


def money(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)


def days_in(window: SyncWindow) -> list[date]:
    return [window.start + timedelta(days=n) for n in range((window.end - window.start).days)]


class CloudDayLine(Model):
    """One estimated day of one resource. ``service`` is the cloud's own service name."""

    cloud: CloudId
    day: date
    service: str
    component: str
    resource_id: str = Field(min_length=1, max_length=1024)
    resource_name: str | None = Field(default=None, max_length=512)
    region: str
    quantity: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]
    unit: str
    unit_usd: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    amount_usd: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    formula: str = Field(max_length=1024)
    note: str | None = Field(default=None, max_length=512)

    @property
    def key(self) -> tuple[str, str, str, str, str]:
        return (self.day.isoformat(), self.service, self.component, self.resource_id, self.region)


StepState = Literal["read", "denied", "refused", "unreachable", "failed", "timed_out"]


class StepOutcome(Model):
    """What happened when one step (one service in one region, subscription or project) was read.

    This is what the setup panel is built from, so it never has to read the notes' wording. A
    ``reason`` is in plain words and never carries a library's own text.
    """

    step: str = Field(max_length=120)
    scope: str = Field(max_length=200)
    state: StepState
    reason: str | None = Field(default=None, max_length=300)
    # how many lines a step that was read produced; 0 means it ran and found nothing to count
    lines: int | None = Field(default=None, ge=0)


class CloudCollection(Model):
    """What one sync of one cloud read."""

    lines: list[CloudDayLine] = Field(default_factory=list)
    # one entry per step the sync tried, in the order tried
    steps: list[StepOutcome] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)
    # False when the time budget ran out; ``not_reached`` then names what was never read.
    complete: bool = True
    not_reached: list[str] = Field(default_factory=list)
    # services whose earlier stored lines a partial sync must keep
    kept_services: list[str] = Field(default_factory=list)


class CloudSyncRefused(Exception):
    """A sync cannot run, with the status and the words to give the administrator."""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


class CloudProvider(Protocol):
    """One cloud, as the routes, the forecast and the allocation engine see it."""

    @property
    def id(self) -> CloudId: ...

    @property
    def label(self) -> str:
        """How the cloud is named on the page, for example "AWS"."""
        ...

    @property
    def basis(self) -> "SeriesBasis":
        """The forecast series basis its estimates are filed under."""
        ...

    @property
    def basis_text(self) -> str: ...

    @property
    def price_basis(self) -> str:
        """For example "on-demand list price"."""
        ...

    @property
    def exclusions(self) -> str:
        """What a list-price estimate leaves out, as one sentence."""
        ...

    @property
    def pool_excluded(self) -> frozenset[str]:
        """Services shown but not allocated as shared cost (already counted elsewhere)."""
        ...

    @property
    def line_type(self) -> type[CloudDayLine]: ...

    @property
    def enabled(self) -> bool: ...

    def load_prices(self) -> None:
        """Read any configured price file into the ledger (called once at startup)."""
        ...

    def status(self) -> dict[str, object]:
        """What only this cloud knows, for the page and the API.

        ``summary`` is one sentence about how it is set up (regions, accounts...), ``details``
        is a list of sentences the page shows beneath it, and ``prices`` (when it has a price
        catalog) is ``{"entries": n, "retrieved_at": iso}``. Anything else is passed through."""
        ...

    def sync(self, window: SyncWindow, now: Callable[[], datetime]) -> CloudCollection:
        """Read the window. Raises ``CloudSyncRefused`` when it cannot run."""
        ...

    def service_notes(self, services: Iterable[str]) -> list[str]:
        """Caveats for the services an estimate holds lines for."""
        ...


def cap_notes(notes: list[str], limit: int = NOTE_LIMIT) -> list[str]:
    """The notes to return: at most ``limit``, the last one saying how many were left out."""
    if len(notes) <= limit:
        return notes
    left_out = len(notes) - (limit - 1)
    return [*notes[: limit - 1], f"{left_out} more notes are not shown."]


def totals_by_service(lines: Iterable[CloudDayLine]) -> dict[str, tuple[Decimal, int]]:
    """Known USD per service and how many lines had no price (so were left out)."""
    known: dict[str, Decimal] = defaultdict(Decimal)
    unpriced: dict[str, int] = defaultdict(int)
    for line in lines:
        if line.amount_usd is None:
            unpriced[line.service] += 1
        else:
            known[line.service] += line.amount_usd
    return {
        service: (known[service], unpriced[service])
        for service in sorted(set(known) | set(unpriced))
    }


def estimate_pools(
    lines: Iterable[CloudDayLine],
    cloud: CloudId,
    label: str,
    excluded: frozenset[str] = frozenset(),
) -> tuple[list[tuple[CostPool, Decimal]], list[str]]:
    """Turn one cloud's priced estimate lines into shared-cost pools for the allocation engine.

    Unpriced lines are left out and reported; they are never treated as zero. A service in
    ``excluded`` is not a shared pool, for example model spend that SEMOSS already prices per
    user from rates, so allocating it too would count the same spend twice. It stays visible
    as a cross-check.
    """
    summary = {
        service: figures
        for service, figures in totals_by_service(lines).items()
        if service not in excluded
    }
    pools: list[tuple[CostPool, Decimal]] = []
    warnings: list[str] = []
    for service, (amount, unpriced) in summary.items():
        if amount > 0:
            pools.append(
                (
                    CostPool(
                        id=f"{cloud}-{service}",
                        name=f"{label} {service} usage estimate",
                        monthly_usd=Decimal(0),
                    ),
                    money(amount),
                )
            )
        if unpriced:
            warnings.append(
                f"{cloud}-{service}: {unpriced} estimate lines have no price and are excluded."
            )
    return pools, warnings
