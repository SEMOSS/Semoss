import hashlib
from collections.abc import Iterable
from datetime import UTC, date, datetime, tzinfo
from decimal import ROUND_HALF_UP, Decimal, localcontext
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, BeforeValidator, Field, PlainSerializer, model_validator

from semoss_cost.days import local_day
from semoss_cost.models import Identifier, Model, Money, Text, require_decimal_string
from semoss_cost.semoss_usage import Count, NativeUsageRow, SourceID, SyncWindow
from semoss_cost.usage import Rate

Kind = Literal["model", "database"]
Basis = Literal["semoss_recorded_model_cost", "usage_estimate", "allocated_infrastructure"]
Amount = Annotated[Money, BeforeValidator(require_decimal_string), Field(ge=0)]
PositiveAmount = Annotated[Money, BeforeValidator(require_decimal_string), Field(gt=0)]
MICRO = Decimal("0.000001")


class CostEvent(Model):
    event_id: SourceID
    kind: Kind
    occurred_at: AwareDatetime
    ended_at: AwareDatetime | None = None
    resource_id: SourceID
    user_id: SourceID | None = None
    login_type: SourceID | None = None
    application_id: SourceID | None = None
    transaction_id: SourceID | None = None
    input_tokens: Count | None = None
    output_tokens: Count | None = None
    duration_ms: (
        Annotated[
            Decimal,
            Field(ge=0, le=9_223_372_036_854_775_807, allow_inf_nan=False),
            # Milliseconds are a plain number in JSON, not a decimal string like "3641.0".
            PlainSerializer(float, return_type=float, when_used="json"),
        ]
        | None
    ) = None
    failed: Annotated[bool, Field(strict=True)] | None = None
    recorded_usd: Amount | None = None
    special_token_pricing: bool = False
    special_tokens_unreported: bool = False
    billed_source_type: SourceID | None = None
    billed_subject_id: SourceID | None = None
    billed_subject_type: SourceID | None = None

    @model_validator(mode="after")
    def coherent_metadata(self) -> Self:
        if self.ended_at is not None and self.ended_at < self.occurred_at:
            raise ValueError("Query end precedes its start")
        if self.kind != "model" and self.recorded_usd is not None:
            raise ValueError("Only model metadata supplies a SEMOSS-recorded cost")
        return self


class Scope(Model):
    kind: Literal["deployment", "user", "application", "resource"] = "deployment"
    id: SourceID | None = None
    login_type: SourceID | None = None

    @model_validator(mode="after")
    def exact_scope(self) -> Self:
        if self.kind == "deployment":
            if self.id is not None or self.login_type is not None:
                raise ValueError("Deployment scope has no subject ID")
        elif self.id is None or (self.kind == "user") != (self.login_type is not None):
            raise ValueError("Subject ID required; user scope requires the exact login type")
        return self

    def matches(self, event: CostEvent) -> bool:
        if self.kind == "deployment":
            return True
        if self.kind == "user":
            return self.id == event.user_id and self.login_type == event.login_type
        return self.id == (
            event.application_id if self.kind == "application" else event.resource_id
        )

    @property
    def key(self) -> str:
        return self.model_dump_json()


class ResourceRate(Model):
    resource_id: SourceID
    kind: Kind
    unit: Literal["request", "query_second", "tokens"]
    price: Rate
    output_price: Rate | None = None
    note: Text = "Operator-supplied assumption, not a provider invoice"

    @model_validator(mode="after")
    def applicable_unit(self) -> Self:
        if self.unit == "tokens":
            if self.kind != "model" or self.output_price is None:
                raise ValueError("Token pricing requires a model and an output price per million")
        elif self.output_price is not None:
            raise ValueError("Output price applies only to token pricing")
        if self.unit == "query_second" and self.kind != "database":
            raise ValueError("Query time pricing applies only to databases")
        return self


class PoolWeight(Model):
    scope: Scope
    weight: Annotated[Rate, Field(gt=0)]


class CostPool(Model):
    id: Identifier
    name: Text
    monthly_usd: Amount
    scope: Scope = Field(default_factory=Scope)
    group_by: Literal["user", "application", "resource"] = "user"
    method: Literal["equal", "requests", "query_ms", "fixed"] = "requests"
    weights: list[PoolWeight] = Field(default_factory=list, max_length=100)

    @model_validator(mode="after")
    def applicable_weights(self) -> Self:
        if (self.method == "fixed") != bool(self.weights):
            raise ValueError("Fixed allocation requires weights; other methods cannot use them")
        keys = [weight.scope.key for weight in self.weights]
        if len(set(keys)) != len(keys) or any(
            weight.scope.kind != self.group_by for weight in self.weights
        ):
            raise ValueError("Weights must identify unique subjects of the grouping dimension")
        return self


class Budget(Model):
    id: Identifier
    name: Text
    scope: Scope
    window: SyncWindow
    amount_usd: PositiveAmount
    basis: Basis
    threshold_percent: Annotated[Rate, Field(gt=0, le=100)] = Decimal("80")


class Commitment(Model):
    id: Identifier
    name: Text
    provider: Literal["aws", "azure", "gcp", "local", "other"]
    start: date
    end: date
    monthly_usd: Amount
    resource_id: SourceID | None = None
    note: Text

    @model_validator(mode="after")
    def valid_term(self) -> Self:
        if self.end <= self.start:
            raise ValueError("Commitment end must be after its inclusive start")
        return self


OWNED_STATUSES = ("approved", "implemented", "verified")


class ReviewDecision(Model):
    """Lifecycle: open -> reviewing -> planned -> approved -> implemented -> verified.

    ``dismissed`` ends the lifecycle at any point. A saved decision is an audit record of
    a human judgement, never a measured saving: ``verified`` needs written evidence.
    """

    id: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
    status: Literal[
        "open", "reviewing", "planned", "approved", "implemented", "verified", "dismissed"
    ]
    note: Text
    owner: Text | None = None
    verification: Text | None = None

    @model_validator(mode="after")
    def lifecycle_evidence(self) -> Self:
        if self.status in OWNED_STATUSES and self.owner is None:
            raise ValueError(f"A {self.status} recommendation needs an accountable owner")
        if self.status == "verified" and self.verification is None:
            raise ValueError("A verified recommendation needs written verification evidence")
        if self.status != "verified" and self.verification is not None:
            raise ValueError("Verification evidence belongs only to a verified recommendation")
        return self


class ControlSettings(Model):
    change_note: Text
    rates: list[ResourceRate] = Field(default_factory=list, max_length=100)
    pools: list[CostPool] = Field(default_factory=list, max_length=100)
    budgets: list[Budget] = Field(default_factory=list, max_length=100)
    commitments: list[Commitment] = Field(default_factory=list, max_length=100)
    reviews: list[ReviewDecision] = Field(default_factory=list, max_length=100)

    @model_validator(mode="after")
    def unique_definitions(self) -> Self:
        if len({(rate.kind, rate.resource_id) for rate in self.rates}) != len(self.rates):
            raise ValueError("Only one rate per resource and kind is allowed")
        for entries in (self.pools, self.budgets, self.commitments, self.reviews):
            if len({entry.id for entry in entries}) != len(entries):
                raise ValueError("Control IDs must be unique in their lists")
        return self


class StoredControls(Model):
    version: int
    definition: ControlSettings
    saved_at: AwareDatetime | None = None
    saved_by: str | None = None


class Valuation(Model):
    basis: Literal["semoss_recorded_model_cost", "usage_estimate", "unavailable"]
    amount_usd: Decimal | None
    controls_version: int
    rate: ResourceRate | None = None
    formula: str


class CostedEvent(Model):
    event: CostEvent
    valuation: Valuation


def price_event(event: CostEvent, controls: StoredControls) -> CostedEvent:
    rate = next(
        (
            rate
            for rate in controls.definition.rates
            if rate.kind == event.kind and rate.resource_id == event.resource_id
        ),
        None,
    )
    amount = None
    formula = "No configured rate; unavailable is not zero."
    basis: Literal["semoss_recorded_model_cost", "usage_estimate", "unavailable"] = "unavailable"
    with localcontext() as context:
        context.prec = 50
        if event.recorded_usd is not None:
            amount, basis = event.recorded_usd, "semoss_recorded_model_cost"
            formula = "SEMOSS RESPONSE COST_MICROS / 1000000; not a provider invoice."
            rate = None
        elif rate is not None:
            if rate.unit == "request":
                amount = rate.price
                formula = f"1 logged operation * {rate.price} USD/request"
            elif rate.unit == "query_second" and event.duration_ms is not None:
                amount = event.duration_ms / 1000 * rate.price
                formula = f"{event.duration_ms} elapsed ms / 1000 * {rate.price} USD/second"
            elif (
                rate.unit == "tokens"
                and rate.output_price is not None
                and event.input_tokens is not None
                and event.output_tokens is not None
                and not event.special_token_pricing
            ):
                amount = (
                    event.input_tokens * rate.price + event.output_tokens * rate.output_price
                ) / 1_000_000
                formula = (
                    f"({event.input_tokens} input * {rate.price} + "
                    f"{event.output_tokens} output * {rate.output_price}) / 1000000"
                )
                if event.special_tokens_unreported:
                    formula += (
                        "; cache and thinking token counts were not reported by SEMOSS "
                        "and are excluded"
                    )
            else:
                formula = "Required quantities or cache/thinking price semantics are unavailable."
            if amount is not None:
                amount = amount.quantize(MICRO, rounding=ROUND_HALF_UP)
                basis = "usage_estimate"
    return CostedEvent(
        event=event,
        valuation=Valuation(
            amount_usd=amount,
            basis=basis,
            controls_version=controls.version,
            rate=rate,
            formula=formula,
        ),
    )


RepriceMode = Literal["unpriced", "all"]


class UnpricedResource(Model):
    kind: Kind
    resource_id: str
    events: int


class RepriceResult(Model):
    """What repricing a window did, or would do. Amounts are USD at the saved rate snapshots."""

    applied: bool  # an apply was requested and ran; says nothing about whether it wrote anything
    changed: bool  # something was written; false for a preview and for an apply with nothing to do
    run_id: str | None
    controls_version: int
    window: SyncWindow
    kind: Kind | None
    mode: RepriceMode
    events_in_window: int
    events_changed: int
    newly_priced: int
    repriced: int
    kept_without_rate: int
    still_unpriced: int
    estimated_usd_before: Decimal
    estimated_usd_after: Decimal
    still_unpriced_resources: list[UnpricedResource]
    notes: list[str]


class CostSummary(Model):
    events: int
    recorded_usd: Decimal | None
    estimated_usd: Decimal | None
    unpriced_events: int
    failures: int
    unknown_failure_events: int
    query_ms: Decimal | None
    missing_query_durations: int
    unattributed_events: int
    unassigned_applications: int


class CostAccumulator:
    """Builds a CostSummary one event at a time, so callers need not hold every event."""

    def __init__(self) -> None:
        self.events = 0
        self._amounts: dict[str, Decimal] = {}
        self._unpriced = 0
        self._failures = 0
        self._unknown_failures = 0
        self._query_ms: Decimal | None = None
        self._missing_durations = 0
        self._unattributed = 0
        self._unassigned = 0

    def add(self, row: CostedEvent) -> None:
        event = row.event
        self.events += 1
        amount = row.valuation.amount_usd
        if amount is None:
            self._unpriced += 1
        else:
            basis = row.valuation.basis
            self._amounts[basis] = self._amounts.get(basis, Decimal(0)) + amount
        if event.user_id is None or event.login_type is None:
            self._unattributed += 1
        if event.application_id is None:
            self._unassigned += 1
        if event.kind == "database":
            self._failures += event.failed is True
            self._unknown_failures += event.failed is None
            if event.duration_ms is None:
                self._missing_durations += 1
            else:
                self._query_ms = (self._query_ms or Decimal(0)) + event.duration_ms

    def result(self) -> CostSummary:
        return CostSummary(
            events=self.events,
            recorded_usd=self._amounts.get("semoss_recorded_model_cost"),
            estimated_usd=self._amounts.get("usage_estimate"),
            unpriced_events=self._unpriced,
            failures=self._failures,
            unknown_failure_events=self._unknown_failures,
            query_ms=self._query_ms,
            missing_query_durations=self._missing_durations,
            unattributed_events=self._unattributed,
            unassigned_applications=self._unassigned,
        )


def summarize_costs(events: Iterable[CostedEvent]) -> CostSummary:
    accumulator = CostAccumulator()
    for row in events:
        accumulator.add(row)
    return accumulator.result()


def model_events(rows: list[NativeUsageRow]) -> list[CostEvent]:
    def pairing(row: NativeUsageRow) -> tuple[str | None, ...]:
        return (
            row.transaction_id,
            row.model_id,
            row.user_id,
            row.user_type,
            row.application_id,
            row.room_id,
        )

    inputs: dict[tuple[str | None, ...], list[NativeUsageRow]] = {}
    response_counts: dict[tuple[str | None, ...], int] = {}
    for row in rows:
        if row.message_type == "INPUT" and row.transaction_id is not None:
            inputs.setdefault(pairing(row), []).append(row)
        elif row.message_type == "RESPONSE":
            key = pairing(row)
            response_counts[key] = response_counts.get(key, 0) + 1
    results = []
    for row in rows:
        if row.message_type != "RESPONSE":
            continue
        candidates = inputs.get(pairing(row), [])
        incoming = (
            candidates[0] if len(candidates) == 1 and response_counts[pairing(row)] == 1 else None
        )
        # An empty count means the model does not report it; a real non-zero count means
        # cache or thinking prices apply, which this estimate does not guess.
        extras = (
            row.thinking_tokens,
            incoming.cache_read_tokens if incoming else None,
            incoming.cache_creation_tokens if incoming else None,
        )
        special = incoming is None or any(count not in (None, 0) for count in extras)
        unreported = any(count is None for count in extras)
        results.append(
            CostEvent(
                event_id=row.key,
                kind="model",
                occurred_at=row.occurred_at,
                resource_id=row.model_id,
                user_id=row.user_id,
                login_type=row.user_type,
                application_id=row.application_id,
                transaction_id=row.transaction_id,
                input_tokens=incoming.tokens if incoming else None,
                output_tokens=row.tokens,
                duration_ms=row.latency_ms,
                special_token_pricing=special,
                special_tokens_unreported=unreported,
                recorded_usd=(
                    Decimal(row.cost_micros) / 1_000_000 if row.cost_micros is not None else None
                ),
                billed_source_type=row.billed_source_type,
                billed_subject_id=row.billed_subject_id,
                billed_subject_type=row.billed_subject_type,
            )
        )
    return results


def event_in_window(event: CostEvent, window: SyncWindow, zone: tzinfo = UTC) -> bool:
    return window.start <= local_day(event.occurred_at, zone) < window.end


def stable_id(*parts: str) -> str:
    return hashlib.sha256("\0".join(parts).encode()).hexdigest()


def utc_now() -> datetime:
    return datetime.now(UTC)
