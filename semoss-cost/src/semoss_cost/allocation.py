import calendar
from collections.abc import Sequence
from datetime import UTC, date, timedelta, tzinfo
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal, localcontext

from pydantic import Field

from semoss_cost.costing import MICRO, CostEvent, CostPool, Scope, StoredControls, event_in_window
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow


class AllocationShare(Model):
    pool_id: str
    controls_version: int
    scope: Scope
    amount_usd: Decimal
    basis: str = "allocated_infrastructure"
    method: str
    window: SyncWindow


class AllocationResult(Model):
    shares: list[AllocationShare] = Field(default_factory=list)
    unallocated_usd: Decimal = Decimal(0)
    pool_total_usd: Decimal = Decimal(0)
    warnings: list[str] = Field(default_factory=list)
    note: str = (
        "Redistribution of a declared cost pool, not additional spend or an invoice. "
        "Elapsed query time is not CPU time. Dimensions overlap; do not add their totals."
    )


def prorate_monthly(amount: Decimal, start: date, end: date) -> Decimal:
    with localcontext() as context:
        context.prec = 50
        total = Decimal(0)
        day = start
        while day < end:
            total += amount / calendar.monthrange(day.year, day.month)[1]
            day += timedelta(days=1)
        return total.quantize(MICRO, rounding=ROUND_HALF_UP)


def _subject(pool: CostPool, event: CostEvent) -> Scope | None:
    if pool.group_by == "user":
        return (
            Scope(kind="user", id=event.user_id, login_type=event.login_type)
            if event.user_id is not None and event.login_type is not None
            else None
        )
    identifier = event.application_id if pool.group_by == "application" else event.resource_id
    return Scope(kind=pool.group_by, id=identifier) if identifier is not None else None


ExtraPool = tuple[CostPool, Decimal]


def allocate(
    controls: StoredControls,
    window: SyncWindow,
    events: list[CostEvent],
    extra: Sequence[ExtraPool] = (),
    zone: tzinfo = UTC,
) -> AllocationResult:
    """Split declared pools, plus ``extra`` pools whose window amount is already known."""
    result = AllocationResult()
    with localcontext() as context:
        context.prec = 50
        pools = [
            (pool, prorate_monthly(pool.monthly_usd, window.start, window.end))
            for pool in controls.definition.pools
        ] + list(extra)
        for pool, amount in pools:
            result.pool_total_usd += amount
            weights: dict[str, Decimal] = {}
            subjects: dict[str, Scope | None] = {}
            candidates = [
                event
                for event in events
                if event_in_window(event, window, zone)
                and pool.scope.matches(event)
                and (pool.method != "query_ms" or event.kind == "database")
            ]
            if pool.method == "fixed":
                for fixed_weight in pool.weights:
                    weights[fixed_weight.scope.key] = fixed_weight.weight
                    subjects[fixed_weight.scope.key] = fixed_weight.scope
            elif pool.method == "query_ms" and any(
                event.duration_ms is None for event in candidates
            ):
                result.warnings.append(
                    f"{pool.id}: missing elapsed-time quantities; entire pool remains unallocated."
                )
            else:
                for event in candidates:
                    subject = _subject(pool, event)
                    key = subject.key if subject else "[unassigned]"
                    subjects[key] = subject
                    if pool.method == "equal":
                        weights[key] = Decimal(1)
                    else:
                        weight = event.duration_ms if pool.method == "query_ms" else Decimal(1)
                        if weight is not None and weight > 0:
                            weights[key] = weights.get(key, Decimal(0)) + weight
            total_weight = sum(weights.values(), Decimal(0))
            if not total_weight:
                result.unallocated_usd += amount
                continue
            raw = {key: amount * weight / total_weight for key, weight in weights.items()}
            rounded = {
                key: value.quantize(MICRO, rounding=ROUND_DOWN) for key, value in raw.items()
            }
            remainder = int((amount - sum(rounded.values(), Decimal(0))) / MICRO)
            order = sorted(raw, key=lambda key: (-(raw[key] - rounded[key]), key))
            for key in order[:remainder]:
                rounded[key] += MICRO
            for key in sorted(rounded):
                subject = subjects[key]
                if subject is None:
                    result.unallocated_usd += rounded[key]
                else:
                    result.shares.append(
                        AllocationShare(
                            pool_id=pool.id,
                            controls_version=controls.version,
                            scope=subject,
                            amount_usd=rounded[key],
                            method=pool.method,
                            window=window,
                        )
                    )
    return result
