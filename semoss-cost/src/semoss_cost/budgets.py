from datetime import UTC, date, datetime, timedelta, tzinfo
from decimal import Decimal
from typing import Literal

from pydantic import AwareDatetime, Field

from semoss_cost.allocation import AllocationShare
from semoss_cost.costing import MICRO, Budget, CostedEvent, Scope, StoredControls, stable_id
from semoss_cost.days import day_start, local_day, zone_label
from semoss_cost.models import Model

# A pace needs at least a day of data: the first hours of a window say little about the rest.
MIN_PACE_SECONDS = 86_400
DRIVER_LIMIT = 3
OVERRUN_MESSAGE = (
    "Observed-data run rate exceeds the budget; assumes unchanged activity and coverage."
)
Dimension = Literal["resource", "application", "user"]
DIMENSIONS: tuple[Dimension, ...] = ("resource", "application", "user")
AlertKind = Literal[
    "threshold", "over_budget", "projected_overrun", "missing_price", "insufficient_data"
]


class Driver(Model):
    """One of the largest known contributors to a budget's spend."""

    dimension: Dimension
    id: str | None
    name: str | None = None
    amount_usd: Decimal
    share_percent: Decimal


class BudgetAlert(Model):
    id: str
    budget_id: str
    controls_version: int
    scope: Scope
    kind: AlertKind
    observed_usd: Decimal | None
    projected_usd: Decimal | None = None
    message: str
    evaluated_at: AwareDatetime
    acknowledged: bool = False
    resolved: bool = False
    runs_out_on: date | None = None
    drivers: list[Driver] = Field(default_factory=list)


class BudgetObservation(Model):
    actual: Decimal | None = None
    projection: Decimal | None = None
    exhausts_at: AwareDatetime | None = None
    unknown: int = 0
    started: bool = False


def included_events(
    budget: Budget, events: list[CostedEvent], now: datetime, zone: tzinfo = UTC
) -> list[CostedEvent]:
    start = day_start(budget.window.start, zone)
    end = day_start(budget.window.end, zone)
    return [
        row
        for row in events
        if budget.scope.matches(row.event)
        and start <= row.event.occurred_at < end
        and row.event.occurred_at <= now
        and (budget.basis != "semoss_recorded_model_cost" or row.event.kind == "model")
    ]


def observe_budget(
    budget: Budget,
    events: list[CostedEvent],
    shares: list[AllocationShare],
    *,
    now: datetime,
    zone: tzinfo = UTC,
) -> BudgetObservation:
    start = day_start(budget.window.start, zone)
    end = day_start(budget.window.end, zone)
    if now <= start:
        return BudgetObservation()
    included = included_events(budget, events, now, zone)
    unknown = 0
    if budget.basis == "allocated_infrastructure":
        amounts = [
            share.amount_usd
            for share in shares
            if (budget.scope.kind == "deployment" or share.scope == budget.scope)
            and share.window == budget.window
        ]
    else:
        amounts = [
            row.valuation.amount_usd
            for row in included
            if row.valuation.basis == budget.basis and row.valuation.amount_usd is not None
        ]
        unknown = sum(row.valuation.amount_usd is None for row in included)
    actual = sum(amounts, Decimal(0)) if amounts else None
    projection = None
    exhausts_at = None
    if actual is not None and not unknown and budget.basis != "allocated_infrastructure":
        elapsed = Decimal(str((min(now, end) - start).total_seconds()))
        total = Decimal(str((end - start).total_seconds()))
        if elapsed >= MIN_PACE_SECONDS:
            projection = (actual * total / elapsed).quantize(MICRO)
            if 0 < actual < budget.amount_usd and now < end:
                to_limit = budget.amount_usd * elapsed / actual
                if to_limit < total:
                    exhausts_at = start + timedelta(seconds=float(to_limit))
    return BudgetObservation(
        actual=actual,
        projection=projection,
        exhausts_at=exhausts_at,
        unknown=unknown,
        started=True,
    )


def days_early(exhausts_at: datetime, window_end: date, zone: tzinfo = UTC) -> int:
    """Whole days between the run-out moment and the (exclusive) end of the window."""
    return (day_start(window_end, zone) - exhausts_at).days


def run_out_sentence(exhausts_at: datetime, window_end: date, zone: tzinfo = UTC) -> str:
    early = days_early(exhausts_at, window_end, zone)
    when = (
        f"{early} day{'s' if early != 1 else ''} before the window ends"
        if early >= 1
        else "on the last day of the window"
    )
    day = local_day(exhausts_at, zone).isoformat()
    return f"At this pace the budget runs out on {day} ({zone_label(zone)}), {when}."


def top_drivers(
    budget: Budget,
    events: list[CostedEvent],
    *,
    now: datetime,
    limit: int = DRIVER_LIMIT,
    zone: tzinfo = UTC,
) -> list[Driver]:
    """Largest known contributors per dimension, never the dimension the scope fixes.

    Only amounts on the budget's own cost basis count; unpriced operations are left out
    rather than treated as zero. Infrastructure budgets are shares of a pool, not events.
    """
    if budget.basis == "allocated_infrastructure":
        return []
    rows = [
        row
        for row in included_events(budget, events, now, zone)
        if row.valuation.basis == budget.basis and row.valuation.amount_usd is not None
    ]
    total = sum((row.valuation.amount_usd or Decimal(0) for row in rows), Decimal(0))
    if total <= 0:
        return []
    fixed = None if budget.scope.kind == "deployment" else budget.scope.kind
    drivers: list[Driver] = []
    for dimension in DIMENSIONS:
        if dimension == fixed:
            continue
        sums: dict[tuple[str | None, str | None], Decimal] = {}
        for row in rows:
            event = row.event
            key = (
                (event.resource_id, None)
                if dimension == "resource"
                else (event.application_id, None)
                if dimension == "application"
                else (event.user_id, event.login_type)
            )
            sums[key] = sums.get(key, Decimal(0)) + (row.valuation.amount_usd or Decimal(0))
        ranked = sorted(
            (item for item in sums.items() if item[1] > 0),
            key=lambda item: (-item[1], item[0][0] or "", item[0][1] or ""),
        )
        for (identifier, login_type), amount in ranked[:limit]:
            name = None
            if dimension == "user" and identifier is not None:
                name = f"{identifier} ({login_type})" if login_type else identifier
            drivers.append(
                Driver(
                    dimension=dimension,
                    id=identifier,
                    name=name,
                    amount_usd=amount,
                    share_percent=(amount / total * 100).quantize(Decimal("0.1")),
                )
            )
    return drivers


def evaluate_budgets(
    controls: StoredControls,
    events: list[CostedEvent],
    shares: list[AllocationShare],
    *,
    now: datetime,
    zone: tzinfo = UTC,
) -> list[BudgetAlert]:
    results: list[BudgetAlert] = []
    for budget in controls.definition.budgets:
        end = day_start(budget.window.end, zone)
        observation = observe_budget(budget, events, shares, now=now, zone=zone)
        if not observation.started:
            continue
        actual, projection, unknown = (
            observation.actual,
            observation.projection,
            observation.unknown,
        )
        findings: list[tuple[AlertKind, str]] = []
        if actual is None and not unknown:
            findings.append(
                ("insufficient_data", "No known costs for this budget basis and scope.")
            )
        if unknown:
            findings.append(
                (
                    "missing_price",
                    f"{unknown} in-scope events are unpriced; known spend is a lower bound.",
                )
            )
        if actual is not None and actual >= budget.amount_usd * budget.threshold_percent / 100:
            findings.append(("threshold", f"Reached {budget.threshold_percent}% budget threshold."))
        if actual is not None and actual >= budget.amount_usd and budget.threshold_percent < 100:
            findings.append(("over_budget", "Known spend has reached the budget limit."))
        if projection is not None and projection > budget.amount_usd and now < end:
            message = OVERRUN_MESSAGE
            if observation.exhausts_at is not None:
                message += " " + run_out_sentence(observation.exhausts_at, budget.window.end, zone)
            findings.append(("projected_overrun", message))
        drivers = top_drivers(budget, events, now=now, zone=zone) if findings else []
        runs_out_on = local_day(observation.exhausts_at, zone) if observation.exhausts_at else None
        for kind, message in findings:
            results.append(
                BudgetAlert(
                    id=stable_id(
                        str(controls.version), budget.id, budget.window.model_dump_json(), kind
                    ),
                    budget_id=budget.id,
                    controls_version=controls.version,
                    scope=budget.scope,
                    kind=kind,
                    observed_usd=actual,
                    projected_usd=projection,
                    message=message,
                    evaluated_at=now,
                    runs_out_on=runs_out_on if kind == "projected_overrun" else None,
                    drivers=drivers if kind != "insufficient_data" else [],
                )
            )
    return results
