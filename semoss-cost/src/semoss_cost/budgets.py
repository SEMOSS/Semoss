from datetime import UTC, datetime, time
from decimal import Decimal
from typing import Literal

from pydantic import AwareDatetime

from semoss_cost.allocation import AllocationShare
from semoss_cost.costing import MICRO, Budget, CostedEvent, Scope, StoredControls, stable_id
from semoss_cost.models import Model


class BudgetAlert(Model):
    id: str
    budget_id: str
    controls_version: int
    scope: Scope
    kind: Literal["threshold", "projected_overrun", "missing_price", "insufficient_data"]
    observed_usd: Decimal | None
    projected_usd: Decimal | None = None
    message: str
    evaluated_at: AwareDatetime
    acknowledged: bool = False
    resolved: bool = False


class BudgetObservation(Model):
    actual: Decimal | None = None
    projection: Decimal | None = None
    unknown: int = 0
    started: bool = False


def observe_budget(
    budget: Budget,
    events: list[CostedEvent],
    shares: list[AllocationShare],
    *,
    now: datetime,
) -> BudgetObservation:
    start = datetime.combine(budget.window.start, time.min, UTC)
    end = datetime.combine(budget.window.end, time.min, UTC)
    if now <= start:
        return BudgetObservation()
    included = [
        row
        for row in events
        if budget.scope.matches(row.event)
        and start <= row.event.occurred_at < end
        and row.event.occurred_at <= now
        and (budget.basis != "semoss_recorded_model_cost" or row.event.kind == "model")
    ]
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
    if actual is not None and not unknown and budget.basis != "allocated_infrastructure":
        elapsed = Decimal(str((min(now, end) - start).total_seconds()))
        projection = (actual * Decimal(str((end - start).total_seconds())) / elapsed).quantize(
            MICRO
        )
    return BudgetObservation(actual=actual, projection=projection, unknown=unknown, started=True)


def evaluate_budgets(
    controls: StoredControls,
    events: list[CostedEvent],
    shares: list[AllocationShare],
    *,
    now: datetime,
) -> list[BudgetAlert]:
    results: list[BudgetAlert] = []
    for budget in controls.definition.budgets:
        end = datetime.combine(budget.window.end, time.min, UTC)
        observation = observe_budget(budget, events, shares, now=now)
        if not observation.started:
            continue
        actual, projection, unknown = (
            observation.actual,
            observation.projection,
            observation.unknown,
        )
        findings: list[
            tuple[
                Literal["threshold", "projected_overrun", "missing_price", "insufficient_data"], str
            ]
        ] = []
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
        if projection is not None and projection > budget.amount_usd and now < end:
            findings.append(
                (
                    "projected_overrun",
                    "Observed-data run rate exceeds the budget; "
                    "assumes unchanged activity and coverage.",
                )
            )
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
                )
            )
    return results
