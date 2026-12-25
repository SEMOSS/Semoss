from datetime import UTC, date, timedelta, tzinfo
from decimal import Decimal, localcontext
from typing import Annotated, Literal, Self

from pydantic import BeforeValidator, Field, model_validator

from semoss_cost.allocation import prorate_monthly
from semoss_cost.costing import MICRO, Basis, CostedEvent, Kind, StoredControls
from semoss_cost.days import local_day
from semoss_cost.forecasting import ForecastUnavailable
from semoss_cost.models import Identifier, Model, require_decimal_string
from semoss_cost.semoss_usage import SourceID
from semoss_cost.usage import Rate, Tokens

Growth = Annotated[
    Decimal,
    BeforeValidator(require_decimal_string),
    Field(ge=-100, le=500, allow_inf_nan=False, max_digits=8, decimal_places=2),
]


class WorkloadLine(Model):
    resource_id: SourceID
    kind: Kind
    requests_per_user_day: Rate
    input_tokens_per_request: Tokens | None = None
    output_tokens_per_request: Tokens | None = None
    query_seconds_per_request: Rate | None = None


class WorkloadPlan(Model):
    start: date
    days: Annotated[int, Field(ge=1, le=90, strict=True)] = 30
    users: Annotated[int, Field(ge=1, le=1_000_000, strict=True)] = 1
    future_users: Annotated[int, Field(ge=0, le=1_000_000, strict=True)] = 1
    usage_growth_percent: Growth = Decimal(0)
    token_growth_percent: Growth = Decimal(0)
    lines: list[WorkloadLine] = Field(min_length=1, max_length=100)
    pool_ids: list[Identifier] = Field(default_factory=list, max_length=100)

    @model_validator(mode="after")
    def unique_resources(self) -> Self:
        if len({(line.kind, line.resource_id) for line in self.lines}) != len(self.lines):
            raise ValueError("A workload resource may appear only once")
        if len(set(self.pool_ids)) != len(self.pool_ids):
            raise ValueError("Pool IDs must be unique")
        return self


class WorkloadProjection(Model):
    controls_version: int
    fixed_usd: Decimal
    baseline_variable_usd: Decimal
    scenario_variable_usd: Decimal
    baseline_total_usd: Decimal
    scenario_total_usd: Decimal
    prediction_interval: None = None
    request: WorkloadPlan
    assumptions: list[str] = Field(
        default_factory=lambda: [
            "Operator-defined workload and current USD rates; not a predicted provider bill.",
            "Fixed pools are calendar-prorated and do not grow with users or tokens.",
            "Select only non-overlapping fixed and variable costs; no invoice reconciliation.",
            "No seasonality, commitments, cache discounts, tax, FX or validated confidence band.",
        ]
    )


def project_workload(controls: StoredControls, plan: WorkloadPlan) -> WorkloadProjection:
    rates = {(rate.kind, rate.resource_id): rate for rate in controls.definition.rates}
    pools = {pool.id: pool for pool in controls.definition.pools}
    if any(pool not in pools for pool in plan.pool_ids):
        raise ForecastUnavailable("A selected fixed cost pool is unavailable")
    baseline, scenario = Decimal(0), Decimal(0)
    with localcontext() as context:
        context.prec = 50
        for line in plan.lines:
            rate = rates.get((line.kind, line.resource_id))
            if rate is None:
                raise ForecastUnavailable(
                    "Every workload resource needs an explicit configured rate"
                )
            per_request = rate.price
            token_factor = Decimal(1)
            if rate.unit == "tokens" and rate.output_price is not None:
                if line.input_tokens_per_request is None or line.output_tokens_per_request is None:
                    raise ForecastUnavailable("Explicit input and output token quantities required")
                per_request = (
                    line.input_tokens_per_request * rate.price
                    + line.output_tokens_per_request * rate.output_price
                ) / 1_000_000
                token_factor += plan.token_growth_percent / 100
            elif rate.unit == "query_second":
                if line.query_seconds_per_request is None:
                    raise ForecastUnavailable("Explicit query-duration quantities required")
                per_request *= line.query_seconds_per_request
            daily = per_request * line.requests_per_user_day
            baseline += daily * plan.users * plan.days
            scenario += (
                daily
                * plan.future_users
                * plan.days
                * (1 + plan.usage_growth_percent / 100)
                * token_factor
            )
        fixed = sum(
            (
                prorate_monthly(
                    pools[key].monthly_usd, plan.start, plan.start + timedelta(days=plan.days)
                )
                for key in plan.pool_ids
            ),
            Decimal(0),
        )
        baseline, scenario = baseline.quantize(MICRO), scenario.quantize(MICRO)
    return WorkloadProjection(
        controls_version=controls.version,
        fixed_usd=fixed,
        baseline_variable_usd=baseline,
        scenario_variable_usd=scenario,
        baseline_total_usd=fixed + baseline,
        scenario_total_usd=fixed + scenario,
        request=plan,
    )


class Backtest(Model):
    status: Literal["available", "insufficient_history", "incomplete_history"]
    samples: int = 0
    mean_absolute_error_usd: Decimal | None = None
    method: str = "rolling-7-day-mean; one-day holdout"
    note: str = (
        "Measures a historical cost baseline, not the accuracy of a what-if scenario. "
        "Requires 14 consecutive observed, fully priced days; no missing day is assumed zero. "
        "Observed rows do not prove source completeness."
    )


def backtest(events: list[CostedEvent], basis: Basis, zone: tzinfo = UTC) -> Backtest:
    relevant = [row for row in events if row.valuation.basis in (basis, "unavailable")]
    daily: dict[date, Decimal] = {}
    for row in relevant:
        day = local_day(row.event.occurred_at, zone)
        if row.valuation.amount_usd is None:
            return Backtest(status="incomplete_history")
        daily[day] = daily.get(day, Decimal(0)) + row.valuation.amount_usd
    if not daily or (max(daily) - min(daily)).days < 13:
        return Backtest(status="insufficient_history")
    if len(daily) != (max(daily) - min(daily)).days + 1:
        return Backtest(status="incomplete_history")
    values = [daily[day] for day in sorted(daily)]
    errors = [
        abs(sum(values[index - 7 : index], Decimal(0)) / 7 - values[index])
        for index in range(7, len(values))
    ]
    return Backtest(
        status="available",
        samples=len(errors),
        mean_absolute_error_usd=(sum(errors, Decimal(0)) / len(errors)).quantize(MICRO),
    )
