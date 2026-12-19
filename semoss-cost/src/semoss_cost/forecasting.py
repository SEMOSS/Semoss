from datetime import date, timedelta
from decimal import Decimal, localcontext
from typing import Annotated, Literal, Self

from pydantic import BeforeValidator, Field, model_validator

from semoss_cost.models import (
    BillingRecord,
    Model,
    StoredDeployment,
    require_decimal_string,
)
from semoss_cost.selection import select_records


class ForecastUnavailable(Exception):
    pass


class ForecastRequest(Model):
    history_start: date
    history_end: date
    forecast_days: int = Field(default=30, ge=1, le=90, strict=True)
    spend_change_percent: Annotated[
        Decimal,
        BeforeValidator(require_decimal_string),
        Field(ge=-100, le=500, max_digits=6, decimal_places=2, allow_inf_nan=False),
    ] = Decimal(0)

    @model_validator(mode="after")
    def valid_history(self) -> Self:
        if not 7 <= (self.history_end - self.history_start).days <= 90:
            raise ValueError("History window must contain 7 to 90 calendar days")
        return self


class DailyCost(Model):
    day: date
    amount: Decimal


class CurrencyForecast(Model):
    currency: str
    historical_total: Decimal
    daily_average: Decimal
    baseline_total: Decimal
    scenario_total: Decimal
    history: list[DailyCost]


class ForecastResult(Model):
    deployment_id: str
    manifest_version: int
    method: Literal["daily-mean-v1"] = "daily-mean-v1"
    synthetic: bool = True
    source_completeness: Literal["unknown"] = "unknown"
    prediction_interval: None = None
    assumptions: list[str]
    request: ForecastRequest
    forecast_start: date
    forecast_end: date
    excluded_record_count: int
    currencies: list[CurrencyForecast]


def forecast(
    deployment: StoredDeployment,
    records: list[tuple[str, BillingRecord]],
    request: ForecastRequest,
) -> ForecastResult:
    window = [
        (connection, record)
        for connection, record in records
        if request.history_start <= record.billing_date < request.history_end
    ]
    selection = select_records(deployment.definition, window)
    daily: dict[str, dict[date, Decimal]] = {}
    with localcontext() as context:
        context.prec = 50
        for item in selection:
            if item.status == "excluded":
                continue
            record = item.record
            bucket = daily.setdefault(record.currency, {})
            bucket[record.billing_date] = (
                bucket.get(record.billing_date, Decimal(0)) + record.amount
            )
        if not daily:
            raise ForecastUnavailable("No in-scope billing history is available")
        days = (request.history_end - request.history_start).days
        currencies: list[CurrencyForecast] = []
        for currency, amounts in sorted(daily.items()):
            if len(amounts) != days:
                raise ForecastUnavailable(
                    f"Incomplete {currency} history: {len(amounts)} of {days} days have records; "
                    "missing days are not assumed to have zero cost"
                )
            total = sum(amounts.values(), Decimal(0))
            mean = total / Decimal(days)
            baseline = mean * request.forecast_days
            scenario = baseline * (1 + request.spend_change_percent / 100)
            currencies.append(
                CurrencyForecast(
                    currency=currency,
                    historical_total=total,
                    daily_average=mean.quantize(Decimal(".000001")),
                    baseline_total=baseline.quantize(Decimal(".01")),
                    scenario_total=scenario.quantize(Decimal(".01")),
                    history=[
                        DailyCost(day=day, amount=amount) for day, amount in sorted(amounts.items())
                    ],
                )
            )
    return ForecastResult(
        deployment_id=deployment.id,
        manifest_version=deployment.version,
        request=request,
        forecast_start=request.history_end,
        forecast_end=request.history_end + timedelta(days=request.forecast_days),
        excluded_record_count=sum(item.status == "excluded" for item in selection),
        currencies=currencies,
        assumptions=[
            "Historical daily mean continues unchanged; no seasonality or commitment modeling.",
            "Scenario percentage scales all future net spend, including recurring credits.",
            "In-scope unallocated costs are included; live usage estimates are not added.",
            "Records on every day do not prove complete billing coverage.",
            "No validated prediction interval; this is an assumption-based baseline.",
        ],
    )
