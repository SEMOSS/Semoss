from datetime import date, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from semoss_cost.forecasting import ForecastRequest, ForecastUnavailable, forecast
from semoss_cost.models import BillingRecord, StoredDeployment


@pytest.fixture
def deployment() -> StoredDeployment:
    return StoredDeployment.model_validate(
        {
            "id": "demo",
            "version": 1,
            "definition": {
                "name": "Demo",
                "connection_ids": ["fixture"],
                "required_tags": {"app": "semoss"},
                "components": [],
            },
        }
    )


def history(days: int = 7) -> list[tuple[str, BillingRecord]]:
    return [
        (
            "fixture",
            BillingRecord.model_validate(
                {
                    "record_id": str(day),
                    "billing_date": date(2026, 12, 1) + timedelta(days=day),
                    "service": "compute",
                    "amount": "10.00",
                    "currency": "USD",
                    "tags": {"app": "semoss"},
                }
            ),
        )
        for day in range(days)
    ]


def request(**overrides: object) -> ForecastRequest:
    return ForecastRequest.model_validate(
        {
            "history_start": "2026-12-01",
            "history_end": "2026-12-08",
            "forecast_days": 30,
            "spend_change_percent": "50",
            **overrides,
        }
    )


def test_forecast_exact_baseline_and_scenario_excludes_other_workloads(
    deployment: StoredDeployment,
) -> None:
    records = history()
    other = records[0][1].model_copy(update={"tags": {"app": "other"}, "amount": Decimal("9000")})
    result = forecast(deployment, records + [("fixture", other)], request())
    assert result.excluded_record_count == 1
    assert result.currencies[0].historical_total == Decimal("70")
    assert result.currencies[0].daily_average == Decimal("10")
    assert result.currencies[0].baseline_total == Decimal("300")
    assert result.currencies[0].scenario_total == Decimal("450")
    assert result.forecast_start == date(2026, 12, 8)
    assert result.forecast_end == date(2027, 1, 7)
    assert result.prediction_interval is None


@pytest.mark.parametrize("days", [0, 6])
def test_forecast_refuses_missing_history(
    deployment: StoredDeployment,
    days: int,
) -> None:
    with pytest.raises(ForecastUnavailable):
        forecast(deployment, history(days), request())


def test_forecast_keeps_currencies_separate(deployment: StoredDeployment) -> None:
    records = history()
    euros = [
        (connection, record.model_copy(update={"currency": "EUR"}))
        for connection, record in records
    ]
    result = forecast(deployment, records + euros, request(spend_change_percent="-100"))
    assert [item.currency for item in result.currencies] == ["EUR", "USD"]
    assert all(item.baseline_total == Decimal("300") for item in result.currencies)
    assert all(item.scenario_total == 0 for item in result.currencies)


def test_partial_currency_history_is_not_treated_as_zero(deployment: StoredDeployment) -> None:
    records = history()
    euro = records[0][1].model_copy(update={"currency": "EUR"})
    with pytest.raises(ForecastUnavailable, match="EUR"):
        forecast(deployment, records + [("fixture", euro)], request())


@pytest.mark.parametrize(
    "overrides",
    [
        {"history_end": "2026-12-01"},
        {"history_end": "2026-12-07"},
        {"forecast_days": 0},
        {"spend_change_percent": "-101"},
    ],
)
def test_invalid_forecast_assumptions_are_rejected(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        request(**overrides)
