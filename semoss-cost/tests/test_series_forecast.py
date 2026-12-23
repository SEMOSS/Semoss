from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from semoss_cost.aws_usage import AwsDayLine
from semoss_cost.costing import CostedEvent, CostEvent, Valuation
from semoss_cost.series_forecast import (
    MAX_HISTORY_DAYS,
    Totals,
    _quantile,
    add_events,
    cloud_day_series,
    fill_covered_days,
    forecast_series,
    trailing_run,
)

START = date(2026, 10, 5)  # a Monday


def days(values: list[int | str], start: date = START) -> dict[date, Decimal]:
    return {start + timedelta(days=i): Decimal(str(v)) for i, v in enumerate(values)}


def test_too_few_days_gives_no_forecast_and_says_why() -> None:
    result = forecast_series(days([5] * 13), 30)
    assert result.status == "insufficient_history"
    assert result.total_usd is None and result.forecast == []
    assert "14 consecutive observed days" in result.notes[0]


def test_a_flat_series_is_forecast_flat_with_a_zero_width_range() -> None:
    result = forecast_series(days([10] * 45), 30)
    assert result.status == "available" and result.method == "flat-7"
    assert result.total_usd == Decimal("300.00") and result.daily_average_usd == Decimal("10.00")
    assert result.low_usd == result.high_usd == Decimal("300.00")
    assert result.forecast_start == START + timedelta(days=45)
    assert len(result.forecast) == 30 and result.forecast[0][1] == Decimal("10.00")
    assert result.backtest is not None and result.backtest.mean_absolute_error_usd == 0
    assert result.backtest.horizon_days == 14 and result.backtest.origins == 45 - 14 - 14 + 1


def test_the_weekday_pattern_wins_when_weekends_are_cheap() -> None:
    week = [10, 10, 10, 10, 10, 2, 2]
    result = forecast_series(days(week * 8), 28)
    assert result.method == "weekday-profile"
    assert result.total_usd == Decimal("216.00")  # 4 weeks of 5 x 10 + 2 x 2
    assert result.backtest is not None and result.backtest.mean_absolute_percent_error == 0
    assert result.low_usd == result.high_usd == Decimal("216.00")
    # over whole weeks every method gets the total right; the weekday shape breaks the tie
    assert {s.mean_absolute_error_usd for s in result.scores if s.method != "damped-trend"} == {0}
    # the forecast keeps the pattern: the first forecast day is a Monday
    assert result.forecast[0][0].weekday() == 0 and result.forecast[5][1] == Decimal("2.00")


def test_a_growing_series_prefers_the_trend_and_never_goes_below_zero() -> None:
    result = forecast_series(days([10 + 2 * i for i in range(45)]), 14)
    assert result.method == "damped-trend"
    assert result.forecast[0][1] > Decimal(10 + 2 * 44)  # continues upward
    falling = forecast_series(days([max(0, 60 - 3 * i) for i in range(45)]), 30)
    assert all(value >= 0 for _, value in falling.forecast)


def test_a_range_is_the_spread_of_the_methods_own_past_errors() -> None:
    noisy = [10, 14, 9, 12, 11, 15, 8, 13, 10, 12, 16, 9, 11, 14, 10, 13, 9, 12, 15, 10] * 3
    result = forecast_series(days(noisy), 14)
    assert result.total_usd is not None and result.low_usd is not None
    assert result.high_usd is not None and result.low_usd < result.high_usd
    assert result.range_basis is not None and "not a guarantee" in result.range_basis
    assert result.backtest is not None and result.backtest.origins >= 10
    # the same days always give the same answer
    assert forecast_series(days(noisy), 14) == result


def test_a_longer_horizon_than_the_test_window_says_so() -> None:
    result = forecast_series(days([10] * 60), 60)
    assert result.range_basis is not None and "less certain" in result.range_basis
    assert result.beyond_test_window is True
    assert result.backtest is not None and result.backtest.horizon_days == 14
    # a horizon inside the test window carries no such flag
    assert forecast_series(days([10] * 60), 7).beyond_test_window is False


def test_a_shorter_history_tests_seven_day_windows_and_a_short_one_claims_no_range() -> None:
    seven = forecast_series(days([4, 5, 6, 5, 4, 5, 6] * 5 + [5, 5]), 30)  # 37 days
    assert seven.backtest is not None and seven.backtest.horizon_days == 14
    medium = forecast_series(days([4, 5, 6, 5, 4, 5, 6] * 4 + [5, 5]), 30)  # 30 days
    assert medium.backtest is not None and medium.backtest.horizon_days == 7
    assert medium.range_basis is not None
    short = forecast_series(days([4, 5, 6, 5, 4, 5, 6] * 3), 30)  # 21 days
    assert short.status == "available" and short.method == "flat-14"
    assert short.low_usd is None and short.high_usd is None and short.range_basis is None
    assert short.backtest is not None and short.backtest.status == "insufficient_history"
    assert any("14-day flat average" in note for note in short.notes)


def test_only_the_latest_unbroken_run_is_used_and_a_gap_is_never_zero() -> None:
    early = days([100] * 10)
    later = days([10] * 30, START + timedelta(days=15))
    result = forecast_series({**early, **later}, 7)
    assert result.history_days == 30 and result.history_start == START + timedelta(days=15)
    assert result.total_usd == Decimal("70.00")
    assert any("10 earlier days sit before a gap" in note for note in result.notes)
    assert trailing_run({}) == ([], [], 0)


def test_a_very_long_history_is_trimmed_to_the_most_recent_days() -> None:
    result = forecast_series(days([3] * (MAX_HISTORY_DAYS + 40)), 10)
    assert result.history_days == MAX_HISTORY_DAYS
    assert result.notes == []


def test_the_horizon_is_bounded() -> None:
    for bad in (0, 91):
        with pytest.raises(ValueError, match="horizon"):
            forecast_series(days([1] * 20), bad)


def test_quantiles_interpolate() -> None:
    values = [Decimal(v) for v in (0, 10, 20, 30, 40)]
    assert _quantile(values, Decimal("0.5")) == 20
    assert _quantile(values, Decimal("0.1")) == 4
    assert _quantile([Decimal(7)], Decimal("0.9")) == 7


UTC_ZONE = ZoneInfo("UTC")


def costed(
    day: date, amount: str | None, basis: str = "usage_estimate", kind: str = "model"
) -> CostedEvent:
    return CostedEvent(
        event=CostEvent(
            event_id=f"e-{day}-{amount}-{basis}",
            kind=kind,  # type: ignore[arg-type]
            occurred_at=datetime(day.year, day.month, day.day, 12, tzinfo=UTC),
            resource_id="r",
        ),
        valuation=Valuation(
            basis=basis,  # type: ignore[arg-type]
            amount_usd=None if amount is None else Decimal(amount),
            controls_version=1,
            formula="f",
        ),
    )


def test_event_totals_keep_each_basis_apart_and_zero_only_covered_days() -> None:
    d1, d2, d3, open_day = (date(2026, 12, n) for n in (1, 2, 3, 4))
    covered = {d1, d2, d3}
    totals: Totals = {}
    unpriced, early = add_events(
        totals,
        [
            costed(d1, "2.00", "semoss_recorded_model_cost"),
            costed(d1, "1.00"),
            costed(d1, "0.50"),
            costed(d3, "4.00"),
            costed(d2, None, "unavailable"),
            costed(d2, None),
            costed(open_day, "9.00"),
        ],
        covered,
        UTC_ZONE,
    )
    fill_covered_days(totals, covered)
    assert (unpriced, early) == (2, 1)
    assert totals[("model", "semoss_recorded")] == {d1: Decimal("2.00"), d2: 0, d3: 0}
    assert totals[("model", "usage_estimate")] == {d1: Decimal("1.50"), d2: 0, d3: Decimal("4.00")}
    assert open_day not in totals[("model", "usage_estimate")]


def test_aws_totals_drop_a_day_with_any_unpriced_line_instead_of_zeroing_it() -> None:
    def line(day: int, service: str, amount: str | None) -> AwsDayLine:
        return AwsDayLine(
            day=date(2026, 12, day),
            service=service,  # type: ignore[arg-type]
            component="c",
            resource_id=f"{service}-{day}-{amount}",
            region="us-east-1",
            quantity=Decimal(1),
            unit="hour",
            amount_usd=None if amount is None else Decimal(amount),
            formula="f",
        )

    totals, holes = cloud_day_series(
        [
            line(1, "ec2", "1.00"),
            line(1, "ec2", "2.00"),
            line(2, "ec2", "1.00"),
            line(2, "ec2", None),
            line(3, "rds", None),
            line(3, "s3", "0.10"),
        ]
    )
    assert totals == {
        "ec2": {date(2026, 12, 1): Decimal("3.00")},
        "s3": {date(2026, 12, 3): Decimal("0.10")},
    }
    assert holes == 2


def test_the_forecast_is_never_outside_the_range_it_is_shown_with() -> None:
    # a steadily growing series: every method under-forecasts nearly every backtest, so the
    # spread of its errors sits wholly above the forecast
    for growth in (2, 3, 5):
        result = forecast_series(days([100 + growth * i for i in range(45)]), 14)
        assert result.low_usd is not None and result.high_usd is not None
        assert result.low_usd <= result.total_usd <= result.high_usd
    exponential = forecast_series(
        days([str(Decimal(100) * Decimal("1.04") ** i) for i in range(45)]), 14
    )
    assert exponential.low_usd == exponential.total_usd < exponential.high_usd
    assert any("likely below what will be observed" in note for note in exponential.notes)


def test_a_falling_series_stops_the_range_at_the_forecast_on_the_high_side() -> None:
    falling = forecast_series(
        days([str(Decimal(500) * Decimal("0.96") ** i) for i in range(45)]), 14
    )
    assert falling.low_usd is not None and falling.high_usd is not None
    assert falling.low_usd <= falling.total_usd <= falling.high_usd
