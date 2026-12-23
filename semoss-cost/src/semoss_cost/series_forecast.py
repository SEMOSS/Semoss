"""Forecast one cost series at a time, with a range and a backtest that earn their labels.

Each series is a run of consecutive, fully observed days. Three simple methods compete; the
one with the smallest error over a rolling-origin backtest is used, so the choice and the
accuracy claim come from the same evidence. The range is not a statistical prediction
interval: it is the spread of errors the chosen method actually made on this series.

No IO and no hidden state: the same days in give the same forecast out.
"""

from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import date, timedelta
from decimal import Decimal
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from pydantic import Field

from semoss_cost.bigquery_usage import BigQueryDayLine
from semoss_cost.cloud import CloudDayLine
from semoss_cost.costing import CostedEvent, Kind
from semoss_cost.databricks_usage import DatabricksDayLine
from semoss_cost.days import local_day
from semoss_cost.function_usage import FunctionLine
from semoss_cost.models import Model
from semoss_cost.provider_usage import ProviderLine
from semoss_cost.snowflake_usage import SnowflakeDayLine

Method = Literal["flat-7", "flat-14", "weekday-profile", "damped-trend"]
MIN_HISTORY_DAYS = 14
MIN_BACKTEST_ORIGINS = 10
# a long window of days means a long run of daily numbers; cap it so a request stays small
MAX_HISTORY_DAYS = 120
MAX_HORIZON_DAYS = 90
DAMPING = Decimal("0.9")
LOW_QUANTILE = Decimal("0.1")
HIGH_QUANTILE = Decimal("0.9")
CENT = Decimal("0.01")
_METHODS: tuple[Method, ...] = ("flat-7", "flat-14", "weekday-profile", "damped-trend")
_METHOD_TEXT: dict[Method, str] = {
    "flat-7": "the average of the last 7 days, held flat",
    "flat-14": "the average of the last 14 days, held flat",
    "weekday-profile": "the average for the same weekday over the last 4 weeks",
    "damped-trend": ("last week's average plus the week-over-week change, continued with damping"),
}

Daily = Mapping[date, Decimal]
Forecaster = Callable[[list[Decimal], date, int], list[Decimal]]


class BacktestSummary(Model):
    status: Literal["available", "insufficient_history"]
    horizon_days: int = 0
    origins: int = 0
    mean_absolute_error_usd: Decimal | None = None
    mean_absolute_percent_error: Decimal | None = None
    note: str


class MethodScore(Model):
    method: Method
    mean_absolute_error_usd: Decimal


class SeriesForecast(Model):
    status: Literal["available", "insufficient_history"]
    method: Method | None = None
    method_text: str | None = None
    history_start: date | None = None
    history_end: date | None = None
    history_days: int = 0
    forecast_start: date | None = None
    forecast_days: int = 0
    total_usd: Decimal | None = None
    low_usd: Decimal | None = None
    high_usd: Decimal | None = None
    daily_average_usd: Decimal | None = None
    range_basis: str | None = None
    # the horizon is longer than the test window, so the range is less certain
    beyond_test_window: bool = False
    backtest: BacktestSummary | None = None
    scores: list[MethodScore] = []
    forecast: list[tuple[date, Decimal]] = []
    notes: list[str] = []


def _mean(values: list[Decimal]) -> Decimal:
    return sum(values, Decimal(0)) / len(values)


def _flat(window: int) -> Forecaster:
    def run(history: list[Decimal], start: date, horizon: int) -> list[Decimal]:
        return [_mean(history[-window:])] * horizon

    return run


def _weekday_profile(history: list[Decimal], start: date, horizon: int) -> list[Decimal]:
    """The same weekday's average over the last 4 weeks (at least 2 of each weekday)."""
    recent = history[-28:]
    first = start - timedelta(days=len(recent))
    by_weekday: dict[int, list[Decimal]] = {}
    for offset, value in enumerate(recent):
        by_weekday.setdefault((first + timedelta(days=offset)).weekday(), []).append(value)
    overall = _mean(recent)
    return [
        _mean(by_weekday[day.weekday()]) if len(by_weekday.get(day.weekday(), [])) >= 2 else overall
        for day in (start + timedelta(days=step) for step in range(horizon))
    ]


def _damped_trend(history: list[Decimal], start: date, horizon: int) -> list[Decimal]:
    """Last week's average moved to its last day, plus the weekly change, per day and damped."""
    week = _mean(history[-7:])
    slope = (week - _mean(history[-14:-7])) / 7
    level = week + slope * 3  # a week's average sits three days before that week's last day
    output: list[Decimal] = []
    reach = Decimal(0)
    factor = Decimal(1)
    for _ in range(horizon):
        factor *= DAMPING
        reach += factor
        output.append(max(Decimal(0), level + slope * reach))
    return output


_FORECASTERS: dict[Method, Forecaster] = {
    "flat-7": _flat(7),
    "flat-14": _flat(14),
    "weekday-profile": _weekday_profile,
    "damped-trend": _damped_trend,
}


def _quantile(values: list[Decimal], fraction: Decimal) -> Decimal:
    """A quantile by linear interpolation between the closest two values."""
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = fraction * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def _window_length(history_days: int, horizon: int) -> int:
    """The test window: the horizon, up to 14 days, as far as the history allows 10 tests."""
    for window in sorted({min(horizon, 14), min(horizon, 7)}, reverse=True):
        if history_days - MIN_HISTORY_DAYS - window + 1 >= MIN_BACKTEST_ORIGINS:
            return window
    return 0


def _origin_errors(
    values: list[Decimal], first_day: date, method: Method, window: int
) -> tuple[list[tuple[Decimal, Decimal]], Decimal]:
    """(forecast total, actual total) for every origin that leaves a full test window, and the
    mean absolute error of the individual days, which separates methods whose totals tie."""
    run = _FORECASTERS[method]
    out: list[tuple[Decimal, Decimal]] = []
    daily_errors: list[Decimal] = []
    for origin in range(MIN_HISTORY_DAYS, len(values) - window + 1):
        start = first_day + timedelta(days=origin)
        predicted_days = run(values[:origin], start, window)
        actual_days = values[origin : origin + window]
        out.append((sum(predicted_days, Decimal(0)), sum(actual_days, Decimal(0))))
        daily_errors.extend(abs(a - p) for p, a in zip(predicted_days, actual_days, strict=True))
    return out, _mean(daily_errors)


def trailing_run(daily: Daily) -> tuple[list[date], list[Decimal], int]:
    """The latest run of consecutive days, and how many earlier days sit before a gap."""
    days = sorted(daily)
    if not days:
        return [], [], 0
    start = len(days) - 1
    while start > 0 and days[start] - days[start - 1] == timedelta(days=1):
        start -= 1
    kept = days[start:][-MAX_HISTORY_DAYS:]
    return kept, [daily[day] for day in kept], start


def forecast_series(daily: Daily, horizon: int) -> SeriesForecast:
    """Forecast the days after the latest consecutive run in ``daily``."""
    if not 1 <= horizon <= MAX_HORIZON_DAYS:
        raise ValueError(f"The horizon must be 1-{MAX_HORIZON_DAYS} days")
    days, values, before_gap = trailing_run(daily)
    notes: list[str] = []
    if before_gap > 0:
        notes.append(
            f"{before_gap} earlier days sit before a gap and are not used: a missing day is "
            "never assumed to be zero."
        )
    if len(days) < MIN_HISTORY_DAYS:
        return SeriesForecast(
            status="insufficient_history",
            history_days=len(days),
            notes=[
                f"Needs {MIN_HISTORY_DAYS} consecutive observed days; this series has {len(days)}.",
                *notes,
            ],
        )
    first_day, last_day = days[0], days[-1]
    start = last_day + timedelta(days=1)
    window = _window_length(len(days), horizon)
    scores: list[MethodScore] = []
    errors: dict[Method, list[tuple[Decimal, Decimal]]] = {}
    daily_error: dict[Method, Decimal] = {}
    if window:
        for method in _METHODS:
            pairs, daily_error[method] = _origin_errors(values, first_day, method, window)
            errors[method] = pairs
            scores.append(
                MethodScore(
                    method=method,
                    mean_absolute_error_usd=_mean([abs(a - p) for p, a in pairs]).quantize(CENT),
                )
            )
        # the smallest total error wins, then the smallest daily error, then the simpler method
        best = min(
            scores,
            key=lambda score: (
                score.mean_absolute_error_usd,
                daily_error[score.method].quantize(CENT),
                _METHODS.index(score.method),
            ),
        )
        chosen: Method = best.method
    else:
        chosen = "flat-14"
        notes.append(
            "Too little history to test the methods; the 14-day flat average is used with no "
            f"range. A range needs {MIN_HISTORY_DAYS + 7 + MIN_BACKTEST_ORIGINS - 1} "
            "consecutive days or more."
        )
    predicted_days = _FORECASTERS[chosen](values, start, horizon)
    total = sum(predicted_days, Decimal(0))
    result = SeriesForecast(
        status="available",
        method=chosen,
        method_text=_METHOD_TEXT[chosen],
        history_start=first_day,
        history_end=last_day,
        history_days=len(days),
        forecast_start=start,
        forecast_days=horizon,
        total_usd=total.quantize(CENT),
        daily_average_usd=(total / horizon).quantize(CENT),
        scores=scores,
        forecast=[
            (start + timedelta(days=step), value.quantize(CENT))
            for step, value in enumerate(predicted_days)
        ],
        notes=notes,
    )
    if not window:
        result.backtest = BacktestSummary(
            status="insufficient_history",
            note="Needs more days to hold out test windows; no accuracy is claimed.",
        )
        return result
    pairs = errors[chosen]
    absolute = [abs(a - p) for p, a in pairs]
    percent = [abs(a - p) / a for p, a in pairs if a > 0]
    result.backtest = BacktestSummary(
        status="available",
        horizon_days=window,
        origins=len(pairs),
        mean_absolute_error_usd=_mean(absolute).quantize(CENT),
        mean_absolute_percent_error=(
            (_mean(percent) * 100).quantize(Decimal("0.1")) if percent else None
        ),
        note=(
            f"Each of {len(pairs)} past days was used as a starting point: the method saw only "
            f"the days before it and forecast the next {window} days, which were then compared "
            "with what was observed."
        ),
    )
    # the range applies the spread of past relative errors to this forecast's total
    ratios = [(a - p) / p for p, a in pairs if p > 0]
    if ratios:
        low = max(Decimal(-1), _quantile(ratios, LOW_QUANTILE))
        high = _quantile(ratios, HIGH_QUANTILE)
        # a method that was off the same way in nine tests of ten has a spread that sits
        # to one side of its own forecast; the range then stops at the forecast, so the
        # forecast is never outside the range it is shown with
        bias = None
        if low > 0:
            low, bias = Decimal(0), "below"
        elif high < 0:
            high, bias = Decimal(0), "above"
        result.low_usd = (total * (1 + low)).quantize(CENT)
        result.high_usd = (total * (1 + high)).quantize(CENT)
        result.beyond_test_window = horizon > window
        result.range_basis = (
            f"From the 10th to the 90th percentile of how far the {window}-day totals were off "
            f"in {len(pairs)} backtests of this method on this series"
            + (
                f", applied to the {horizon}-day total. It is a range these tests saw, not a "
                f"guarantee, and a horizon longer than the {window}-day test window is less "
                "certain."
                if horizon > window
                else ". It is a range these tests saw, not a guarantee."
            )
        )
        if bias:
            result.notes.append(
                f"In 9 of 10 backtests or more the observed {window}-day total was "
                f"{'above' if bias == 'below' else 'below'} the forecast, so it is likely "
                f"{bias} what will be observed."
            )
    return result


# --- building the daily series from stored usage (still no IO: callers pass rows in) ---

SeriesBasis = Literal[
    "semoss_recorded",
    "usage_estimate",
    "aws_usage_estimate",
    "azure_usage_estimate",
    "gcp_usage_estimate",
    "databricks_usage_estimate",
    "snowflake_usage_estimate",
    "bigquery_usage_estimate",
    "function_usage_estimate",
    "provider_reported",
]
BASIS_TEXT: dict[SeriesBasis, str] = {
    "semoss_recorded": "The cost SEMOSS itself recorded for each model call.",
    "usage_estimate": "Usage priced with the resource rates set in this add-on; an estimate.",
    "aws_usage_estimate": "AWS usage at on-demand list price; an estimate, not an invoice.",
    "azure_usage_estimate": "Azure usage at pay-as-you-go list price; an estimate, not an invoice.",
    "gcp_usage_estimate": "Google Cloud usage at list price; an estimate, not an invoice.",
    "databricks_usage_estimate": ("Databricks DBUs at list price; an estimate, not an invoice."),
    "snowflake_usage_estimate": (
        "Snowflake credits at the price per credit you set; an estimate, not an invoice."
    ),
    "bigquery_usage_estimate": (
        "BigQuery billed bytes at the price per TiB you set; an estimate, not an invoice."
    ),
    "function_usage_estimate": (
        "Textract pages and Transcribe audio SEMOSS recorded, at AWS on-demand list price; "
        "an estimate, not an invoice."
    ),
    "provider_reported": (
        "Dollars from the provider's own cost report; closer to billing than a list-price "
        "estimate, but not the invoice."
    ),
}


class SeriesForecastRequest(Model):
    horizon_days: Annotated[int, Field(ge=1, le=MAX_HORIZON_DAYS)] = 30


class SeriesResult(Model):
    id: str
    label: str
    basis: SeriesBasis
    basis_text: str
    forecast: SeriesForecast


Totals = dict[tuple[Kind, SeriesBasis], dict[date, Decimal]]


def add_events(
    totals: Totals, events: Iterable[CostedEvent], covered: set[date], zone: ZoneInfo
) -> tuple[int, int]:
    """Add events to daily totals per (kind, basis). Returns (unpriced, open-day) counts.

    Only days a sync read after they closed count. Bases are never added together.
    """
    unpriced = open_day = 0
    for item in events:
        day = local_day(item.event.occurred_at, zone)
        if day not in covered:
            open_day += 1
            continue
        valuation = item.valuation
        if valuation.basis == "unavailable" or valuation.amount_usd is None:
            unpriced += 1
            continue
        basis: SeriesBasis = (
            "semoss_recorded"
            if valuation.basis == "semoss_recorded_model_cost"
            else "usage_estimate"
        )
        per_day = totals.setdefault((item.event.kind, basis), {})
        per_day[day] = per_day.get(day, Decimal(0)) + valuation.amount_usd
    return unpriced, open_day


def count_waiting_for_reprice(
    events: Iterable[CostedEvent],
    rated: set[tuple[Kind, str]],
    covered: set[date],
    zone: ZoneInfo,
    tally: list[int],
) -> Iterator[CostedEvent]:
    """Pass events through, counting the unpriced ones whose resource has a saved rate now.

    Those were imported before the rate existed. Rates apply only at import, so they stay
    out of the series until "Price past usage again" prices them; a call whose resource has
    no rate at all is a different problem and is not counted here."""
    for item in events:
        if (
            item.valuation.basis == "unavailable"
            and (item.event.kind, item.event.resource_id) in rated
            and local_day(item.event.occurred_at, zone) in covered
        ):
            tally[0] += 1
        yield item


def fill_covered_days(totals: Totals, covered: set[date]) -> None:
    """On a day a sync read after it closed, a series with no events really was zero."""
    for per_day in totals.values():
        for day in covered:
            per_day.setdefault(day, Decimal(0))


def _day_sums(
    items: Iterable[tuple[str, date, Decimal | None]],
) -> tuple[dict[str, dict[date, Decimal]], int]:
    """Daily totals per name. A day with any unpriced item is left out, not zeroed."""
    totals: dict[str, dict[date, Decimal]] = {}
    holes: set[tuple[str, date]] = set()
    for name, day, amount in items:
        if amount is None:
            holes.add((name, day))
            continue
        per_day = totals.setdefault(name, {})
        per_day[day] = per_day.get(day, Decimal(0)) + amount
    for name, day in holes:
        totals.get(name, {}).pop(day, None)
    return totals, len(holes)


def cloud_day_series(lines: Iterable[CloudDayLine]) -> tuple[dict[str, dict[date, Decimal]], int]:
    """Daily estimate per cloud service. A day with any unpriced line is left out, not zeroed."""
    return _day_sums((line.service, line.day, line.amount_usd) for line in lines)


def databricks_day_series(
    lines: Iterable[DatabricksDayLine],
) -> tuple[dict[str, dict[date, Decimal]], int]:
    """Daily estimate per Databricks product, with the same treatment of unpriced days."""
    return _day_sums((line.product, line.day, line.amount_usd) for line in lines)


def snowflake_day_series(
    lines: Iterable[SnowflakeDayLine],
) -> tuple[dict[str, dict[date, Decimal]], int]:
    """Daily dollars per warehouse. Without a price per credit a day is unavailable, not zero."""
    return _day_sums((line.warehouse, line.day, line.amount_usd) for line in lines)


def bigquery_day_series(
    lines: Iterable[BigQueryDayLine],
) -> tuple[dict[str, dict[date, Decimal]], int]:
    """Daily dollars per project. Without a price per TiB a day is unavailable, not zero."""
    return _day_sums((line.project, line.day, line.amount_usd) for line in lines)


def function_day_series(
    lines: Iterable[FunctionLine],
) -> tuple[dict[str, dict[date, Decimal]], int]:
    """Daily dollars per function (Textract, Transcribe); a day with no price is unavailable."""
    return _day_sums((line.kind, line.day, line.usd) for line in lines)


def provider_day_series(
    lines: Iterable[ProviderLine],
) -> tuple[dict[str, dict[date, Decimal]], int]:
    """Daily dollars per provider from its cost report; token lines carry no dollars."""
    return _day_sums(
        (line.provider, line.day, line.amount_usd) for line in lines if line.kind == "cost"
    )
