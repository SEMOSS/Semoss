from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from semoss_cost.allocation import allocate
from semoss_cost.budgets import evaluate_budgets
from semoss_cost.costing import (
    Budget,
    ControlSettings,
    CostEvent,
    CostPool,
    PoolWeight,
    ResourceRate,
    Scope,
    StoredControls,
    Valuation,
    model_events,
    price_event,
    summarize_costs,
)
from semoss_cost.forecasting import ForecastUnavailable
from semoss_cost.ledger import ImportConflict
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.semoss_usage import NativeUsageRow, SyncWindow
from semoss_cost.workload_forecast import WorkloadLine, WorkloadPlan, backtest, project_workload

START = datetime(2026, 12, 1, tzinfo=UTC)
WINDOW = SyncWindow(start="2026-12-01", end="2027-01-01")
USER = Scope(kind="user", id="alice", login_type="NATIVE")


def event(event_id: str = "query-1", **changes: object) -> CostEvent:
    return CostEvent.model_validate(
        dict(
            event_id=event_id,
            kind="database",
            occurred_at=START,
            resource_id="db-1",
            user_id="alice",
            login_type="NATIVE",
            duration_ms=1000,
            failed=False,
        )
        | changes
    )


def test_duration_is_a_number_in_json_not_a_decimal_string() -> None:
    data = event(duration_ms="3641.0").model_dump(mode="json")
    assert data["duration_ms"] == 3641.0 and isinstance(data["duration_ms"], float)
    assert event(duration_ms=None).model_dump(mode="json")["duration_ms"] is None
    # The value is still an exact Decimal for pricing and allocation.
    assert event(duration_ms="3641.5").duration_ms == Decimal("3641.5")


def controls(**changes: object) -> StoredControls:
    return StoredControls(
        version=1,
        definition=ControlSettings.model_validate({"change_note": "Test-only rates", **changes}),
        saved_at=START,
        saved_by="test",
    )


def rate(price: str = "0.01", **changes: object) -> ResourceRate:
    return ResourceRate.model_validate(
        dict(resource_id="db-1", kind="database", unit="request", price=price) | changes
    )


def test_unknown_is_not_free_and_rates_are_explainable() -> None:
    missing = price_event(event(), controls())
    assert missing.valuation.amount_usd is None
    assert missing.valuation.basis == "unavailable"
    settings = controls(rates=[rate(unit="query_second", price="0.125")])
    priced = price_event(event(duration_ms=2500), settings)
    assert priced.valuation.amount_usd == Decimal("0.312500")
    assert priced.valuation.rate == settings.definition.rates[0]
    assert priced.valuation.controls_version == 1
    assert "2500" in priced.valuation.formula
    assert price_event(event(duration_ms=None), settings).valuation.amount_usd is None
    assert price_event(event(), controls(rates=[rate("0")])).valuation.amount_usd == 0


def test_recorded_cost_wins_without_adding_a_second_estimate() -> None:
    priced = price_event(event(kind="model", recorded_usd="0.03"), controls())
    summary = summarize_costs([priced, price_event(event(), controls())])
    assert summary.recorded_usd == Decimal("0.03")
    assert summary.estimated_usd is None
    assert summary.unpriced_events == 1
    assert summary.events == 2


def test_token_prices_require_known_parts_and_do_not_guess_cache_pricing() -> None:
    settings = controls(rates=[rate(kind="model", unit="tokens", price="2", output_price="4")])
    model = event(kind="model", input_tokens=1000, output_tokens=200)
    assert price_event(model, settings).valuation.amount_usd == Decimal("0.002800")
    assert (
        price_event(model.model_copy(update={"input_tokens": None}), settings).valuation.amount_usd
        is None
    )
    assert (
        price_event(
            model.model_copy(update={"special_token_pricing": True}), settings
        ).valuation.amount_usd
        is None
    )


@pytest.mark.parametrize(
    "invalid",
    [
        {"kind": "user", "id": "alice"},
        {"kind": "application"},
        {"kind": "deployment", "id": "alice"},
        {"kind": "resource", "id": "db", "login_type": "NATIVE"},
    ],
)
def test_scopes_never_guess_identity(invalid: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Scope.model_validate(invalid)


def test_user_scope_requires_both_identity_parts() -> None:
    assert USER.matches(event())
    assert not USER.matches(event(login_type="OIDC"))
    assert not USER.matches(event(user_id=None))
    assert Scope(kind="application", id="app").matches(event(application_id="app"))


def test_allocation_conserves_micros_and_is_not_a_second_bill() -> None:
    pool = CostPool(id="shared", name="Compute", monthly_usd="10", method="requests")
    settings = controls(pools=[pool])
    rows = [event(str(i), user_id=user) for i, user in enumerate(["alice", "bob", "carol"])]
    result = allocate(settings, WINDOW, rows)
    assert sum((item.amount_usd for item in result.shares), Decimal(0)) == Decimal("10")
    assert result.unallocated_usd == 0
    assert all(item.basis == "allocated_infrastructure" for item in result.shares)
    assert sorted(item.amount_usd for item in result.shares) == [
        Decimal("3.333333"),
        Decimal("3.333333"),
        Decimal("3.333334"),
    ]
    assert allocate(settings, WINDOW, []).unallocated_usd == Decimal("10")


def test_allocation_preserves_unattributed_and_zero_weight_usage() -> None:
    settings = controls(
        pools=[
            CostPool(
                id="pool",
                name="Database",
                monthly_usd="31",
                method="query_ms",
            )
        ]
    )
    result = allocate(
        settings,
        WINDOW,
        [
            event("known", duration_ms=100),
            event("unknown", user_id=None, duration_ms=300),
            event("zero", user_id="zero", duration_ms=0),
        ],
    )
    assert result.shares[0].amount_usd == Decimal("7.75")
    assert result.unallocated_usd == Decimal("23.25")
    incomplete = allocate(settings, WINDOW, [event(duration_ms=None)])
    assert incomplete.unallocated_usd == Decimal("31")
    assert incomplete.warnings


def test_fixed_weights_and_calendar_proration_cross_month_boundary() -> None:
    pool = CostPool(
        id="fixed",
        name="Hosting",
        monthly_usd="31",
        method="fixed",
        weights=[PoolWeight(scope=USER, weight="1")],
    )
    result = allocate(controls(pools=[pool]), SyncWindow(start="2026-12-31", end="2027-01-02"), [])
    assert result.shares[0].amount_usd == Decimal("2")
    with pytest.raises(ValidationError):
        CostPool(id="bad", name="Invalid", monthly_usd="2", method="fixed")


def test_budget_alerts_are_scoped_and_unknowns_block_projection() -> None:
    budget = Budget(
        id="personal",
        name="My December",
        scope=USER,
        window=WINDOW,
        amount_usd="0.02",
        basis="usage_estimate",
    )
    settings = controls(rates=[rate()], budgets=[budget])
    rows = [
        price_event(event("1"), settings),
        price_event(event("2"), settings),
        price_event(event("other", user_id="bob"), settings),
        price_event(event("missing", resource_id="unpriced"), settings),
    ]
    result = evaluate_budgets(settings, rows, [], now=START + timedelta(days=2))
    alerts = {alert.kind: alert for alert in result}
    assert alerts["threshold"].observed_usd == Decimal("0.02")
    assert alerts["missing_price"].scope == USER
    assert "projected_overrun" not in alerts
    complete = evaluate_budgets(settings, rows[:2], [], now=START + timedelta(days=2))
    assert any(alert.kind == "projected_overrun" for alert in complete)
    assert evaluate_budgets(settings, rows, [], now=START - timedelta(seconds=1)) == []


def test_persistence_freezes_rate_snapshots_and_rejects_stale_writes(tmp_path: Path) -> None:
    ledger = OperationsLedger(tmp_path / "cost.db")
    ledger.initialize()
    first = ledger.save_controls(ControlSettings(change_note="Initial", rates=[rate()]), 0, "admin")
    ledger.import_events(
        "local",
        "https://example/engine/runPixel",
        "UTC",
        "database",
        SyncWindow(start="2026-12-01", end="2026-12-02"),
        [event()],
        first,
    )
    second = ledger.save_controls(
        ControlSettings(change_note="New rate", rates=[rate("0.05")]), 1, "admin"
    )
    ledger.import_events(
        "local",
        "https://example/engine/runPixel",
        "UTC",
        "database",
        SyncWindow(start="2026-12-01", end="2026-12-02"),
        [event(), event("new")],
        second,
    )
    saved = ledger.cost_events("local", WINDOW)
    assert [item.valuation.amount_usd for item in saved] == [Decimal("0.05"), Decimal("0.01")]
    assert {item.valuation.controls_version for item in saved} == {1, 2}
    assert ledger.controls(1) == first
    with pytest.raises(ImportConflict):
        ledger.save_controls(first.definition, 0, "admin")
    with pytest.raises(ImportConflict):
        ledger.import_events(
            "local", "https://other/engine/runPixel", "UTC", "database", WINDOW, [event()], second
        )


def test_alert_deduplication_and_acknowledgment_survive_reopen(tmp_path: Path) -> None:
    path = tmp_path / "cost.db"
    ledger = OperationsLedger(path)
    ledger.initialize()
    settings = controls(
        budgets=[
            Budget(
                id="b",
                name="Personal",
                scope=USER,
                window=WINDOW,
                amount_usd="0.001",
                basis="usage_estimate",
            )
        ],
        rates=[rate()],
    )
    alerts = evaluate_budgets(
        settings, [price_event(event(), settings)], [], now=START + timedelta(days=1)
    )
    ledger.save_alerts(alerts)
    ledger.save_alerts(alerts)
    assert len(ledger.alerts()) == len(alerts)
    ledger.acknowledge_alert(alerts[0].id)
    reopened = OperationsLedger(path)
    reopened.save_alerts(alerts)
    assert next(item for item in reopened.alerts() if item.id == alerts[0].id).acknowledged


def test_workload_forecast_separates_fixed_and_variable_costs() -> None:
    settings = controls(
        rates=[rate("0.01")],
        pools=[CostPool(id="compute", name="Compute", monthly_usd="31")],
    )
    plan = WorkloadPlan(
        start="2026-12-01",
        days=10,
        users=10,
        future_users=20,
        usage_growth_percent="50",
        pool_ids=["compute"],
        lines=[WorkloadLine(resource_id="db-1", kind="database", requests_per_user_day="2")],
    )
    result = project_workload(settings, plan)
    assert result.fixed_usd == Decimal("10")
    assert result.baseline_variable_usd == Decimal("2")
    assert result.scenario_variable_usd == Decimal("6")
    assert result.scenario_total_usd == Decimal("16")
    assert result.prediction_interval is None
    with pytest.raises(ForecastUnavailable):
        project_workload(controls(), plan)


def test_backtest_measures_observed_error_and_rejects_history_gaps() -> None:
    settings = controls(rates=[rate("1")])
    rows = [
        price_event(event(str(day), occurred_at=START + timedelta(days=day)), settings)
        for day in range(14)
    ]
    measured = backtest(rows, "usage_estimate")
    assert measured.status == "available"
    assert measured.samples == 7
    assert measured.mean_absolute_error_usd == 0
    assert backtest(rows[:2], "usage_estimate").status == "insufficient_history"
    assert backtest(rows[:8] + rows[9:], "usage_estimate").status == "incomplete_history"


def test_model_pairing_never_reuses_input_tokens_for_multiple_responses() -> None:
    incoming = NativeUsageRow(
        message_id="input",
        transaction_id="transaction",
        message_type="INPUT",
        occurred_at=START,
        model_id="db-1",
        tokens=1000,
        user_id="alice",
        user_type="NATIVE",
        cache_read_tokens=0,
        cache_creation_tokens=0,
        thinking_tokens=0,
    )
    response = incoming.model_copy(
        update={"message_id": "output", "message_type": "RESPONSE", "tokens": 200}
    )
    other = response.model_copy(update={"message_id": "another"})
    assert all(item.input_tokens is None for item in model_events([incoming, response, other]))
    settings = controls(rates=[rate(kind="model", unit="tokens", price="2", output_price="4")])
    reported = price_event(model_events([incoming, response])[0], settings).valuation
    assert reported.amount_usd == Decimal("0.002800")
    assert "not reported" not in reported.formula


def test_unreported_cache_and_thinking_counts_are_excluded_but_real_ones_are_not_guessed() -> None:
    settings = controls(rates=[rate(kind="model", unit="tokens", price="2", output_price="4")])

    def valuation(**counts: int | None) -> Valuation:
        incoming = NativeUsageRow(
            message_id="input",
            transaction_id="transaction",
            message_type="INPUT",
            occurred_at=START,
            model_id="db-1",
            tokens=1000,
            user_id="alice",
            user_type="NATIVE",
            cache_read_tokens=counts.get("cache_read"),
            cache_creation_tokens=counts.get("cache_creation"),
        )
        response = incoming.model_copy(
            update={
                "message_id": "output",
                "message_type": "RESPONSE",
                "tokens": 200,
                "thinking_tokens": counts.get("thinking"),
            }
        )
        return price_event(model_events([incoming, response])[0], settings).valuation

    # SEMOSS leaves these empty for models that do not report them (NULL, not zero).
    empty = valuation()
    assert empty.amount_usd == Decimal("0.002800")
    assert empty.basis == "usage_estimate"
    assert "not reported by SEMOSS and are excluded" in empty.formula
    one_empty = valuation(cache_read=0, cache_creation=0)
    assert one_empty.amount_usd == Decimal("0.002800")
    assert "not reported" in one_empty.formula
    # Real non-zero counts still need cache or thinking prices this estimate does not have.
    for counts in ({"cache_read": 5}, {"cache_creation": 5}, {"thinking": 5}):
        assert (
            valuation(**{"cache_read": 0, "cache_creation": 0, "thinking": 0, **counts}).amount_usd
            is None
        )
        assert valuation(**counts).amount_usd is None


def test_events_are_filed_under_the_day_in_the_source_timezone(tmp_path: Path) -> None:
    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    local_window = SyncWindow(start="2026-12-01", end="2026-12-02")
    row = event(kind="model", occurred_at=datetime(2026, 12, 2, 1, tzinfo=UTC))
    result = ledger.import_events(
        "local",
        "https://example/engine/runPixel",
        "America/Los_Angeles",
        "model",
        local_window,
        [row],
        controls(),
    )
    assert result["inserted"] == 1
    # 01:00 UTC on 2 December is the evening of 1 December in Los Angeles.
    assert len(ledger.cost_events("local", local_window)) == 1
    assert ledger.cost_events("local", SyncWindow(start="2026-12-02", end="2026-12-03")) == []


@pytest.mark.parametrize("unit,kind", [("query_second", "database"), ("tokens", "model")])
def test_forecasts_do_not_treat_missing_workload_quantities_as_zero(unit: str, kind: str) -> None:
    settings = controls(
        rates=[
            rate(
                unit=unit,
                kind=kind,
                output_price="2" if unit == "tokens" else None,
            )
        ]
    )
    plan = WorkloadPlan.model_validate(
        {
            "start": "2026-12-01",
            "lines": [
                {
                    "resource_id": "db-1",
                    "kind": kind,
                    "requests_per_user_day": "1",
                }
            ],
        }
    )
    with pytest.raises(ForecastUnavailable, match="quantities"):
        project_workload(settings, plan)


def test_alert_resolution_keeps_history_and_acknowledgment(tmp_path: Path) -> None:
    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    settings = controls(
        rates=[rate()],
        budgets=[
            Budget(
                id="test",
                name="Budget",
                scope=USER,
                window=WINDOW,
                amount_usd="0.001",
                basis="usage_estimate",
            )
        ],
    )
    ledger.save_controls(settings.definition, 0, "test")
    alerts = evaluate_budgets(
        settings, [price_event(event(), settings)], [], now=START + timedelta(days=1)
    )
    ledger.save_alerts(alerts, evaluated_version=1)
    ledger.acknowledge_alert(alerts[0].id)
    ledger.save_alerts([], evaluated_version=1)
    assert all(alert.resolved for alert in ledger.alerts())
    ledger.save_alerts(alerts, evaluated_version=1)
    assert all(not alert.resolved for alert in ledger.alerts())
    assert next(alert for alert in ledger.alerts() if alert.id == alerts[0].id).acknowledged
