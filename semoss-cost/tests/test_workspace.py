from datetime import date
from decimal import Decimal

import pytest
from pydantic import ValidationError
from test_cost_controls import START, USER, WINDOW, controls, event, rate

from semoss_cost.costing import (
    Budget,
    Commitment,
    ControlSettings,
    ReviewDecision,
    Scope,
    price_event,
)
from semoss_cost.workspace import (
    build_overview,
    commitment_summary,
    governance_checks,
    summarize_budget,
)


def test_overview_keeps_cost_bases_and_missing_days_separate() -> None:
    settings = controls(rates=[rate()])
    rows = [
        price_event(event(application_id="app"), settings),
        price_event(event("model", kind="model", recorded_usd="0.03"), settings),
        price_event(event("missing", resource_id="unknown", failed=True), settings),
    ]
    result = build_overview(rows, WINDOW, settings, USER)
    assert result.totals.recorded_usd == Decimal("0.03")
    assert result.totals.estimated_usd == Decimal("0.01")
    assert result.totals.unpriced_events == 1
    assert len(result.timeline) == 1
    assert result.timeline[0].day == date(2026, 12, 1)
    assert {item.category for item in result.insights} == {"pricing", "reliability", "attribution"}
    assert all(item.savings_usd is None for item in result.insights)
    empty = build_overview([], WINDOW, settings, USER)
    assert empty.totals.estimated_usd is None
    assert not empty.timeline and not empty.insights


def test_attribution_advice_names_the_right_source_for_models_and_databases() -> None:
    settings = controls(rates=[rate()])
    rows = [
        price_event(event("db"), settings),
        price_event(event("llm", kind="model", resource_id="gpt", recorded_usd="0.03"), settings),
    ]
    found = {
        item.resource_id: item
        for item in build_overview(rows, WINDOW, settings, None).insights
        if item.category == "attribution"
    }
    assert set(found) == {"db-1", "gpt"}
    database, model = found["db-1"].next_step, found["gpt"].next_step
    assert "Database query tracking records no application ID" in database
    # A model call's application comes from the model log, not from query tracking.
    assert "Query tracking" not in model and "query tracking" not in model
    assert "model call has an application only when SEMOSS logged one" in model


def test_the_unpriced_advice_points_at_repricing_not_at_a_dead_end() -> None:
    rows = [price_event(event(), controls())]
    pricing = [
        i
        for i in build_overview(rows, WINDOW, controls(), None).insights
        if i.category == "pricing"
    ]
    assert len(pricing) == 1
    assert "Price past usage again" in pricing[0].next_step
    assert "not automatically repriced" not in pricing[0].next_step


def test_review_is_scoped_and_changes_do_not_claim_savings() -> None:
    rows = [price_event(event(), controls())]
    original = build_overview(rows, WINDOW, controls(), USER).insights[0]
    decision = ReviewDecision(id=original.id, status="planned", note="Review rate evidence")
    settings = controls(reviews=[decision])
    assert build_overview(rows, WINDOW, settings, USER).insights[0].review == decision
    assert build_overview(rows, WINDOW, settings, None).insights[0].review is None
    selected = build_overview(
        rows, WINDOW, settings, USER, selection=Scope(kind="resource", id="db-1")
    )
    assert selected.insights[0].review is None
    with pytest.raises(ValidationError):
        ReviewDecision(id=original.id, status="captured", note="Not verified")
    with pytest.raises(ValidationError):
        controls(reviews=[decision, decision])


def test_commitments_prorate_only_overlapping_declared_obligations() -> None:
    commitment = Commitment(
        id="local",
        name="Local lease",
        provider="local",
        start="2026-12-16",
        end="2027-01-16",
        monthly_usd="31",
        note="Test-only obligation; not a provider purchase",
    )
    result = commitment_summary(commitment, WINDOW, date(2026, 12, 17))
    assert result.period_usd == Decimal("16")
    assert result.state == "active"
    assert result.savings_usd is None
    assert commitment_summary(commitment, WINDOW, date(2026, 12, 1)).state == "upcoming"
    assert commitment_summary(commitment, WINDOW, date(2027, 1, 16)).state == "ended"
    outside = commitment.model_copy(update={"start": date(2027, 2, 1), "end": date(2027, 3, 1)})
    assert commitment_summary(outside, WINDOW, date(2026, 12, 1)).period_usd == 0
    with pytest.raises(ValidationError):
        Commitment.model_validate({**commitment.model_dump(mode="json"), "end": "2026-12-16"})
    with pytest.raises(ValidationError):
        controls(commitments=[commitment, commitment])
    assert not ControlSettings(change_note="Legacy settings").commitments


def test_budget_progress_is_a_lower_bound_not_a_complete_bill() -> None:
    settings = controls(rates=[rate()])
    budget = Budget(
        id="personal",
        name="My budget",
        scope=USER,
        window=WINDOW,
        amount_usd="0.02",
        basis="usage_estimate",
        threshold_percent="50",
    )
    rows = [price_event(event(), settings)]
    progress = summarize_budget(budget, rows, [], now=START.replace(day=2))
    assert progress.state == "near_threshold"
    assert progress.used_percent == Decimal("50")
    assert progress.remaining_usd == Decimal("0.01")
    over = summarize_budget(budget, rows * 3, [], now=START.replace(day=2))
    assert over.state == "over_budget" and over.remaining_usd == Decimal("-0.01")
    incomplete = summarize_budget(
        budget,
        rows + [price_event(event("unknown", resource_id="other"), settings)],
        [],
        now=START.replace(day=2),
    )
    assert incomplete.state == "incomplete" and incomplete.unknown_events == 1
    incomplete_over = summarize_budget(
        budget,
        rows * 3 + [price_event(event("unknown", resource_id="other"), settings)],
        [],
        now=START.replace(day=2),
    )
    assert incomplete_over.state == "over_budget" and incomplete_over.unknown_events == 1
    assert summarize_budget(budget, [], [], now=START.replace(day=2)).state == "unavailable"
    assert summarize_budget(budget, [], [], now=START).state == "not_started"
    higher = budget.model_copy(update={"amount_usd": Decimal("1")})
    assert summarize_budget(higher, rows, [], now=START.replace(day=2)).state == "below_threshold"


def test_secure_reports_configuration_not_a_compliance_score() -> None:
    local = governance_checks("http://127.0.0.1:8767", "https://semoss.test/Monolith")
    assert next(item for item in local if item.id == "browser-transport").state == "development"
    assert next(item for item in local if item.id == "cloud-assessment").state == "not_assessed"
    remote = governance_checks("https://costs.test", "http://127.0.0.1:8080/Monolith")
    assert next(item for item in remote if item.id == "browser-transport").state == "configured"
    assert next(item for item in remote if item.id == "upstream-transport").state == "development"


def test_recommendation_lifecycle_requires_owner_and_verification_evidence() -> None:
    key = "a" * 64
    ReviewDecision(id=key, status="planned", note="Queued")
    ReviewDecision(id=key, status="approved", note="Go", owner="platform-team")
    ReviewDecision(id=key, status="implemented", note="Done", owner="platform-team")
    verified = ReviewDecision(
        id=key,
        status="verified",
        note="Checked",
        owner="platform-team",
        verification="Unpriced count fell from 12 to 0 in the Dec report",
    )
    assert verified.verification is not None
    with pytest.raises(ValidationError, match="accountable owner"):
        ReviewDecision(id=key, status="approved", note="No owner")
    with pytest.raises(ValidationError, match="verification evidence"):
        ReviewDecision(id=key, status="verified", note="Trust me", owner="platform-team")
    with pytest.raises(ValidationError, match="only to a verified"):
        ReviewDecision(id=key, status="planned", note="Early", verification="Not yet true")
    legacy = ReviewDecision.model_validate({"id": key, "status": "dismissed", "note": "Old"})
    assert legacy.owner is None and legacy.verification is None
