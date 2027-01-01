from decimal import Decimal

from test_cost_controls import controls, event

from semoss_cost.costing import price_event
from semoss_cost.model_comparison import compare_models, unanswered_by_model
from semoss_cost.semoss_usage import NativeUsageRow

AT = "2026-12-01T12:00:00Z"


def response(event_id: str, model: str, latency: int | None, recorded: str | None = None):  # type: ignore[no-untyped-def]
    changes: dict[str, object] = {
        "kind": "model",
        "resource_id": model,
        "duration_ms": latency,
        "failed": None,
        "output_tokens": 10,
    }
    if recorded is not None:
        changes["recorded_usd"] = recorded
    return price_event(event(event_id, **changes), controls())


def native(message_id: str, kind: str, model: str, transaction: str | None) -> NativeUsageRow:
    return NativeUsageRow.model_validate(
        {
            "message_id": message_id,
            "transaction_id": transaction,
            "message_type": kind,
            "occurred_at": AT,
            "model_id": model,
            "user_id": "alice",
            "user_type": "NATIVE",
            "tokens": 5,
        }
    )


def test_cost_and_latency_are_computed_per_model_without_ranking() -> None:
    rows = [
        response("a1", "fast", 100, "0.10"),
        response("a2", "fast", 300, "0.30"),
        response("a3", "fast", None, None),
        response("b1", "slow", 2000, "1.00"),
    ]
    result = compare_models(rows, [])
    fast, slow = result.models
    assert (fast.model_id, slow.model_id) == ("fast", "slow")
    assert fast.responses == 3 and fast.unpriced_responses == 1
    assert fast.recorded_usd == Decimal("0.40") and fast.avg_recorded_usd == Decimal("0.2")
    assert fast.estimated_usd is None and fast.avg_estimated_usd is None
    assert fast.latency.known_responses == 2 and fast.latency.missing_responses == 1
    assert fast.latency.mean_ms == Decimal("200.00") == fast.latency.median_ms
    assert fast.latency.p95_ms == Decimal(300)
    assert fast.sample == "small" and fast.output_tokens == 30
    assert slow.latency.p95_ms == Decimal(2000)
    assert any("not ranked" in note for note in result.notes)


def test_percentile_uses_nearest_rank() -> None:
    rows = [response(f"r{i}", "m", i) for i in range(1, 101)]
    stats = compare_models(rows, []).models[0]
    assert stats.latency.p95_ms == Decimal(95)
    assert stats.latency.median_ms == Decimal("50.50")
    assert stats.sample == "adequate"


def test_unanswered_requests_need_a_transaction_and_no_matching_response() -> None:
    rows = [
        native("i1", "INPUT", "m", "t1"),
        native("o1", "RESPONSE", "m", "t1"),
        native("i2", "INPUT", "m", "t2"),
        native("i3", "INPUT", "m", None),
        native("i4", "INPUT", "other", "t9"),
    ]
    assert unanswered_by_model(rows) == {"m": 1, "other": 1}
    result = compare_models([response("e1", "m", 5, "0.01")], rows)
    by_model = {row.model_id: row for row in result.models}
    assert by_model["m"].unanswered_share == Decimal("0.500000")
    assert by_model["other"].responses == 0 and by_model["other"].latency.mean_ms is None
    assert by_model["other"].unanswered_share == Decimal("1.000000")


def test_database_events_are_ignored_and_empty_input_is_empty() -> None:
    assert compare_models([price_event(event(), controls())], []).models == []
