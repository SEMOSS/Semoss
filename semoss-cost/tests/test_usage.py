from decimal import Decimal

import pytest
from pydantic import ValidationError

from semoss_cost.usage import UsageEvent, estimate


def event(**overrides: object) -> UsageEvent:
    return UsageEvent.model_validate(
        {
            "event_id": "request-1",
            "connection_id": "local",
            "occurred_at": "2026-12-15T12:00:00Z",
            "model": "synthetic-model",
            "input_tokens": 1000,
            "output_tokens": 200,
            "input_rate_per_million": "3.00",
            "output_rate_per_million": "15.00",
            "currency": "USD",
            "tags": {"application": "semoss"},
            **overrides,
        }
    )


def test_estimate_uses_explicit_rate_snapshot() -> None:
    result = estimate(event())
    assert result.estimated_cost == Decimal("0.006000")
    assert result.event.input_rate_per_million == Decimal("3")
    assert result.cost_basis == "usage_estimate"


def test_estimate_rounds_half_up_to_a_micro_unit() -> None:
    result = estimate(
        event(
            input_tokens=1,
            output_tokens=0,
            input_rate_per_million="0.50",
        )
    )
    assert result.estimated_cost == Decimal("0.000001")


@pytest.mark.parametrize(
    "overrides",
    [
        {"input_tokens": -1},
        {"input_tokens": 1.5},
        {"input_tokens": True},
        {"input_rate_per_million": "-1"},
        {"output_rate_per_million": 1.2},
        {"input_rate_per_million": "NaN"},
        {"occurred_at": "2026-12-15T12:00:00"},
        {"cache_tokens": 100},
    ],
)
def test_estimate_rejects_invalid_or_unsupported_usage(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        event(**overrides)


@pytest.mark.parametrize(
    "attribution",
    [
        {"actor_id": "alice"},
        {
            "actor_id": "alice",
            "application_id": "playground",
            "application_owner_id": "alice",
            "activity": "unknown",
        },
    ],
)
def test_partial_or_unknown_attribution_is_rejected(attribution: dict[str, str]) -> None:
    with pytest.raises(ValidationError):
        event(attribution=attribution)
