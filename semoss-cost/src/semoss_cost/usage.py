from datetime import UTC, date
from decimal import ROUND_HALF_UP, Decimal, localcontext
from typing import Annotated, Literal

from pydantic import AwareDatetime, BeforeValidator, Field, StringConstraints

from semoss_cost.models import (
    BillingRecord,
    Identifier,
    Model,
    Money,
    StoredDeployment,
    Tags,
    Text,
    require_decimal_string,
)
from semoss_cost.selection import select_records

Rate = Annotated[
    Money,
    BeforeValidator(require_decimal_string),
    Field(ge=0, le=1_000_000),
]
Tokens = Annotated[int, Field(ge=0, le=1_000_000_000, strict=True)]
Activity = Literal["development", "application_use"]


class UsageAttribution(Model):
    actor_id: Identifier
    application_id: Identifier
    application_owner_id: Identifier
    activity: Activity


class UsageInput(Model):
    event_id: Text
    connection_id: Identifier
    occurred_at: AwareDatetime
    model: Text
    input_tokens: Tokens
    output_tokens: Tokens
    resource_id: Text | None = None
    tags: Tags = Field(default_factory=dict)
    attribution: UsageAttribution | None = None


class UsageEvent(UsageInput):
    input_rate_per_million: Rate
    output_rate_per_million: Rate
    currency: Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")]


class PricingReference(Model):
    profile_id: Identifier
    version: int


class UsageEstimate(Model):
    event: UsageEvent
    estimated_cost: Decimal
    cost_basis: Literal["usage_estimate"] = "usage_estimate"
    price_basis: Literal["caller_supplied", "managed_profile"] = "caller_supplied"
    pricing_reference: PricingReference | None = None
    synthetic: bool = True


class UsageSummary(Model):
    deployment_id: str
    start: date
    end: date
    cost_basis: Literal["usage_estimate"] = "usage_estimate"
    price_basis: Literal["caller_supplied", "managed_profile", "mixed"] = "caller_supplied"
    synthetic: bool = True
    event_count: int
    excluded_event_count: int
    currency_totals: dict[str, Decimal]
    recent_events: list[UsageEstimate]


def token_cost(
    input_tokens: int, output_tokens: int, input_rate: Decimal, output_rate: Decimal
) -> Decimal:
    with localcontext() as context:
        context.prec = 50
        amount = (input_tokens * input_rate + output_tokens * output_rate) / 1_000_000
        return amount.quantize(Decimal(".000001"), rounding=ROUND_HALF_UP)


def estimate(event: UsageEvent) -> UsageEstimate:
    return UsageEstimate(
        event=event,
        estimated_cost=token_cost(
            event.input_tokens,
            event.output_tokens,
            event.input_rate_per_million,
            event.output_rate_per_million,
        ),
    )


def summarize_usage(
    deployment: StoredDeployment,
    events: list[UsageEstimate],
    start: date,
    end: date,
) -> UsageSummary:
    window = [
        item for item in events if start <= item.event.occurred_at.astimezone(UTC).date() < end
    ]
    records = [
        (
            item.event.connection_id,
            BillingRecord(
                record_id=item.event.event_id,
                billing_date=item.event.occurred_at.astimezone(UTC).date(),
                service=item.event.model,
                resource_id=item.event.resource_id,
                amount=item.estimated_cost,
                currency=item.event.currency,
                tags=item.event.tags,
            ),
        )
        for item in window
    ]
    selected = select_records(deployment.definition, records)
    included = [
        event
        for event, selection in zip(window, selected, strict=True)
        if selection.status != "excluded"
    ]
    totals: dict[str, Decimal] = {}
    with localcontext() as context:
        context.prec = 50
        for item in included:
            currency = item.event.currency
            totals[currency] = totals.get(currency, Decimal(0)) + item.estimated_cost
    return UsageSummary(
        deployment_id=deployment.id,
        start=start,
        end=end,
        event_count=len(included),
        excluded_event_count=len(window) - len(included),
        currency_totals=totals,
        price_basis=(
            "mixed"
            if len({item.price_basis for item in included}) > 1
            else included[0].price_basis
            if included
            else "caller_supplied"
        ),
        # Events arrive in insertion order. Reversing first makes the stable sort put the
        # most recently stored event first when several share one timestamp.
        recent_events=sorted(
            reversed(included), key=lambda item: item.event.occurred_at, reverse=True
        )[:20],
    )
