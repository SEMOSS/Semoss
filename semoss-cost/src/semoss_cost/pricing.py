from decimal import Decimal
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, Field, StringConstraints, model_validator

from semoss_cost.models import Identifier, Model, Text
from semoss_cost.usage import (
    PricingReference,
    Rate,
    UsageEstimate,
    UsageEvent,
    UsageInput,
    estimate,
    token_cost,
)


class PricingUnavailable(Exception):
    pass


class CloudHosting(Model):
    provider: Literal["aws", "azure", "gcp"]
    scope_id: Text
    region: Text
    billing_export: Text | None = None


class LocalHosting(Model):
    provider: Literal["local"]
    location: Text
    cpu_cores: Annotated[int, Field(ge=1, strict=True)]
    memory_gib: Annotated[int, Field(ge=1, strict=True)]
    gpu_count: Annotated[int, Field(ge=0, strict=True)]
    monthly_operating_cost: Rate
    monthly_hardware_amortization: Rate


class ModelRate(Model):
    model: Text
    input_per_million: Rate
    output_per_million: Rate


class PricingProfile(Model):
    name: Text
    connection_id: Identifier
    currency: Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")]
    hosting: Annotated[CloudHosting | LocalHosting, Field(discriminator="provider")]
    model_rates: list[ModelRate] = Field(min_length=1, max_length=50)
    change_note: Text

    @model_validator(mode="after")
    def unique_models(self) -> Self:
        if len({rate.model for rate in self.model_rates}) != len(self.model_rates):
            raise ValueError("Duplicate model names in pricing profile")
        return self


class StoredPricingProfile(Model):
    id: Identifier
    version: int
    saved_at: AwareDatetime
    definition: PricingProfile
    connection_status: Literal["configuration_only"] = "configuration_only"


class PricedUsage(UsageInput):
    profile_id: Identifier
    profile_version: Annotated[int, Field(ge=1, strict=True)] | None = None


class PricingPreview(Model):
    currency: str
    input_tokens: int = 1000
    output_tokens: int = 200
    monthly_infrastructure_budget: Decimal | None
    sample_estimates: dict[str, Decimal] = Field(default_factory=dict)


def preview_pricing(definition: PricingProfile) -> PricingPreview:
    hosting = definition.hosting
    result = PricingPreview(
        currency=definition.currency,
        monthly_infrastructure_budget=(
            hosting.monthly_operating_cost + hosting.monthly_hardware_amortization
            if isinstance(hosting, LocalHosting)
            else None
        ),
    )
    result.sample_estimates = {
        rate.model: token_cost(
            result.input_tokens,
            result.output_tokens,
            rate.input_per_million,
            rate.output_per_million,
        )
        for rate in definition.model_rates
    }
    return result


def price_usage(request: PricedUsage, profile: StoredPricingProfile) -> UsageEstimate:
    definition = profile.definition
    if request.connection_id != definition.connection_id:
        raise PricingUnavailable("Pricing profile belongs to a different connection")
    rate = next((rate for rate in definition.model_rates if rate.model == request.model), None)
    if rate is None:
        raise PricingUnavailable("No configured rate for this model; configure an explicit rate")
    event = UsageEvent(
        **request.model_dump(exclude={"profile_id", "profile_version"}),
        input_rate_per_million=rate.input_per_million,
        output_rate_per_million=rate.output_per_million,
        currency=definition.currency,
    )
    result = estimate(event)
    result.price_basis = "managed_profile"
    result.pricing_reference = PricingReference(profile_id=profile.id, version=profile.version)
    return result
