from datetime import date
from decimal import Decimal
from typing import Literal

from pydantic import Field

from semoss_cost.models import Identifier, Model, StoredDeployment
from semoss_cost.semoss_usage import SemossIdentity
from semoss_cost.usage import Activity, UsageEstimate, UsageSummary, summarize_usage


class PersonalAccess(Model):
    person_id: Identifier
    deployment_ids: list[Identifier] = Field(max_length=100)
    owned_application_ids: list[Identifier] = Field(default_factory=list, max_length=1000)
    semoss_identities: dict[Identifier, SemossIdentity] = Field(
        default_factory=dict, max_length=100
    )


class UsageRollup(Model):
    event_count: int
    currency_totals: dict[str, Decimal]


class PersonalUsageReport(Model):
    person_id: str
    deployment_id: str
    manifest_version: int
    cost_basis: Literal["usage_estimate"] = "usage_estimate"
    synthetic: bool = True
    my_usage: UsageSummary
    by_activity: dict[Activity, UsageRollup]
    owned_applications: dict[str, UsageRollup]
    accounting_note: str = (
        "Personal usage and owned-application totals are overlapping views, not additive charges. "
        "Unattributed events and shared infrastructure are not assigned to a person."
    )


def personal_usage(
    access: PersonalAccess,
    deployment: StoredDeployment,
    events: list[UsageEstimate],
    start: date,
    end: date,
) -> PersonalUsageReport:
    own = [
        item
        for item in events
        if item.event.attribution is not None
        and item.event.attribution.actor_id == access.person_id
    ]

    def rollup(items: list[UsageEstimate]) -> UsageRollup:
        summary = summarize_usage(deployment, items, start, end)
        return UsageRollup(event_count=summary.event_count, currency_totals=summary.currency_totals)

    activities: tuple[Activity, ...] = ("development", "application_use")
    return PersonalUsageReport(
        person_id=access.person_id,
        deployment_id=deployment.id,
        manifest_version=deployment.version,
        my_usage=summarize_usage(deployment, own, start, end),
        by_activity={
            activity: rollup(
                [
                    item
                    for item in own
                    if item.event.attribution is not None
                    and item.event.attribution.activity == activity
                ]
            )
            for activity in activities
        },
        owned_applications={
            application_id: rollup(
                [
                    item
                    for item in events
                    if item.event.attribution is not None
                    and item.event.attribution.application_id == application_id
                ]
            )
            for application_id in access.owned_application_ids
        },
    )
