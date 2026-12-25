from datetime import UTC, date, datetime, tzinfo
from decimal import ROUND_DOWN, Decimal
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field

from semoss_cost.allocation import AllocationShare, prorate_monthly
from semoss_cost.budgets import (
    Driver,
    days_early,
    observe_budget,
    top_drivers,
)
from semoss_cost.costing import (
    Budget,
    Commitment,
    CostedEvent,
    CostSummary,
    Kind,
    ReviewDecision,
    Scope,
    StoredControls,
    stable_id,
    summarize_costs,
)
from semoss_cost.days import local_day
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow


class TimelinePoint(Model):
    day: date
    totals: CostSummary


class Optimization(Model):
    id: str
    category: Literal["pricing", "reliability", "attribution"]
    title: str
    resource_id: str
    kind: Kind
    count: int
    evidence: str
    next_step: str
    review: ReviewDecision | None = None
    savings_usd: None = None


class UsageOverview(Model):
    window: SyncWindow
    totals: CostSummary
    timeline: list[TimelinePoint]
    insights: list[Optimization]


# Where an application ID would come from differs by source, so the advice does too.
ATTRIBUTION_ACTION: dict[Kind, str] = {
    "model": (
        "Inspect source coverage. A model call has an application only when SEMOSS logged one: "
        "calls made outside an application, or logged by a SEMOSS build that does not record "
        "it, have none. Do not infer one."
    ),
    "database": (
        "Inspect source coverage. Database query tracking records no application ID, so none "
        "can be assigned; do not infer one."
    ),
}


def build_overview(
    rows: list[CostedEvent],
    window: SyncWindow,
    controls: StoredControls,
    permission: Scope | None,
    *,
    selection: Scope | None = None,
    zone: tzinfo = UTC,
) -> UsageOverview:
    days: dict[date, list[CostedEvent]] = {}
    resources: dict[tuple[str, Kind], list[CostedEvent]] = {}
    for row in rows:
        days.setdefault(local_day(row.event.occurred_at, zone), []).append(row)
        resources.setdefault((row.event.resource_id, row.event.kind), []).append(row)
    decisions = {review.id: review for review in controls.definition.reviews}
    insights = []
    for (resource, kind), items in sorted(resources.items()):
        summary = summarize_costs(items)
        findings: list[tuple[Literal["pricing", "reliability", "attribution"], int, str, str]] = [
            (
                "pricing",
                summary.unpriced_events,
                "Resolve unpriced activity",
                "Review the rate and required quantities. Rates apply when an operation is first "
                "imported; after saving a rate, use Price past usage again (Integrations) to "
                "apply it to operations already imported.",
            ),
            (
                "reliability",
                summary.failures,
                "Investigate failed queries",
                "Inspect the underlying workload before changing it. "
                "Failures do not prove avoidable spend.",
            ),
            (
                "attribution",
                summary.unassigned_applications,
                "Review application attribution",
                ATTRIBUTION_ACTION[kind],
            ),
        ]
        for category, count, title, action in findings:
            if not count:
                continue
            evidence_scope = [
                category,
                resource,
                kind,
                window.model_dump_json(),
                permission.key if permission is not None else "shared",
            ]
            if selection is not None and selection.kind != "deployment":
                evidence_scope.append(selection.key)
            identifier = stable_id(*evidence_scope)
            insights.append(
                Optimization(
                    id=identifier,
                    category=category,
                    title=title,
                    resource_id=resource,
                    kind=kind,
                    count=count,
                    evidence=f"{count} of {len(items)} authorized operations "
                    "in the selected window.",
                    next_step=action,
                    review=decisions.get(identifier),
                )
            )
    return UsageOverview(
        window=window,
        totals=summarize_costs(rows),
        timeline=[
            TimelinePoint(day=day, totals=summarize_costs(days[day])) for day in sorted(days)
        ],
        insights=insights,
    )


class CommitmentSummary(Model):
    declaration: Commitment
    period_usd: Decimal
    state: Literal["upcoming", "active", "ended"]
    savings_usd: None = None


def commitment_summary(
    commitment: Commitment,
    window: SyncWindow,
    today: date,
) -> CommitmentSummary:
    return CommitmentSummary(
        declaration=commitment,
        period_usd=prorate_monthly(
            commitment.monthly_usd,
            max(window.start, commitment.start),
            min(window.end, commitment.end),
        ),
        state="upcoming"
        if today < commitment.start
        else "ended"
        if today >= commitment.end
        else "active",
    )


class BudgetProgress(Model):
    id: str
    name: str
    scope: Scope
    window: SyncWindow
    basis: str
    limit_usd: Decimal
    known_usd: Decimal | None
    remaining_usd: Decimal | None
    used_percent: Decimal | None
    unknown_events: int
    state: str
    pace: Literal["over_budget", "will_run_out", "on_pace", "unknown"] = "unknown"
    projected_usd: Decimal | None = None
    runs_out_on: date | None = None
    days_early: int | None = None
    drivers: list[Driver] = Field(default_factory=list)


def summarize_budget(
    budget: Budget,
    rows: list[CostedEvent],
    shares: list[AllocationShare],
    *,
    now: datetime,
    zone: tzinfo = UTC,
) -> BudgetProgress:
    observation = observe_budget(budget, rows, shares, now=now, zone=zone)
    actual = observation.actual
    percentage = actual / budget.amount_usd * 100 if actual is not None else None
    state = (
        "not_started"
        if not observation.started
        else "over_budget"
        if percentage is not None and percentage >= 100
        else "incomplete"
        if observation.unknown
        else "unavailable"
        if percentage is None
        else "near_threshold"
        if percentage >= budget.threshold_percent
        else "below_threshold"
    )
    return BudgetProgress(
        id=budget.id,
        name=budget.name,
        scope=budget.scope,
        window=budget.window,
        basis=budget.basis,
        limit_usd=budget.amount_usd,
        known_usd=actual,
        remaining_usd=budget.amount_usd - actual if actual is not None else None,
        used_percent=percentage.quantize(Decimal("0.01"), rounding=ROUND_DOWN)
        if percentage is not None
        else None,
        unknown_events=observation.unknown,
        state=state,
        pace=(
            "over_budget"
            if percentage is not None and percentage >= 100
            else "will_run_out"
            if observation.exhausts_at is not None
            else "on_pace"
            if observation.projection is not None
            else "unknown"
        ),
        projected_usd=observation.projection,
        runs_out_on=local_day(observation.exhausts_at, zone) if observation.exhausts_at else None,
        days_early=(
            days_early(observation.exhausts_at, budget.window.end, zone)
            if observation.exhausts_at
            else None
        ),
        drivers=top_drivers(budget, rows, now=now, zone=zone),
    )


class GovernanceCheck(Model):
    id: str
    title: str
    state: Literal["configured", "development", "not_assessed"]
    evidence: str


def governance_checks(public_url: str, upstream_url: str) -> list[GovernanceCheck]:
    result = [
        GovernanceCheck(
            id=identifier,
            title=title,
            state="configured" if urlsplit(url).scheme == "https" else "development",
            evidence="HTTPS configured."
            if urlsplit(url).scheme == "https"
            else "Literal loopback HTTP is enabled for local development; "
            "not production transport.",
        )
        for identifier, title, url in [
            ("browser-transport", "Browser transport", public_url),
            ("upstream-transport", "SEMOSS transport", upstream_url),
        ]
    ]
    result.extend(
        [
            GovernanceCheck(
                id="native-rbac",
                title="Native identity and application access",
                state="configured",
                evidence="SEMOSS authorizes requests; personal items require exact identity "
                "and current application access.",
            ),
            GovernanceCheck(
                id="collection-boundary",
                title="Metadata collection boundary",
                state="configured",
                evidence="The collector excludes prompts, model responses, SQL text and passwords "
                "from the cost ledger.",
            ),
            GovernanceCheck(
                id="cloud-assessment",
                title="Cloud security and compliance",
                state="not_assessed",
                evidence="No cloud posture scanner or framework assessment is connected. "
                "No compliance score is claimed.",
            ),
        ]
    )
    return result
