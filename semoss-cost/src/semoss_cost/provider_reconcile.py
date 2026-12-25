"""Compare what SEMOSS recorded for model calls with what a provider's own report says it served.

SEMOSS logs the tokens and a recorded cost for every call it makes. OpenAI and Anthropic each
report, for the whole organization, the tokens they processed and (Anthropic only, per model) the
dollars they charged. The two should agree for models used only through SEMOSS. A gap is a prompt
to look, never proof of an error: the provider also serves callers that are not SEMOSS, and SEMOSS
can use providers other than this one, so one provider is compared at a time.
"""

import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import UTC, date
from decimal import Decimal
from typing import Literal

from pydantic import Field

from semoss_cost.bedrock_reconcile import Gap, SemossSide, Verdict, gap_between, semoss_side
from semoss_cost.models import Model
from semoss_cost.provider_usage import LABELS, Provider, ProviderLine, ProviderSettings
from semoss_cost.semoss_usage import UNKNOWN_MODEL, NativeUsageRow, SyncWindow, native_totals

Status = Literal["matched", "semoss_only", "provider_only"]


def model_key(name: str) -> str:
    """Comparable form of a model name: no date or 'latest' suffix, letters and digits only."""
    base = name.lower().split("/")[-1]
    base = re.sub(r"-(?:latest|\d{8}|\d{4}-\d{2}-\d{2})$", "", base)
    return re.sub(r"[^a-z0-9]", "", base)


def engine_key(engine_id: str, names: Mapping[str, str], settings: ProviderSettings) -> str:
    """Comparable name for a SEMOSS engine: explicit mapping, then its display name."""
    mapped = settings.models.get(engine_id)
    if mapped:
        return model_key(mapped)
    name = names.get(engine_id)
    return model_key(name) if name else model_key(engine_id)


class ProviderSide(Model):
    model_names: list[str]
    requests: int | None
    input_tokens: int | None
    output_tokens: int | None
    cached_input_tokens: int | None
    # The provider's dollars for the model; None when its report does not name a model.
    reported_usd: Decimal | None


class ProviderRow(Model):
    day: date | None = None
    key: str
    label: str
    status: Status
    verdict: Verdict
    semoss: SemossSide | None
    provider: ProviderSide | None
    input_tokens: Gap | None = None
    output_tokens: Gap | None = None
    usd: Gap | None = None
    flags: list[str] = Field(default_factory=list)


class ProviderReconciliation(Model):
    provider: Provider
    window: SyncWindow
    tolerance_percent: Decimal
    models: list[ProviderRow]
    days: list[ProviderRow]
    counts: dict[str, int]
    semoss_recorded_usd: Decimal | None
    # Everything the provider charged, and the part its report does not tie to a model.
    provider_reported_usd: Decimal | None
    unattributed_usd: Decimal | None
    notes: list[str]


def _sum(values: Iterable[int | None]) -> int | None:
    found = [value for value in values if value is not None]
    return sum(found) if found else None


def _side(lines: list[ProviderLine], by_model_dollars: bool) -> ProviderSide:
    tokens = [line for line in lines if line.kind == "tokens"]
    costs = [
        line.amount_usd for line in lines if line.kind == "cost" and line.amount_usd is not None
    ]
    return ProviderSide(
        model_names=sorted({line.model for line in lines if line.model}),
        requests=_sum(line.requests for line in tokens),
        input_tokens=_sum(line.input_tokens for line in tokens),
        output_tokens=_sum(line.output_tokens for line in tokens),
        cached_input_tokens=_sum(line.cached_input_tokens for line in tokens),
        reported_usd=sum(costs, Decimal(0)) if by_model_dollars and costs else None,
    )


def _row(
    key: str,
    label: str,
    day: date | None,
    rows: list[NativeUsageRow],
    engines: set[str],
    lines: list[ProviderLine],
    provider: Provider,
    tolerance: Decimal,
) -> ProviderRow:
    name = LABELS[provider]
    by_model_dollars = provider == "anthropic"
    semoss = semoss_side(rows, engines) if rows else None
    side = _side(lines, by_model_dollars) if lines else None
    if semoss is None or side is None:
        if semoss is not None and semoss.engine_ids == [UNKNOWN_MODEL]:
            lonely = ["Only SEMOSS has usage: SEMOSS logged these calls without a model."]
        elif side is None:
            lonely = [
                f"Only SEMOSS has usage: no {name} usage for a matching model; the model may use "
                "another provider, or it needs a mapping."
            ]
        else:
            lonely = [
                f"Only {name} has usage: no SEMOSS calls matched; it was used outside SEMOSS or "
                "the SEMOSS model needs a mapping."
            ]
        return ProviderRow(
            day=day,
            key=key,
            label=label,
            status="semoss_only" if side is None else "provider_only",
            verdict="one_side_only",
            semoss=semoss,
            provider=side,
            flags=lonely,
        )
    flags: list[str] = []
    input_gap = gap_between(
        None if semoss.input_tokens is None else Decimal(semoss.input_tokens),
        None if side.input_tokens is None else Decimal(side.input_tokens),
        tolerance,
    )
    output_gap = gap_between(
        None if semoss.output_tokens is None else Decimal(semoss.output_tokens),
        None if side.output_tokens is None else Decimal(side.output_tokens),
        tolerance,
    )
    if semoss.missing_token_rows:
        flags.append(
            f"SEMOSS did not record tokens for {semoss.missing_token_rows} calls, so token "
            "totals are partial."
        )
        input_gap = input_gap.model_copy(update={"check": "unknown"})
        output_gap = output_gap.model_copy(update={"check": "unknown"})
    checks = [input_gap.check, output_gap.check]
    usd_gap: Gap | None = None
    if by_model_dollars:
        usd_gap = gap_between(semoss.recorded_usd, side.reported_usd, tolerance)
        if semoss.unpriced_response_rows:
            flags.append(
                f"SEMOSS recorded no cost for {semoss.unpriced_response_rows} responses; its "
                "USD total is partial."
            )
            usd_gap = usd_gap.model_copy(update={"check": "unknown"})
        if side.reported_usd is None:
            flags.append(
                f"{name} has reported no cost for this model yet: cost data is daily and the most "
                "recent day can be incomplete."
            )
        checks.append(usd_gap.check)
    verdict: Verdict = (
        "differs" if "differs" in checks else "incomplete" if "unknown" in checks else "agrees"
    )
    if verdict == "differs":
        flags.append(f"A difference above {tolerance:f}% needs a look: see the gaps.")
    return ProviderRow(
        day=day,
        key=key,
        label=label,
        status="matched",
        verdict=verdict,
        semoss=semoss,
        provider=side,
        input_tokens=input_gap,
        output_tokens=output_gap,
        usd=usd_gap,
        flags=flags,
    )


def _label(
    key: str, engines: Iterable[str], names: Mapping[str, str], lines: list[ProviderLine]
) -> str:
    for line in lines:
        if line.model:
            return line.model
    engine_names = sorted({names[engine] for engine in engines if engine in names})
    if engine_names:
        return " / ".join(engine_names)
    return next(iter(sorted(engines)), key)


def reconcile_provider(
    provider: Provider,
    rows: list[NativeUsageRow],
    lines: list[ProviderLine],
    *,
    window: SyncWindow,
    names: Mapping[str, str],
    settings: ProviderSettings,
    tolerance_percent: Decimal = Decimal(5),
) -> ProviderReconciliation:
    """Line SEMOSS model usage up against one provider's report, per model and per day.

    ``rows`` and ``lines`` must already be limited to ``window``, and ``lines`` to ``provider``.
    Models are matched by normalized name unless ``settings`` maps a SEMOSS engine explicitly.
    """
    name = LABELS[provider]
    semoss_by: dict[str, list[NativeUsageRow]] = defaultdict(list)
    semoss_by_day: dict[tuple[date, str], list[NativeUsageRow]] = defaultdict(list)
    engines: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        key = engine_key(row.model_id, names, settings)
        semoss_by[key].append(row)
        semoss_by_day[(row.occurred_at.astimezone(UTC).date(), key)].append(row)
        engines[key].add(row.model_id)

    provider_by: dict[str, list[ProviderLine]] = defaultdict(list)
    provider_by_day: dict[tuple[date, str], list[ProviderLine]] = defaultdict(list)
    for line in lines:
        if not line.model:
            continue  # costs the report does not tie to a model are totalled, not compared
        key = model_key(line.model)
        provider_by[key].append(line)
        provider_by_day[(line.day, key)].append(line)

    def build(
        day: date | None, key: str, rows_: list[NativeUsageRow], found: list[ProviderLine]
    ) -> ProviderRow:
        return _row(
            key,
            _label(key, engines.get(key, set()), names, found),
            day,
            rows_,
            engines.get(key, set()),
            found,
            provider,
            tolerance_percent,
        )

    models = [
        build(None, key, semoss_by.get(key, []), provider_by.get(key, []))
        for key in sorted(set(semoss_by) | set(provider_by))
    ]
    days = [
        build(day, key, semoss_by_day.get((day, key), []), provider_by_day.get((day, key), []))
        for day, key in sorted(set(semoss_by_day) | set(provider_by_day))
    ]
    order = {"differs": 0, "incomplete": 1, "one_side_only": 2, "agrees": 3}
    models.sort(key=lambda item: (order[item.verdict], item.label.lower()))
    counts = {verdict: sum(item.verdict == verdict for item in models) for verdict in order}
    reported = [
        line.amount_usd for line in lines if line.kind == "cost" and line.amount_usd is not None
    ]
    loose = [line.amount_usd for line in lines if line.kind == "cost" and not line.model]
    notes = [
        f"SEMOSS shows the cost it recorded for each call. {name} shows its own usage report, "
        "which counts every caller of the organization's keys. Neither is an invoice.",
        f"A model also used outside SEMOSS shows more {name} usage than SEMOSS, and a SEMOSS model "
        f"on another provider shows none, so compare one provider at a time.",
        "A gap is a prompt to look, not proof of an error. A missing value is unknown, not zero.",
    ]
    if provider == "openai":
        notes.append(
            "OpenAI's input tokens include cached tokens. If SEMOSS records cached tokens "
            "separately, a gap in input tokens can be only that. OpenAI reports dollars per "
            "line item rather than per model, so only tokens are compared per model."
        )
    else:
        notes.append(
            "Anthropic's input tokens here are the uncached ones; cache reads and writes are "
            "reported separately and SEMOSS records them separately too. Priority Tier is not "
            "in the cost report."
        )
    if not lines:
        notes.insert(
            0,
            f"No {name} usage is stored for these dates. Sync {name} usage first, with a key "
            "that can see the projects or workspaces SEMOSS uses.",
        )
    return ProviderReconciliation(
        provider=provider,
        window=window,
        tolerance_percent=tolerance_percent,
        models=models,
        days=days,
        counts=counts,
        semoss_recorded_usd=native_totals(rows).recorded_cost_usd,
        provider_reported_usd=sum(reported, Decimal(0)) if reported else None,
        unattributed_usd=sum((x for x in loose if x is not None), Decimal(0)) if loose else None,
        notes=notes,
    )
