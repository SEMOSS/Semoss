"""Compare what SEMOSS recorded for model calls with what the AWS account says Bedrock served.

Both sides are estimates of the same spend from different places: SEMOSS logs tokens and a
recorded cost for each call it makes, and CloudWatch counts the tokens Bedrock processed for
the whole account, priced here at on-demand list price. They should agree for models that are
only used through SEMOSS. A gap is a prompt to look, never proof of an error: Bedrock also
serves callers that are not SEMOSS, and SEMOSS can use providers that are not Bedrock.
"""

from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import UTC, date
from decimal import Decimal
from typing import Literal

from pydantic import Field

from semoss_cost.aws_prices import model_key_from_id, normalize_model
from semoss_cost.aws_usage import AwsDayLine, AwsSettings
from semoss_cost.models import Model
from semoss_cost.semoss_usage import UNKNOWN_MODEL, NativeUsageRow, SyncWindow, native_totals

Status = Literal["matched", "semoss_only", "bedrock_only"]
Verdict = Literal["agrees", "differs", "incomplete", "one_side_only"]
Check = Literal["agrees", "differs", "unknown"]
HUNDRED = Decimal(100)


class SemossSide(Model):
    engine_ids: list[str]
    response_rows: int
    input_tokens: int | None
    output_tokens: int | None
    recorded_usd: Decimal | None
    unpriced_response_rows: int
    missing_token_rows: int


class BedrockSide(Model):
    model_ids: list[str]
    input_tokens: Decimal | None
    output_tokens: Decimal | None
    estimate_usd: Decimal | None
    unpriced_lines: int


class Gap(Model):
    """Bedrock minus SEMOSS, with the percentage taken against SEMOSS."""

    amount: Decimal | None
    percent: Decimal | None
    check: Check


class ReconciliationRow(Model):
    day: date | None = None
    key: str
    label: str
    status: Status
    verdict: Verdict
    semoss: SemossSide | None
    bedrock: BedrockSide | None
    input_tokens: Gap | None = None
    output_tokens: Gap | None = None
    usd: Gap | None = None
    flags: list[str] = Field(default_factory=list)


class Reconciliation(Model):
    window: SyncWindow
    tolerance_percent: Decimal
    models: list[ReconciliationRow]
    days: list[ReconciliationRow]
    counts: dict[str, int]
    semoss_recorded_usd: Decimal | None
    bedrock_estimate_usd: Decimal | None
    notes: list[str]


def bedrock_key(model_id: str, settings: AwsSettings) -> str:
    """Comparable name for a Bedrock model ID, honouring an explicit price-list mapping."""
    wanted = settings.bedrock_models.get(model_id)
    return normalize_model(wanted) if wanted else model_key_from_id(model_id)


def engine_key(engine_id: str, names: Mapping[str, str], settings: AwsSettings) -> str:
    """Comparable name for a SEMOSS model engine: explicit mapping, then display name."""
    mapped = settings.bedrock_engines.get(engine_id)
    if mapped:
        return bedrock_key(mapped, settings)
    name = names.get(engine_id)
    return normalize_model(name) if name else model_key_from_id(engine_id)


def gap_between(semoss: Decimal | None, bedrock: Decimal | None, tolerance: Decimal) -> Gap:
    if semoss is None or bedrock is None:
        return Gap(amount=None, percent=None, check="unknown")
    amount = bedrock - semoss
    if semoss == 0:
        return Gap(amount=amount, percent=None, check="agrees" if amount == 0 else "differs")
    percent = amount / semoss * HUNDRED
    return Gap(
        amount=amount,
        percent=percent,
        check="agrees" if abs(percent) <= tolerance else "differs",
    )


def semoss_side(rows: list[NativeUsageRow], engines: set[str]) -> SemossSide:
    totals = native_totals(rows)
    return SemossSide(
        engine_ids=sorted(engines),
        response_rows=totals.response_rows,
        input_tokens=totals.input_tokens,
        output_tokens=totals.output_tokens,
        recorded_usd=totals.recorded_cost_usd,
        unpriced_response_rows=totals.unpriced_response_rows,
        missing_token_rows=totals.missing_input_token_rows + totals.missing_output_token_rows,
    )


def _bedrock_side(lines: list[AwsDayLine]) -> BedrockSide:
    def tokens(component: str) -> Decimal | None:
        found = [line.quantity for line in lines if line.component == component]
        return sum(found, Decimal(0)) if found else None

    priced = [line.amount_usd for line in lines if line.amount_usd is not None]
    return BedrockSide(
        model_ids=sorted({line.resource_id for line in lines}),
        input_tokens=tokens("input tokens"),
        output_tokens=tokens("output tokens"),
        estimate_usd=sum(priced, Decimal(0)) if priced else None,
        unpriced_lines=sum(line.amount_usd is None for line in lines),
    )


def _row(
    key: str,
    label: str,
    day: date | None,
    rows: list[NativeUsageRow],
    engines: set[str],
    lines: list[AwsDayLine],
    tolerance: Decimal,
    *,
    aws_stored: bool = True,
) -> ReconciliationRow:
    semoss = semoss_side(rows, engines) if rows else None
    bedrock = _bedrock_side(lines) if lines else None
    if semoss is None or bedrock is None:
        only = "SEMOSS" if bedrock is None else "Bedrock"
        other = (
            # With no AWS usage stored at all, the likely reason is that it was never synced,
            # not that this model has no match.
            "no AWS usage is stored for this window, so AWS usage may not have been synced yet"
            if bedrock is None and not aws_stored
            else "no CloudWatch usage for a matching Bedrock model; the model may use another "
            "provider, region or account, or it needs a mapping"
            if bedrock is None
            else "no SEMOSS calls matched; Bedrock was used outside SEMOSS or the SEMOSS model "
            "needs a mapping"
        )
        unmatched = (
            "SEMOSS logged these calls without a model, so they cannot be matched to Bedrock."
        )
        if semoss is not None and semoss.engine_ids == [UNKNOWN_MODEL]:
            # A mapping cannot help a row that has no model, so do not suggest one.
            lonely = [f"Only SEMOSS has usage: {unmatched}"]
        else:
            lonely = [f"Only {only} has usage: {other}."]
            if semoss is not None and UNKNOWN_MODEL in semoss.engine_ids:
                lonely.append(unmatched.replace("these calls", "some calls"))
        return ReconciliationRow(
            day=day,
            key=key,
            label=label,
            status="semoss_only" if bedrock is None else "bedrock_only",
            verdict="one_side_only",
            semoss=semoss,
            bedrock=bedrock,
            flags=lonely,
        )

    flags: list[str] = []
    input_gap = gap_between(
        None if semoss.input_tokens is None else Decimal(semoss.input_tokens),
        bedrock.input_tokens,
        tolerance,
    )
    output_gap = gap_between(
        None if semoss.output_tokens is None else Decimal(semoss.output_tokens),
        bedrock.output_tokens,
        tolerance,
    )
    if semoss.missing_token_rows:
        flags.append(
            f"SEMOSS did not record tokens for {semoss.missing_token_rows} calls, so token "
            "totals are partial."
        )
        input_gap = input_gap.model_copy(update={"check": "unknown"})
        output_gap = output_gap.model_copy(update={"check": "unknown"})
    usd_gap = gap_between(semoss.recorded_usd, bedrock.estimate_usd, tolerance)
    if semoss.unpriced_response_rows:
        flags.append(
            f"SEMOSS recorded no cost for {semoss.unpriced_response_rows} responses; its USD "
            "total is partial."
        )
        usd_gap = usd_gap.model_copy(update={"check": "unknown"})
    if bedrock.unpriced_lines:
        flags.append(
            f"{bedrock.unpriced_lines} Bedrock lines have no price (map the model); the "
            "estimate is partial."
        )
        usd_gap = usd_gap.model_copy(update={"check": "unknown"})
    checks = [input_gap.check, output_gap.check, usd_gap.check]
    verdict: Verdict = (
        "differs" if "differs" in checks else "incomplete" if "unknown" in checks else "agrees"
    )
    if verdict == "differs":
        flags.append(f"A difference above {tolerance:f}% needs a look: see the gaps.")
    return ReconciliationRow(
        day=day,
        key=key,
        label=label,
        status="matched",
        verdict=verdict,
        semoss=semoss,
        bedrock=bedrock,
        input_tokens=input_gap,
        output_tokens=output_gap,
        usd=usd_gap,
        flags=flags,
    )


def _label(
    key: str,
    engines: Iterable[str],
    names: Mapping[str, str],
    lines: Iterable[AwsDayLine],
) -> str:
    named = [line.resource_name for line in lines if line.resource_name]
    if named:
        return named[0]
    engine_names = sorted({names[engine] for engine in engines if engine in names})
    if engine_names:
        return " / ".join(engine_names)
    for line in lines:
        return line.resource_id
    return next(iter(sorted(engines)), key)


def reconcile(
    rows: list[NativeUsageRow],
    lines: list[AwsDayLine],
    *,
    window: SyncWindow,
    names: Mapping[str, str],
    settings: AwsSettings,
    tolerance_percent: Decimal = Decimal(5),
) -> Reconciliation:
    """Line SEMOSS model usage up against Bedrock token usage, per model and per day.

    ``rows`` and ``lines`` must already be limited to ``window``. Models are matched by
    normalized name unless ``settings`` maps a SEMOSS engine or Bedrock model explicitly.
    """
    semoss_by: dict[str, list[NativeUsageRow]] = defaultdict(list)
    semoss_by_day: dict[tuple[date, str], list[NativeUsageRow]] = defaultdict(list)
    engines: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        key = engine_key(row.model_id, names, settings)
        semoss_by[key].append(row)
        semoss_by_day[(row.occurred_at.astimezone(UTC).date(), key)].append(row)
        engines[key].add(row.model_id)

    bedrock_by: dict[str, list[AwsDayLine]] = defaultdict(list)
    bedrock_by_day: dict[tuple[date, str], list[AwsDayLine]] = defaultdict(list)
    for line in lines:
        if line.service != "bedrock":
            continue
        key = bedrock_key(line.resource_id, settings)
        bedrock_by[key].append(line)
        bedrock_by_day[(line.day, key)].append(line)

    aws_stored = bool(bedrock_by)
    models = [
        _row(
            key,
            _label(key, engines.get(key, set()), names, bedrock_by.get(key, [])),
            None,
            semoss_by.get(key, []),
            engines.get(key, set()),
            bedrock_by.get(key, []),
            tolerance_percent,
            aws_stored=aws_stored,
        )
        for key in sorted(set(semoss_by) | set(bedrock_by))
    ]
    days = [
        _row(
            key,
            _label(key, engines.get(key, set()), names, bedrock_by.get(key, [])),
            day,
            semoss_by_day.get((day, key), []),
            engines.get(key, set()),
            bedrock_by_day.get((day, key), []),
            tolerance_percent,
            aws_stored=aws_stored,
        )
        for day, key in sorted(set(semoss_by_day) | set(bedrock_by_day))
    ]
    order = {"differs": 0, "incomplete": 1, "one_side_only": 2, "agrees": 3}
    models.sort(key=lambda item: (order[item.verdict], item.label.lower()))

    counts = {verdict: sum(item.verdict == verdict for item in models) for verdict in order}
    recorded = native_totals(rows).recorded_cost_usd
    priced = [
        line.amount_usd
        for line in lines
        if line.service == "bedrock" and line.amount_usd is not None
    ]
    notes = [
        "Both sides are estimates, not invoices: SEMOSS shows the cost it recorded for each call "
        "and Bedrock shows CloudWatch token counts at on-demand list price.",
        "Bedrock counts every caller in the account and region. A model also used outside SEMOSS "
        "shows more Bedrock usage than SEMOSS; a SEMOSS model on another provider shows none.",
        "Bedrock input tokens exclude cache reads and writes, and cache, batch and long-context "
        "pricing are not estimated, so a model that uses prompt caching can legitimately differ.",
        "A gap is a prompt to look, not proof of an error. A missing value is unknown, not zero.",
    ]
    if not any(line.service == "bedrock" for line in lines):
        notes.insert(
            0,
            "No Bedrock usage is stored for these dates. Sync AWS usage first, and check that the "
            "regions include where Bedrock runs.",
        )
    return Reconciliation(
        window=window,
        tolerance_percent=tolerance_percent,
        models=models,
        days=days,
        counts=counts,
        semoss_recorded_usd=recorded,
        bedrock_estimate_usd=sum(priced, Decimal(0)) if priced else None,
        notes=notes,
    )
