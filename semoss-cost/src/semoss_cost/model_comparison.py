"""Side-by-side comparison of logged model usage: cost, latency and unanswered requests.

Everything here is descriptive metadata from SEMOSS usage logs. Models are not ranked,
quality is not measured, and "unanswered requests" are not proven failures: SEMOSS logs
a failed or still-running request as an input with no response, which is
indistinguishable here from either case.
"""

from decimal import Decimal, localcontext
from typing import Literal

from pydantic import Field

from semoss_cost.costing import CostedEvent
from semoss_cost.models import Model
from semoss_cost.semoss_usage import NativeUsageRow

MIN_RELIABLE_SAMPLE = 30


class LatencyStats(Model):
    known_responses: int
    missing_responses: int
    mean_ms: Decimal | None
    median_ms: Decimal | None
    p95_ms: Decimal | None


class ModelRow(Model):
    model_id: str
    responses: int
    recorded_usd: Decimal | None
    recorded_responses: int
    avg_recorded_usd: Decimal | None
    estimated_usd: Decimal | None
    estimated_responses: int
    avg_estimated_usd: Decimal | None
    unpriced_responses: int
    output_tokens: int | None
    latency: LatencyStats
    unanswered_requests: int
    unanswered_share: Decimal | None
    sample: Literal["adequate", "small"]


class ModelComparison(Model):
    models: list[ModelRow]
    notes: list[str]
    names: dict[str, str] = Field(default_factory=dict)


def _quantize(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.000001"))


def _average(total: Decimal | None, count: int) -> Decimal | None:
    if total is None or count == 0:
        return None
    with localcontext() as context:
        context.prec = 50
        return _quantize(total / count)


def _percentile(sorted_values: list[Decimal], fraction: Decimal) -> Decimal | None:
    if not sorted_values:
        return None
    rank = max(1, -(-int(fraction * 100) * len(sorted_values) // 100))  # nearest rank, ceil
    return sorted_values[rank - 1]


def latency_stats(events: list[CostedEvent]) -> LatencyStats:
    known = sorted(row.event.duration_ms for row in events if row.event.duration_ms is not None)
    middle = len(known) // 2
    median = (
        None
        if not known
        else known[middle]
        if len(known) % 2
        else (known[middle - 1] + known[middle]) / 2
    )
    with localcontext() as context:
        context.prec = 50
        mean = sum(known, Decimal(0)) / len(known) if known else None
    return LatencyStats(
        known_responses=len(known),
        missing_responses=len(events) - len(known),
        mean_ms=None if mean is None else mean.quantize(Decimal("0.01")),
        median_ms=None if median is None else median.quantize(Decimal("0.01")),
        p95_ms=_percentile(known, Decimal("0.95")),
    )


def _pairing(row: NativeUsageRow) -> tuple[str | None, ...]:
    return (
        row.transaction_id,
        row.model_id,
        row.user_id,
        row.user_type,
        row.application_id,
        row.room_id,
    )


def unanswered_by_model(rows: list[NativeUsageRow]) -> dict[str, int]:
    """Inputs with a transaction ID whose pairing key has no logged response."""
    answered = {_pairing(row) for row in rows if row.message_type == "RESPONSE"}
    counts: dict[str, int] = {}
    for row in rows:
        if (
            row.message_type == "INPUT"
            and row.transaction_id is not None
            and _pairing(row) not in answered
        ):
            counts[row.model_id] = counts.get(row.model_id, 0) + 1
    return counts


def compare_models(events: list[CostedEvent], native_rows: list[NativeUsageRow]) -> ModelComparison:
    grouped: dict[str, list[CostedEvent]] = {}
    for row in events:
        if row.event.kind == "model":
            grouped.setdefault(row.event.resource_id, []).append(row)
    unanswered = unanswered_by_model(native_rows)
    models = []
    for model_id in sorted(set(grouped) | set(unanswered)):
        items = grouped.get(model_id, [])
        recorded = [
            row.valuation.amount_usd
            for row in items
            if row.valuation.basis == "semoss_recorded_model_cost"
            and row.valuation.amount_usd is not None
        ]
        estimated = [
            row.valuation.amount_usd
            for row in items
            if row.valuation.basis == "usage_estimate" and row.valuation.amount_usd is not None
        ]
        outputs = [row.event.output_tokens for row in items if row.event.output_tokens is not None]
        recorded_total = sum(recorded, Decimal(0)) if recorded else None
        estimated_total = sum(estimated, Decimal(0)) if estimated else None
        attempts = len(items) + unanswered.get(model_id, 0)
        models.append(
            ModelRow(
                model_id=model_id,
                responses=len(items),
                recorded_usd=recorded_total,
                recorded_responses=len(recorded),
                avg_recorded_usd=_average(recorded_total, len(recorded)),
                estimated_usd=estimated_total,
                estimated_responses=len(estimated),
                avg_estimated_usd=_average(estimated_total, len(estimated)),
                unpriced_responses=sum(row.valuation.amount_usd is None for row in items),
                output_tokens=sum(outputs) if outputs else None,
                latency=latency_stats(items),
                unanswered_requests=unanswered.get(model_id, 0),
                unanswered_share=(
                    None
                    if not attempts
                    else _quantize(Decimal(unanswered.get(model_id, 0)) / attempts)
                ),
                sample="adequate" if len(items) >= MIN_RELIABLE_SAMPLE else "small",
            )
        )
    return ModelComparison(
        models=models,
        notes=[
            "Descriptive metadata only: models are not ranked and output quality is not measured.",
            "Recorded and estimated amounts stay separate; averages use only responses "
            "with a known amount of that basis, so models with unpriced responses are "
            "not directly comparable on cost.",
            "Latency covers responses with a logged value; percentiles use nearest rank.",
            "Unanswered requests are inputs with no matching response. They may be failures "
            "or requests still running; they are not proven failures or lost spend.",
            f"Models with fewer than {MIN_RELIABLE_SAMPLE} responses are marked small-sample.",
            "Request and response pairing needs a transaction ID; unpaired inputs are not counted.",
            "Model usage differs by application and task, so differences are not like-for-like.",
        ],
    )
