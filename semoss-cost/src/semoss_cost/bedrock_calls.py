"""Match SEMOSS model calls with Bedrock's own model-invocation log, one call at a time.

CloudWatch metrics only say how many tokens a model served for the whole account. When the
account also logs model invocations to CloudWatch Logs, each Bedrock call has its own record:
time, request id, model, caller role and token counts. This module reads just those fields
(never the prompt or reply text, which the same records may hold), and pairs them with the
calls SEMOSS logged.

SEMOSS does not store Bedrock's request id, so a pairing is a close match, never a join on
the id: the same model, the same input and output tokens and times within a few seconds. Calls
that pair on model and time but not on tokens are shown as differing, not dropped.
"""

import re
import time
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

from pydantic import AwareDatetime, Field

from semoss_cost.aws_usage import AwsSettings, Session, default_session
from semoss_cost.bedrock_reconcile import bedrock_key, engine_key
from semoss_cost.cloud import days_in
from semoss_cost.costing import CostEvent
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

QUERY_LIMIT = 10_000  # most records one Logs Insights query returns
PAD = timedelta(minutes=5)  # read a little past each end so calls near an edge can still pair
MAX_TOLERANCE_SECONDS = int(PAD.total_seconds())
MAX_SHOWN = 200
Status = Literal[
    "matched", "tokens_differ", "tokens_unknown", "semoss_only", "bedrock_only", "bedrock_failed"
]
PROBLEM_FIRST: dict[str, int] = {
    "tokens_differ": 0,
    "bedrock_failed": 1,
    "bedrock_only": 2,
    "semoss_only": 3,
    "tokens_unknown": 4,
    "matched": 5,
}


class InvocationLogError(Exception):
    """The invocation log could not be read. The message is safe to show: no ARNs or ids."""


class BedrockCall(Model):
    request_id: str = Field(max_length=200)
    occurred_at: AwareDatetime
    model_id: str = Field(max_length=500)
    # Bedrock's inputTokenCount leaves out tokens read from or written to the prompt cache;
    # those have their own counts.
    input_tokens: int | None = None
    output_tokens: int | None = None
    cache_read_tokens: int | None = None
    cache_write_tokens: int | None = None
    region: str | None = None
    caller: str | None = None  # role name only, never the account id
    error_code: str | None = None

    @property
    def cache_tokens(self) -> int:
        return (self.cache_read_tokens or 0) + (self.cache_write_tokens or 0)

    @property
    def total_input_tokens(self) -> int | None:
        """Input including cached tokens: what a system that counts them as input reports."""
        return None if self.input_tokens is None else self.input_tokens + self.cache_tokens


class InvocationFetch(Model):
    calls: list[BedrockCall]
    truncated_days: list[date]
    skipped_records: int


class CallRow(Model):
    status: Status
    occurred_at: AwareDatetime
    label: str
    semoss_input_tokens: int | None = None
    semoss_output_tokens: int | None = None
    bedrock_input_tokens: int | None = None
    bedrock_output_tokens: int | None = None
    # Cached tokens Bedrock logged for the call, shown beside its input tokens. When
    # cache_counted_as_input is true, bedrock_input_tokens already includes them.
    bedrock_cache_tokens: int | None = None
    cache_counted_as_input: bool = False
    seconds_apart: float | None = None
    request_id: str | None = None
    region: str | None = None
    caller: str | None = None
    error_code: str | None = None


class CallComparison(Model):
    window: SyncWindow
    tolerance_seconds: int
    caller_filter: bool
    counts: dict[str, int]
    semoss_calls: int
    bedrock_calls: int
    truncated_days: list[date]
    skipped_records: int
    calls_total: int
    calls: list[CallRow]
    notes: list[str]


def caller_name(arn: str | None) -> str | None:
    """The role or user name from a caller ARN, without the account id."""
    if not arn:
        return None
    parts = arn.split("/")
    if ":assumed-role" in parts[0] and len(parts) >= 2:
        return parts[1] or None
    return parts[-1] or None


def _count(value: object) -> int | None:
    try:
        return int(str(value))
    except ValueError:
        return None


def _moment(value: object) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value).replace(" ", "T").replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def parse_record(row: Sequence[Mapping[str, Any]]) -> BedrockCall | None:
    values = {
        item["field"]: item["value"]
        for item in row
        if isinstance(item.get("field"), str) and isinstance(item.get("value"), str)
    }
    when = _moment(values.get("@timestamp"))
    request_id = values.get("requestId")
    model_id = values.get("modelId")
    if when is None or not request_id or not model_id:
        return None
    return BedrockCall(
        request_id=request_id[:200],
        occurred_at=when,
        model_id=model_id[:500],
        input_tokens=_count(values.get("inputTokens")),
        output_tokens=_count(values.get("outputTokens")),
        cache_read_tokens=_count(values.get("cacheReadTokens")),
        cache_write_tokens=_count(values.get("cacheWriteTokens")),
        region=values.get("region") or None,
        caller=caller_name(values.get("callerArn")),
        error_code=(values.get("errorCode") or None),
    )


class InvocationLogReader:
    """Reads Bedrock invocation records with CloudWatch Logs Insights, a few fields at a time."""

    def __init__(
        self,
        settings: AwsSettings,
        session: Session | None = None,
        *,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        timeout_seconds: float = 120,
    ) -> None:
        self.settings = settings
        self.session = session
        self.sleep = sleep
        self.monotonic = monotonic
        self.timeout_seconds = timeout_seconds

    def query(self) -> str:
        # Only these fields are selected, so prompt and reply text never leave CloudWatch.
        caller = (
            f' | filter identity.arn like "{self.settings.bedrock_caller}"'
            if self.settings.bedrock_caller
            else ""
        )
        return (
            "fields @timestamp, requestId, modelId, region, identity.arn as callerArn, "
            "input.inputTokenCount as inputTokens, output.outputTokenCount as outputTokens, "
            "input.cacheReadInputTokenCount as cacheReadTokens, "
            "input.cacheWriteInputTokenCount as cacheWriteTokens, "
            f"errorCode{caller} | sort @timestamp asc | limit {QUERY_LIMIT}"
        )

    def read(self, window: SyncWindow) -> InvocationFetch:
        group = self.settings.bedrock_log_group
        if not group:
            raise InvocationLogError("No Bedrock invocation log group is configured.")
        region = self.settings.bedrock_log_region or (
            self.settings.regions[0] if self.settings.regions else None
        )
        logs = self._client(region)
        calls: dict[str, BedrockCall] = {}
        truncated: list[date] = []
        skipped = 0
        for day in days_in(window):
            start = datetime.combine(day, datetime.min.time(), tzinfo=UTC) - PAD
            end = start + timedelta(days=1) + 2 * PAD - timedelta(seconds=1)
            records = self._run(logs, group, start, end)
            if len(records) >= QUERY_LIMIT:
                truncated.append(day)
            for record in records:
                call = parse_record(record)
                if call is None:
                    skipped += 1
                else:
                    calls.setdefault(call.request_id, call)
        return InvocationFetch(
            calls=sorted(calls.values(), key=lambda item: item.occurred_at),
            truncated_days=truncated,
            skipped_records=skipped,
        )

    def _client(self, region: str | None) -> Any:
        """The CloudWatch Logs client, or a message an operator can act on."""
        try:
            if self.session is None:
                self.session = default_session()
            return self.session.client("logs", region_name=region)
        except RuntimeError:
            raise InvocationLogError(
                "Reading the invocation log needs the AWS client library (boto3), which is not "
                "installed. Install the add-on with its aws extra: uv sync --extra aws."
            ) from None
        except Exception as exc:
            # Usually a missing region; the class name is safe to show, the message may not be.
            raise InvocationLogError(
                f"Could not start the AWS client for CloudWatch Logs ({type(exc).__name__}). "
                "Set SEMOSS_COST_AWS_BEDROCK_LOG_REGION or the AWS region for this process."
            ) from None

    def _run(
        self, logs: Any, group: str, start: datetime, end: datetime
    ) -> list[list[dict[str, Any]]]:
        try:
            query_id = logs.start_query(
                logGroupName=group,
                startTime=int(start.timestamp()),
                endTime=int(end.timestamp()),
                queryString=self.query(),
                limit=QUERY_LIMIT,
            )["queryId"]
            deadline = self.monotonic() + self.timeout_seconds
            while True:
                answer = logs.get_query_results(queryId=query_id)
                status = answer.get("status")
                if status == "Complete":
                    return list(answer.get("results", []))
                if status in ("Failed", "Cancelled", "Timeout"):
                    raise InvocationLogError(f"CloudWatch Logs ended the query as {status}.")
                if self.monotonic() >= deadline:
                    logs.stop_query(queryId=query_id)
                    raise InvocationLogError("CloudWatch Logs took too long; try fewer days.")
                self.sleep(1)
        except InvocationLogError:
            raise
        except Exception as exc:
            # A raw AWS error can carry ARNs and account ids, so only its error code is shown.
            code = getattr(exc, "response", {}).get("Error", {}).get("Code")
            hint = f" ({code})" if isinstance(code, str) and code.isalnum() else ""
            raise InvocationLogError(
                f"Could not read the Bedrock invocation log{hint}. Check the log group name, "
                "its region, and that the role may run CloudWatch Logs queries on it."
            ) from None


def _pairs(
    events: Sequence[tuple[int, datetime]],
    calls: Sequence[tuple[int, datetime]],
    tolerance: timedelta,
) -> list[tuple[float, int, int]]:
    """Every (seconds apart, event, call) within the tolerance; ``calls`` is sorted by time."""
    times = [moment for _, moment in calls]
    found = []
    for event_index, when in events:
        low = bisect_left(times, when - tolerance)
        high = bisect_right(times, when + tolerance)
        for position in range(low, high):
            found.append(
                (abs((times[position] - when).total_seconds()), event_index, calls[position][0])
            )
    return found


def _assign(
    pairs: list[tuple[float, int, int]], used_events: set[int], used_calls: set[int]
) -> list[tuple[float, int, int]]:
    chosen = []
    for gap, event_index, call_index in sorted(pairs):
        if event_index in used_events or call_index in used_calls:
            continue
        used_events.add(event_index)
        used_calls.add(call_index)
        chosen.append((gap, event_index, call_index))
    return chosen


def compare_calls(
    events: Sequence[CostEvent],
    calls: Sequence[BedrockCall],
    *,
    window: SyncWindow,
    names: Mapping[str, str],
    settings: AwsSettings,
    tolerance_seconds: int,
    truncated_days: Sequence[date] = (),
    skipped_records: int = 0,
) -> CallComparison:
    tolerance = timedelta(seconds=tolerance_seconds)
    start = datetime.combine(window.start, datetime.min.time(), tzinfo=UTC)
    end = datetime.combine(window.end, datetime.min.time(), tzinfo=UTC)
    event_keys = [engine_key(event.resource_id, names, settings) for event in events]
    ok = [call for call in calls if call.error_code is None]
    call_keys = [bedrock_key(call.model_id, settings) for call in ok]
    used_events: set[int] = set()
    used_calls: set[int] = set()
    rows: list[CallRow] = []

    def label(event: CostEvent | None, call: BedrockCall | None) -> str:
        if event is not None and event.resource_id in names:
            return names[event.resource_id]
        if call is not None:
            return call.model_id.split("/")[-1]
        return event.resource_id if event is not None else "Unknown model"

    def pair_row(
        status: Status,
        gap: float,
        event: CostEvent,
        call: BedrockCall,
        *,
        cached_as_input: bool = False,
    ) -> CallRow:
        return CallRow(
            status=status,
            occurred_at=event.occurred_at,
            label=label(event, call),
            semoss_input_tokens=event.input_tokens,
            semoss_output_tokens=event.output_tokens,
            bedrock_input_tokens=call.total_input_tokens if cached_as_input else call.input_tokens,
            bedrock_output_tokens=call.output_tokens,
            bedrock_cache_tokens=call.cache_tokens or None,
            cache_counted_as_input=cached_as_input,
            seconds_apart=round(gap, 1),
            request_id=call.request_id,
            region=call.region,
            caller=call.caller,
        )

    by_call: dict[tuple[str, int | None, int | None], list[int]] = defaultdict(list)
    for index, call in enumerate(ok):
        by_call[(call_keys[index], call.input_tokens, call.output_tokens)].append(index)
    by_event: dict[tuple[str, int | None, int | None], list[int]] = defaultdict(list)
    for index, event in enumerate(events):
        if event.input_tokens is not None and event.output_tokens is not None:
            by_event[(event_keys[index], event.input_tokens, event.output_tokens)].append(index)

    cache_plain = 0  # cached calls that matched with cache tokens left out of the input
    # Pass 1: same model and exactly the same tokens, nearest in time first.
    for bucket, event_indexes in by_event.items():
        call_indexes = by_call.get(bucket, [])
        for gap, event_index, call_index in _assign(
            _pairs(
                [(i, events[i].occurred_at) for i in event_indexes],
                [(i, ok[i].occurred_at) for i in call_indexes],
                tolerance,
            ),
            used_events,
            used_calls,
        ):
            cache_plain += bool(ok[call_index].cache_tokens)
            rows.append(pair_row("matched", gap, events[event_index], ok[call_index]))

    # Pass 1b: SEMOSS may count cached tokens as input while Bedrock's log keeps them apart.
    # A cached call that did not match above is tried again with its cache tokens added.
    by_total: dict[tuple[str, int | None, int | None], list[int]] = defaultdict(list)
    cache_counted = 0
    for index, call in enumerate(ok):
        if index not in used_calls and call.cache_tokens:
            by_total[(call_keys[index], call.total_input_tokens, call.output_tokens)].append(index)
    remaining_by_event: dict[tuple[str, int | None, int | None], list[int]] = defaultdict(list)
    for index, event in enumerate(events):
        if (
            index not in used_events
            and event.input_tokens is not None
            and event.output_tokens is not None
        ):
            remaining_by_event[(event_keys[index], event.input_tokens, event.output_tokens)].append(
                index
            )
    for bucket, event_indexes in remaining_by_event.items():
        for gap, event_index, call_index in _assign(
            _pairs(
                [(i, events[i].occurred_at) for i in event_indexes],
                [(i, ok[i].occurred_at) for i in by_total.get(bucket, [])],
                tolerance,
            ),
            used_events,
            used_calls,
        ):
            cache_counted += 1
            rows.append(
                pair_row("matched", gap, events[event_index], ok[call_index], cached_as_input=True)
            )

    # Pass 2: same model and time but different (or unknown) tokens.
    remaining_calls: dict[str, list[int]] = defaultdict(list)
    for index in range(len(ok)):
        if index not in used_calls:
            remaining_calls[call_keys[index]].append(index)
    remaining_events: dict[str, list[int]] = defaultdict(list)
    for index in range(len(events)):
        if index not in used_events:
            remaining_events[event_keys[index]].append(index)
    for key, event_indexes in remaining_events.items():
        call_indexes = remaining_calls.get(key, [])
        for gap, event_index, call_index in _assign(
            _pairs(
                [(i, events[i].occurred_at) for i in event_indexes],
                [(i, ok[i].occurred_at) for i in call_indexes],
                tolerance,
            ),
            used_events,
            used_calls,
        ):
            event, call = events[event_index], ok[call_index]
            known = event.input_tokens is not None and event.output_tokens is not None
            rows.append(pair_row("tokens_differ" if known else "tokens_unknown", gap, event, call))

    hints = name_hints(events, event_keys, used_events, ok, call_keys, used_calls, tolerance)
    for index, event in enumerate(events):
        if index not in used_events:
            rows.append(
                CallRow(
                    status="semoss_only",
                    occurred_at=event.occurred_at,
                    label=label(event, None),
                    semoss_input_tokens=event.input_tokens,
                    semoss_output_tokens=event.output_tokens,
                )
            )
    for index, call in enumerate(ok):
        if index not in used_calls and start <= call.occurred_at < end:
            rows.append(unpaired(call, "bedrock_only", label(None, call)))
    for call in calls:
        if call.error_code is not None and start <= call.occurred_at < end:
            rows.append(unpaired(call, "bedrock_failed", label(None, call)))

    counts = {status: sum(row.status == status for row in rows) for status in PROBLEM_FIRST}
    rows.sort(key=lambda row: (PROBLEM_FIRST[row.status], row.occurred_at))
    in_window = [call for call in calls if start <= call.occurred_at < end]
    return CallComparison(
        window=window,
        tolerance_seconds=tolerance_seconds,
        caller_filter=settings.bedrock_caller is not None,
        counts=counts,
        semoss_calls=len(events),
        bedrock_calls=len(in_window),
        truncated_days=list(truncated_days),
        skipped_records=skipped_records,
        calls_total=len(rows),
        calls=rows[:MAX_SHOWN],
        notes=notes_for(
            settings,
            counts,
            truncated_days,
            skipped_records,
            tolerance_seconds,
            hints,
            cache_counted=cache_counted,
            cache_plain=cache_plain,
        ),
    )


SAFE_ID = re.compile(r"[A-Za-z0-9._:-]{1,200}")


def name_hints(
    events: Sequence[CostEvent],
    event_keys: Sequence[str],
    used_events: set[int],
    ok: Sequence[BedrockCall],
    call_keys: Sequence[str],
    used_calls: set[int],
    tolerance: timedelta,
) -> list[str]:
    """Spot calls that look the same but whose model names do not line up.

    Only a diagnostic: nothing here is counted as a match. A SEMOSS call and a Bedrock call with
    exactly the same tokens at nearly the same time, to models the add-on thinks are different,
    usually means the engine's display name does not resemble the Bedrock model id. The note
    names the setting that fixes it, so an operator does not have to work that out.
    """
    # Calls just outside the dates stay in, as in the real pairing, which reads past each edge.
    spare_calls: dict[tuple[int | None, int | None], list[int]] = defaultdict(list)
    for index, call in enumerate(ok):
        if index not in used_calls:
            spare_calls[(call.input_tokens, call.output_tokens)].append(index)
            if call.cache_tokens:
                spare_calls[(call.total_input_tokens, call.output_tokens)].append(index)
    spare_events: dict[tuple[int | None, int | None], list[int]] = defaultdict(list)
    for index, event in enumerate(events):
        if (
            index not in used_events
            and event.input_tokens is not None
            and event.output_tokens is not None
        ):
            spare_events[(event.input_tokens, event.output_tokens)].append(index)
    seen: Counter[tuple[str, str]] = Counter()
    taken_events: set[int] = set()
    taken_calls: set[int] = set()
    for tokens, event_indexes in spare_events.items():
        for _, event_index, call_index in _assign(
            _pairs(
                [(i, events[i].occurred_at) for i in event_indexes],
                [(i, ok[i].occurred_at) for i in spare_calls.get(tokens, [])],
                tolerance,
            ),
            taken_events,
            taken_calls,
        ):
            if event_keys[event_index] != call_keys[call_index]:
                # A model id can be an ARN holding an account id; only its last part is shown.
                model = ok[call_index].model_id.split("/")[-1]
                engine = events[event_index].resource_id
                if SAFE_ID.fullmatch(model) and SAFE_ID.fullmatch(engine):
                    seen[(engine, model)] += 1
    if not seen:
        return []
    total = sum(seen.values())
    setting = ";".join(f"{engine}={model}" for (engine, model), _ in seen.most_common(3))
    return [
        f"Unmatched SEMOSS calls ({total}) have exactly the same tokens and time as Bedrock "
        "calls to a model with a different name, so the names probably do not line up. Tell "
        f"the add-on which Bedrock model each SEMOSS engine uses: "
        f"SEMOSS_COST_AWS_BEDROCK_ENGINES={setting}"
    ]


def unpaired(call: BedrockCall, status: Status, label: str) -> CallRow:
    return CallRow(
        status=status,
        occurred_at=call.occurred_at,
        label=label,
        bedrock_input_tokens=call.input_tokens,
        bedrock_output_tokens=call.output_tokens,
        bedrock_cache_tokens=call.cache_tokens or None,
        request_id=call.request_id,
        region=call.region,
        caller=call.caller,
        error_code=call.error_code,
    )


def notes_for(
    settings: AwsSettings,
    counts: Mapping[str, int],
    truncated_days: Sequence[date],
    skipped: int,
    tolerance_seconds: int,
    hints: Sequence[str] = (),
    *,
    cache_counted: int = 0,
    cache_plain: int = 0,
) -> list[str]:
    notes = [
        "SEMOSS does not store Bedrock's request id, so each pairing is a close match: the same "
        f"model, the same input and output tokens, and times within {tolerance_seconds} seconds. "
        "It is not a join on the id.",
        "Only ids, times, models, caller roles and token counts are read from the invocation "
        "log. Prompt and reply text is never requested.",
    ]
    if settings.bedrock_caller is None:
        notes.append(
            "Every caller in the account is counted. Set SEMOSS_COST_AWS_BEDROCK_CALLER to the "
            "role SEMOSS runs as, so other teams' calls do not show as Bedrock only."
        )
    else:
        notes.append(
            "Only calls whose caller matches the configured text are counted, so a Bedrock-only "
            "call is one that role made outside SEMOSS or that SEMOSS did not log."
        )
    notes.extend(hints)
    if cache_counted:
        notes.append(
            f"{cache_counted} calls used Bedrock's prompt cache and matched only when the cached "
            "tokens (read and written) were added to Bedrock's input tokens, so SEMOSS counts "
            "cached tokens as input. Those rows show the combined figure, with the cached part "
            "beside it."
        )
    if cache_plain:
        notes.append(
            f"{cache_plain} calls used Bedrock's prompt cache and matched on input tokens alone, "
            "so SEMOSS leaves cached tokens out of its input count. Their cached tokens are "
            "shown beside Bedrock's input figure."
        )
    if counts.get("bedrock_failed"):
        notes.append(
            f"Bedrock logged {counts['bedrock_failed']} failed calls. SEMOSS keeps no usage rows "
            "for a call that fails before a response, so the SEMOSS failure count misses them."
        )
    if truncated_days:
        shown = ", ".join(day.isoformat() for day in truncated_days)
        notes.append(
            f"CloudWatch returned its maximum of {QUERY_LIMIT:,} records for {shown}; later calls "
            "that day are missing, so some SEMOSS-only rows may be false. Use a narrower caller "
            "filter."
        )
    if skipped:
        notes.append(f"{skipped} log records lacked a time, request id or model and were skipped.")
    return notes
