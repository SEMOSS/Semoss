from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from aws_fakes import REGION, FakeClient, FakeSession
from fastapi.testclient import TestClient
from test_platform_api import ORIGIN, FakeSemoss, login
from test_platform_aws import WINDOW as DAY
from test_platform_aws import app_with

from semoss_cost.aws_usage import AwsSettings
from semoss_cost.bedrock_calls import (
    QUERY_LIMIT,
    BedrockCall,
    InvocationLogError,
    InvocationLogReader,
    caller_name,
    compare_calls,
    parse_record,
)
from semoss_cost.costing import CostEvent
from semoss_cost.semoss_usage import SyncWindow

WINDOW = SyncWindow(start="2026-12-01", end="2026-12-02")
SONNET = "us-gov.anthropic.claude-sonnet-4-5-20250929-v1:0"
ARN = "arn:aws-us-gov:sts::123456789012:assumed-role/semoss-task/0123abcd"
GROUP = "/aws/bedrock/invocations"
SETTINGS = AwsSettings(enabled=True, regions=[REGION], bedrock_log_group=GROUP)
NAMES = {"engine-1": "Claude Sonnet 4.5"}


def at(minute: int, second: int = 0, day: int = 1) -> datetime:
    return datetime(2026, 12, day, 1, minute, second, tzinfo=UTC)


def call(
    request: str, when: datetime, inp: int | None = 10, out: int | None = 5, **changes: Any
) -> BedrockCall:
    return BedrockCall.model_validate(
        {
            "request_id": request,
            "occurred_at": when,
            "model_id": SONNET,
            "input_tokens": inp,
            "output_tokens": out,
        }
        | changes
    )


def event(name: str, when: datetime, inp: int | None = 10, out: int | None = 5) -> CostEvent:
    return CostEvent.model_validate(
        {
            "event_id": name,
            "kind": "model",
            "occurred_at": when,
            "resource_id": "engine-1",
            "input_tokens": inp,
            "output_tokens": out,
        }
    )


def compare(
    events: list[CostEvent],
    calls: list[BedrockCall],
    settings: AwsSettings = SETTINGS,
    tolerance: int = 120,
    **extra: Any,
) -> Any:
    return compare_calls(
        events,
        calls,
        window=WINDOW,
        names=NAMES,
        settings=settings,
        tolerance_seconds=tolerance,
        **extra,
    )


def record(request: str, stamp: str = "2026-12-01 01:00:03.100", **fields: str) -> list[dict]:
    values = {
        "@timestamp": stamp,
        "requestId": request,
        "modelId": SONNET,
        "region": REGION,
        "callerArn": ARN,
        "inputTokens": "10",
        "outputTokens": "5",
    } | fields
    return [{"field": name, "value": value} for name, value in values.items()]


def test_a_record_keeps_ids_times_tokens_and_a_role_name_without_the_account() -> None:
    parsed = parse_record(record("req-1"))
    assert parsed is not None
    assert (parsed.request_id, parsed.input_tokens, parsed.output_tokens) == ("req-1", 10, 5)
    assert parsed.occurred_at == datetime(2026, 12, 1, 1, 0, 3, 100000, tzinfo=UTC)
    assert parsed.caller == "semoss-task" and "1234" not in repr(parsed)
    assert caller_name("arn:aws:iam::1:user/ops/alice") == "alice" and caller_name(None) is None


def test_a_failed_call_has_an_error_code_and_no_tokens() -> None:
    failed = parse_record(
        [
            {"field": "@timestamp", "value": "2026-12-01 01:00:00.000"},
            {"field": "requestId", "value": "req-x"},
            {"field": "modelId", "value": SONNET},
            {"field": "errorCode", "value": "AccessDeniedException"},
        ]
    )
    assert failed is not None and failed.error_code == "AccessDeniedException"
    assert failed.input_tokens is None and failed.output_tokens is None


@pytest.mark.parametrize("drop", ["@timestamp", "requestId", "modelId"])
def test_a_record_missing_what_it_needs_is_skipped(drop: str) -> None:
    assert parse_record([item for item in record("r") if item["field"] != drop]) is None
    assert parse_record(record("r", **{"@timestamp": "not a time"})) is None


class FakeLogs:
    """Answers Logs Insights: one answer per day, "Running" first, then the results."""

    def __init__(self, per_day: dict[str, list[list[dict]]], running: int = 1) -> None:
        self.per_day = per_day
        self.running = running
        self.started: list[dict[str, Any]] = []
        self.polls = 0
        self.stopped = False

    def start_query(self, **kwargs: Any) -> dict[str, str]:
        self.started.append(kwargs)
        day = datetime.fromtimestamp(kwargs["startTime"] + 600, UTC).date().isoformat()
        return {"queryId": day}

    def get_query_results(self, queryId: str) -> dict[str, Any]:  # noqa: N803
        self.polls += 1
        if self.polls <= self.running:
            return {"status": "Running", "results": []}
        return {"status": "Complete", "results": self.per_day.get(queryId, [])}

    def stop_query(self, **kwargs: Any) -> dict[str, Any]:
        self.stopped = True
        return {}


def reader(logs: Any, settings: AwsSettings = SETTINGS, **extra: Any) -> InvocationLogReader:
    return InvocationLogReader(settings, FakeSession(logs=logs), sleep=lambda _: None, **extra)


def test_the_query_names_only_safe_fields_and_filters_by_caller() -> None:
    logs = FakeLogs({"2026-12-01": [record("req-1")]})
    scoped = AwsSettings(
        enabled=True, regions=[REGION], bedrock_log_group=GROUP, bedrock_caller="role/semoss-task"
    )
    fetched = reader(logs, scoped).read(WINDOW)
    assert [item.request_id for item in fetched.calls] == ["req-1"]
    sent = logs.started[0]
    assert sent["logGroupName"] == GROUP
    query = sent["queryString"]
    for body_field in ("inputBodyJson", "outputBodyJson", "@message", "message"):
        assert body_field not in query
    assert 'filter identity.arn like "role/semoss-task"' in query
    assert "inputTokenCount" in query and f"limit {QUERY_LIMIT}" in query
    assert "filter identity" not in reader(logs).query()


def test_each_day_is_read_with_padding_and_a_repeat_record_is_kept_once() -> None:
    two_days = SyncWindow(start="2026-12-01", end="2026-12-03")
    same = record("req-edge", "2026-12-02 00:01:00.000")
    logs = FakeLogs({"2026-12-01": [same], "2026-12-02": [same, record("req-2")]})
    fetched = reader(logs).read(two_days)
    assert len(logs.started) == 2
    first = logs.started[0]
    assert first["startTime"] == int(datetime(2026, 11, 30, 23, 55, tzinfo=UTC).timestamp())
    assert sorted(item.request_id for item in fetched.calls) == ["req-2", "req-edge"]
    assert fetched.truncated_days == [] and fetched.skipped_records == 0


def test_a_full_page_marks_the_day_truncated_and_bad_records_are_counted() -> None:
    full = [record(f"req-{n}") for n in range(QUERY_LIMIT)]
    full[0] = [{"field": "requestId", "value": "no-time"}]
    fetched = reader(FakeLogs({"2026-12-01": full})).read(WINDOW)
    assert fetched.truncated_days == [date(2026, 12, 1)]
    assert fetched.skipped_records == 1 and len(fetched.calls) == QUERY_LIMIT - 1


def test_read_errors_show_a_code_but_never_an_arn_or_account() -> None:
    class Denied(Exception):
        response = {"Error": {"Code": "AccessDeniedException", "Message": f"nope {ARN}"}}

    class Broken(FakeLogs):
        def start_query(self, **kwargs: Any) -> dict[str, str]:
            raise Denied(ARN)

    with pytest.raises(InvocationLogError) as caught:
        reader(Broken({})).read(WINDOW)
    message = str(caught.value)
    assert "AccessDeniedException" in message and "123456789012" not in message
    assert "semoss-task" not in message


def test_a_missing_aws_library_is_a_clear_error_not_a_crash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def missing() -> Any:
        raise RuntimeError("Install the aws extra: uv sync --extra aws")

    monkeypatch.setattr("semoss_cost.bedrock_calls.default_session", missing)
    with pytest.raises(InvocationLogError, match="uv sync --extra aws"):
        InvocationLogReader(SETTINGS).read(WINDOW)


def test_a_client_that_cannot_start_names_the_class_and_never_the_message() -> None:
    class NoRegion(Exception):
        pass

    class Session:
        def client(self, service: str, region_name: str | None = None) -> Any:
            raise NoRegion(f"secret detail {ARN}")

    with pytest.raises(InvocationLogError) as caught:
        InvocationLogReader(SETTINGS, Session()).read(WINDOW)
    message = str(caught.value)
    assert "NoRegion" in message and "SEMOSS_COST_AWS_BEDROCK_LOG_REGION" in message
    assert "123456789012" not in message and "secret detail" not in message


def test_a_query_that_never_finishes_is_stopped_and_one_that_fails_is_reported() -> None:
    logs = FakeLogs({}, running=10**6)
    ticks = iter(range(0, 10**6, 60))
    slow = reader(logs, monotonic=lambda: float(next(ticks)), timeout_seconds=120)
    with pytest.raises(InvocationLogError, match="too long"):
        slow.read(WINDOW)
    assert logs.stopped

    class Failing(FakeLogs):
        def get_query_results(self, queryId: str) -> dict[str, Any]:  # noqa: N803
            return {"status": "Failed"}

    with pytest.raises(InvocationLogError, match="Failed"):
        reader(Failing({})).read(WINDOW)
    with pytest.raises(InvocationLogError, match="No Bedrock invocation log group"):
        reader(FakeLogs({}), AwsSettings(enabled=True, regions=[REGION])).read(WINDOW)


def test_calls_with_the_same_model_tokens_and_time_pair_up() -> None:
    result = compare(
        [event("a", at(0)), event("b", at(10))],
        [call("r-a", at(0, 3)), call("r-b", at(10, 2))],
    )
    assert result.counts["matched"] == 2 and result.calls_total == 2
    first = result.calls[0]
    assert (first.request_id, first.seconds_apart, first.label) == (
        "r-a",
        3.0,
        "Claude Sonnet 4.5",
    )
    assert result.semoss_calls == 2 and result.bedrock_calls == 2


def test_identical_calls_pair_with_the_nearest_in_time() -> None:
    result = compare(
        [event("a", at(0)), event("b", at(1))],
        [call("far", at(1, 30)), call("near-a", at(0, 1))],
        tolerance=120,
    )
    paired = {row.request_id: row.seconds_apart for row in result.calls}
    assert paired == {"near-a": 1.0, "far": 30.0} and result.counts["matched"] == 2


def test_a_call_outside_the_tolerance_stays_unpaired_on_both_sides() -> None:
    result = compare([event("a", at(0))], [call("r", at(20))], tolerance=60)
    assert result.counts["semoss_only"] == 1 and result.counts["bedrock_only"] == 1
    assert result.counts["matched"] == 0


def test_the_same_time_with_different_tokens_is_reported_as_a_difference() -> None:
    result = compare([event("a", at(0), 10, 5)], [call("r", at(0, 2), 12, 5)])
    row = result.calls[0]
    assert row.status == "tokens_differ" and result.counts["tokens_differ"] == 1
    assert (row.semoss_input_tokens, row.bedrock_input_tokens) == (10, 12)
    # SEMOSS tokens it does not know cannot disagree: those pair, flagged as unconfirmed.
    unknown = compare([event("a", at(0), None, 5)], [call("r", at(0, 2))])
    assert unknown.counts["tokens_unknown"] == 1 and unknown.counts["tokens_differ"] == 0


def test_a_different_model_never_pairs() -> None:
    other = call("r", at(0, 1), model_id="meta.llama3-70b-instruct-v1:0")
    result = compare([event("a", at(0))], [other])
    assert result.counts["semoss_only"] == 1 and result.counts["bedrock_only"] == 1


def named_differently(settings: AwsSettings, model: str = SONNET) -> Any:
    """One SEMOSS call and one Bedrock call that agree on tokens and time, not on the name."""
    return compare_calls(
        [event("a", at(0))],
        [call("r", at(0, 1), model_id=model)],
        window=WINDOW,
        names={"engine-1": "Company chat model"},
        settings=settings,
        tolerance_seconds=120,
    )


def test_calls_that_agree_except_for_the_model_name_say_which_setting_to_use() -> None:
    result = named_differently(SETTINGS)
    assert result.counts["matched"] == 0
    assert result.counts["semoss_only"] == 1 and result.counts["bedrock_only"] == 1
    hint = next(note for note in result.notes if "SEMOSS_COST_AWS_BEDROCK_ENGINES" in note)
    assert f"SEMOSS_COST_AWS_BEDROCK_ENGINES=engine-1={SONNET}" in hint
    assert hint.startswith("Unmatched SEMOSS calls (1)")


def test_the_mapping_the_hint_asks_for_makes_the_calls_match_and_the_hint_go_away() -> None:
    mapped = AwsSettings(
        enabled=True,
        regions=[REGION],
        bedrock_log_group=GROUP,
        bedrock_engines={"engine-1": SONNET},
    )
    result = named_differently(mapped)
    assert result.counts["matched"] == 1 and result.counts["bedrock_only"] == 0
    assert not any("SEMOSS_COST_AWS_BEDROCK_ENGINES" in note for note in result.notes)


def test_no_name_hint_when_the_tokens_or_times_do_not_agree() -> None:
    far = compare_calls(
        [event("a", at(0))],
        [call("r", at(30), model_id=SONNET)],
        window=WINDOW,
        names={"engine-1": "Company chat model"},
        settings=SETTINGS,
        tolerance_seconds=120,
    )
    other_tokens = compare_calls(
        [event("a", at(0), 10, 5)],
        [call("r", at(0, 1), 11, 5, model_id=SONNET)],
        window=WINDOW,
        names={"engine-1": "Company chat model"},
        settings=SETTINGS,
        tolerance_seconds=120,
    )
    for result in (far, other_tokens):
        assert not any("SEMOSS_COST_AWS_BEDROCK_ENGINES" in note for note in result.notes)


def test_the_name_hint_counts_a_call_logged_just_before_midnight() -> None:
    edge = datetime(2026, 12, 1, 0, 0, 2, tzinfo=UTC)
    result = compare_calls(
        [event("a", edge)],
        [call("r", edge - timedelta(seconds=3), model_id=SONNET)],
        window=WINDOW,
        names={"engine-1": "Company chat model"},
        settings=SETTINGS,
        tolerance_seconds=120,
    )
    assert any(note.startswith("Unmatched SEMOSS calls (1)") for note in result.notes)


def test_the_name_hint_counts_each_of_several_identical_calls_once() -> None:
    events = [event("a", at(0)), event("b", at(0, 20)), event("c", at(10), 50, 9)]
    calls = [
        call("r1", at(0, 1), model_id=SONNET),
        call("r2", at(0, 21), model_id=SONNET),
        call("r3", at(10, 1), 50, 9, model_id=SONNET),
    ]
    result = compare_calls(
        events,
        calls,
        window=WINDOW,
        names={"engine-1": "Company chat model"},
        settings=SETTINGS,
        tolerance_seconds=120,
    )
    assert any(note.startswith("Unmatched SEMOSS calls (3)") for note in result.notes)


def test_the_name_hint_never_shows_an_account_id_from_a_model_arn() -> None:
    arn = "arn:aws-us-gov:bedrock:us-gov-west-1:123456789012:inference-profile/us-gov.sonnet-v1:0"
    result = named_differently(SETTINGS, arn)
    text = " ".join(result.notes)
    assert "123456789012" not in text
    assert "engine-1=us-gov.sonnet-v1:0" in text


def test_a_failed_call_is_counted_not_paired_and_explained() -> None:
    failed = call("bad", at(5), None, None, error_code="AccessDeniedException")
    result = compare([event("a", at(0))], [call("ok", at(0, 1)), failed])
    assert result.counts["bedrock_failed"] == 1 and result.counts["matched"] == 1
    row = next(item for item in result.calls if item.status == "bedrock_failed")
    assert row.error_code == "AccessDeniedException" and row.request_id == "bad"
    assert any("failed calls" in note for note in result.notes)


def test_a_call_just_outside_the_dates_can_pair_but_is_not_counted_as_extra() -> None:
    # 23:59:50 the day before: a SEMOSS call logged at 00:00:05 pairs with it...
    edge = datetime(2026, 11, 30, 23, 59, 50, tzinfo=UTC)
    early = event("a", datetime(2026, 12, 1, 0, 0, 5, tzinfo=UTC))
    assert compare([early], [call("edge", edge)]).counts["matched"] == 1
    # ...but a lone one outside the window is neither SEMOSS-only nor Bedrock-only.
    lone = compare([], [call("edge", edge)])
    assert lone.counts["bedrock_only"] == 0 and lone.bedrock_calls == 0


def test_problems_are_listed_first_and_the_list_is_capped() -> None:
    events = [event(f"e{n}", at(0) + timedelta(seconds=n * 600)) for n in range(1)]
    many = [call(f"r{n}", at(30) + timedelta(seconds=n)) for n in range(250)]
    result = compare(events, many)
    assert result.calls_total == 251 and len(result.calls) == 200
    assert result.calls[0].status == "semoss_only" or result.calls[0].status == "bedrock_only"
    assert result.calls[-1].occurred_at >= result.calls[0].occurred_at


def test_notes_explain_the_match_and_the_missing_caller_filter() -> None:
    open_notes = " ".join(compare([], []).notes)
    assert "not a join on the id" in open_notes and "Prompt and reply text is never" in open_notes
    assert "SEMOSS_COST_AWS_BEDROCK_CALLER" in open_notes
    scoped = AwsSettings(
        enabled=True, regions=[REGION], bedrock_log_group=GROUP, bedrock_caller="semoss-task"
    )
    assert "SEMOSS_COST_AWS_BEDROCK_CALLER" not in " ".join(compare([], [], scoped).notes)
    cut = compare([], [], truncated_days=[date(2026, 12, 1)], skipped_records=2)
    text = " ".join(cut.notes)
    assert "2026-12-01" in text and "2 log records" in text


def semoss_with_one_call() -> FakeSemoss:
    upstream = FakeSemoss()
    upstream.catalog = {
        "app": [],
        "engine": [{"ENTITY_ID": "engine-1", "ENTITY_NAME": "Claude Sonnet 4.5"}],
    }
    common = {
        "MODEL_ID": "engine-1",
        "TRANSACTION_ID": "t-1",
        "USER_ID": "alice",
        "USER_TYPE": "NATIVE",
        "TIME": "2026-12-01 01:00:00",
    }
    upstream.model_rows = [
        {**common, "MESSAGE_ID": "in", "MESSAGE_TYPE": "INPUT", "TOKENS": 10},
        {
            **common,
            "MESSAGE_ID": "out",
            "MESSAGE_TYPE": "RESPONSE",
            "TOKENS": 5,
            "COST_MICROS": 100,
            "THINKING_TOKENS": 0,
        },
    ]
    return upstream


def logs_with(*records: list[dict]) -> FakeClient:
    results = list(records)
    return FakeClient(
        start_query={"queryId": "q-1"},
        get_query_results={"status": "Complete", "results": results},
    )


def test_endpoint_matches_synced_calls_and_is_admin_only(tmp_path: Path) -> None:
    settings = AwsSettings(
        enabled=True, regions=[REGION], bedrock_log_group=GROUP, bedrock_caller="semoss-task"
    )
    session = FakeSession(logs=logs_with(record("req-1"), record("req-other-model", modelId="x")))
    app = app_with(tmp_path, aws=settings, session=session, upstream=semoss_with_one_call())
    url = "/platform/aws/bedrock-calls"
    request = {"window": DAY, "tolerance_seconds": 30}
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        early = client.post(url, json=request, headers=admin)
        assert early.status_code == 409 and "Sync SEMOSS model usage" in early.json()["detail"]
        client.post("/platform/sync/model", json={"window": DAY}, headers=admin)
        status = client.get("/platform/aws/status", headers=admin).json()
        assert status["bedrock_calls"] is True
        result = client.post(url, json=request, headers=admin)
        assert result.status_code == 200, result.text
        body = result.json()
        assert body["counts"]["matched"] == 1 and body["counts"]["bedrock_only"] == 1
        matched = next(row for row in body["calls"] if row["status"] == "matched")
        assert matched["request_id"] == "req-1" and matched["caller"] == "semoss-task"
        assert matched["label"] == "Claude Sonnet 4.5" and body["caller_filter"] is True
        for bad in ({"tolerance_seconds": 0}, {"tolerance_seconds": 301}):
            assert client.post(url, json={"window": DAY, **bad}, headers=admin).status_code == 422
        assert client.post(url, json=request, headers=login(client, "bob")).status_code == 403


def test_endpoint_is_absent_without_a_log_group_and_reports_read_errors(tmp_path: Path) -> None:
    plain = AwsSettings(enabled=True, regions=[REGION])
    with TestClient(app_with(tmp_path, aws=plain), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        missing = client.post("/platform/aws/bedrock-calls", json={"window": DAY}, headers=admin)
        assert missing.status_code == 404
        assert client.get("/platform/aws/status", headers=admin).json()["bedrock_calls"] is False


def test_endpoint_turns_a_log_read_error_into_a_clear_502(tmp_path: Path) -> None:
    class Denied(Exception):
        response = {"Error": {"Code": "AccessDeniedException"}}

    def deny(**kwargs: Any) -> dict[str, str]:
        raise Denied(ARN)

    session = FakeSession(logs=FakeClient(start_query=deny))
    app = app_with(tmp_path, aws=SETTINGS, session=session, upstream=semoss_with_one_call())
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        client.post("/platform/sync/model", json={"window": DAY}, headers=admin)
        response = client.post("/platform/aws/bedrock-calls", json={"window": DAY}, headers=admin)
    assert response.status_code == 502
    assert "AccessDeniedException" in response.json()["detail"]
    assert "123456789012" not in response.text


def test_log_settings_come_from_the_environment_and_are_checked() -> None:
    env = {
        "SEMOSS_COST_AWS_ENABLED": "true",
        "SEMOSS_COST_AWS_REGIONS": REGION,
        "SEMOSS_COST_AWS_BEDROCK_LOG_GROUP": GROUP,
        "SEMOSS_COST_AWS_BEDROCK_LOG_REGION": REGION,
        "SEMOSS_COST_AWS_BEDROCK_CALLER": "role/semoss-task",
    }
    parsed = AwsSettings.from_env(env)
    assert (parsed.bedrock_log_group, parsed.bedrock_log_region, parsed.bedrock_caller) == (
        GROUP,
        REGION,
        "role/semoss-task",
    )
    assert (
        AwsSettings.from_env({**env, "SEMOSS_COST_AWS_BEDROCK_LOG_GROUP": ""}).bedrock_log_group
        is None
    )
    for name, value in (
        ("SEMOSS_COST_AWS_BEDROCK_CALLER", 'role" | filter 1=1'),
        ("SEMOSS_COST_AWS_BEDROCK_LOG_GROUP", "bad group"),
    ):
        with pytest.raises(ValueError):
            AwsSettings.from_env({**env, name: value})


def test_endpoint_explains_a_missing_aws_library_instead_of_a_bare_500(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def missing() -> Any:
        raise RuntimeError("Install the aws extra: uv sync --extra aws")

    monkeypatch.setattr("semoss_cost.bedrock_calls.default_session", missing)
    app = app_with(tmp_path, aws=SETTINGS, upstream=semoss_with_one_call())
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        client.post("/platform/sync/model", json={"window": DAY}, headers=admin)
        response = client.post("/platform/aws/bedrock-calls", json={"window": DAY}, headers=admin)
    assert response.status_code == 502
    assert "uv sync --extra aws" in response.json()["detail"]


def cached_call(request: str, when: datetime, **changes: Any) -> BedrockCall:
    # Bedrock's log: inputTokenCount (14) leaves out the 3,525 cached tokens.
    return call(
        request, when, 14, 5, **({"cache_read_tokens": 3525, "cache_write_tokens": 0} | changes)
    )


def test_the_log_record_keeps_cache_read_and_write_counts_apart_from_input() -> None:
    parsed = parse_record(record("req-c", inputTokens="14", cacheReadTokens="3525"))
    assert parsed is not None
    assert (parsed.input_tokens, parsed.cache_read_tokens, parsed.cache_write_tokens) == (
        14,
        3525,
        None,
    )
    assert parsed.cache_tokens == 3525 and parsed.total_input_tokens == 3539
    plain = parse_record(record("req-p"))
    assert plain is not None and plain.cache_tokens == 0 and plain.total_input_tokens == 10


def test_the_query_also_selects_the_two_cache_counts_and_no_text() -> None:
    query = reader(FakeLogs({})).query()
    assert "input.cacheReadInputTokenCount as cacheReadTokens" in query
    assert "input.cacheWriteInputTokenCount as cacheWriteTokens" in query
    for body_field in ("inputBodyJson", "outputBodyJson", "@message"):
        assert body_field not in query


def test_a_cached_call_matches_when_semoss_counts_cached_tokens_as_input() -> None:
    result = compare([event("a", at(0), 3539, 5)], [cached_call("r-a", at(0, 2))])
    assert result.counts["matched"] == 1 and result.counts["tokens_differ"] == 0
    row = result.calls[0]
    assert row.status == "matched" and row.cache_counted_as_input is True
    assert (row.semoss_input_tokens, row.bedrock_input_tokens, row.bedrock_cache_tokens) == (
        3539,
        3539,
        3525,
    )
    assert any("matched only when the cached tokens" in note for note in result.notes)


def test_a_cached_call_matches_when_semoss_leaves_cached_tokens_out_of_input() -> None:
    result = compare([event("a", at(0), 14, 5)], [cached_call("r-a", at(0, 2))])
    row = result.calls[0]
    assert row.status == "matched" and row.cache_counted_as_input is False
    assert (row.bedrock_input_tokens, row.bedrock_cache_tokens) == (14, 3525)
    assert any("matched on input tokens alone" in note for note in result.notes)
    assert not any("matched only when" in note for note in result.notes)


def test_cache_writes_count_too_and_an_unrelated_total_still_differs() -> None:
    written = cached_call("r-w", at(0, 1), cache_read_tokens=None, cache_write_tokens=3525)
    assert compare([event("a", at(0), 3539, 5)], [written]).counts["matched"] == 1
    off = compare([event("a", at(0), 4000, 5)], [cached_call("r-a", at(0, 2))])
    assert off.counts["matched"] == 0 and off.counts["tokens_differ"] == 1
    assert off.calls[0].bedrock_cache_tokens == 3525 and not off.calls[0].cache_counted_as_input


def test_a_plain_call_is_never_matched_on_a_made_up_total() -> None:
    result = compare([event("a", at(0), 20, 5)], [call("r-a", at(0, 2))])
    assert result.counts["matched"] == 0 and result.counts["tokens_differ"] == 1
    assert result.calls[0].bedrock_cache_tokens is None


def test_each_call_is_used_once_when_both_readings_could_apply() -> None:
    events = [event("a", at(0), 14, 5), event("b", at(0, 5), 3539, 5)]
    calls = [cached_call("r-1", at(0, 1)), cached_call("r-2", at(0, 6))]
    result = compare(events, calls)
    assert result.counts["matched"] == 2 and result.calls_total == 2
    assert sorted(row.cache_counted_as_input for row in result.calls) == [False, True]


def test_the_name_hint_also_sees_a_cached_call_counted_as_input() -> None:
    result = compare(
        [event("a", at(0), 3539, 5)],
        [cached_call("r-a", at(0, 2), model_id="anthropic.other-model-v1:0")],
        settings=SETTINGS,
    )
    assert any("SEMOSS_COST_AWS_BEDROCK_ENGINES=" in note for note in result.notes)
