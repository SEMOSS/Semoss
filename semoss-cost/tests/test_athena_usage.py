"""Athena: the billing rule, reading the history, the day lines and the per-query match."""

from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from aws_fakes import REGION, FakeSession, utc
from fastapi.testclient import TestClient
from test_aws_prices import offer, product, term
from test_aws_usage import WINDOW, catalog, collector, entry
from test_platform_api import ORIGIN, login
from test_platform_aws import app_with, enabled

from semoss_cost.athena_usage import (
    HISTORY_DAYS,
    MAX_QUERY_IDS,
    MB,
    MINIMUM_BILLED_BYTES,
    PAGE_SIZE,
    STALE_PAGES,
    TB,
    AthenaQuery,
    AthenaReader,
    OutOfTime,
    compare_queries,
    day_totals,
    parse_query,
)
from semoss_cost.aws_prices import parse_offer
from semoss_cost.aws_usage import AwsSettings, service_notes
from semoss_cost.costing import CostEvent
from semoss_cost.semoss_usage import SyncWindow

ID_A = "11111111-1111-4111-8111-111111111111"
ID_B = "22222222-2222-4222-8222-222222222222"
PRICE = Decimal(5)


def raw(
    query_id: str = "q-1",
    *,
    scanned: int | None = 5 * MB,
    state: str = "SUCCEEDED",
    kind: str = "DML",
    text: str = "SELECT 1",
    day: int = 1,
    hour: int = 10,
    reuse: bool | None = False,
    dpu: int | None = None,
) -> dict[str, Any]:
    stats: dict[str, Any] = {"TotalExecutionTimeInMillis": 1500}
    if scanned is not None:
        stats["DataScannedInBytes"] = scanned
    if reuse is not None:
        stats["ResultReuseInformation"] = {"ReusedPreviousResult": reuse}
    if dpu is not None:
        stats["DpuCount"] = dpu
    return {
        "QueryExecutionId": query_id,
        "Query": text,
        "StatementType": kind,
        "Status": {
            "State": state,
            "SubmissionDateTime": utc(2026, 12, day, hour),
            "CompletionDateTime": utc(2026, 12, day, hour),
        },
        "Statistics": stats,
    }


def query(query_id: str = "q-1", **kwargs: Any) -> AthenaQuery:
    parsed = parse_query(raw(query_id, **kwargs), "primary", REGION)
    assert parsed is not None
    return parsed


# --- the billing rule ---


def test_athena_bills_whole_megabytes_with_a_ten_megabyte_minimum() -> None:
    assert query(scanned=0).billed_bytes == MINIMUM_BILLED_BYTES
    assert query(scanned=1).billed_bytes == MINIMUM_BILLED_BYTES
    assert query(scanned=10 * MB).billed_bytes == 10 * MB
    assert query(scanned=10 * MB + 1).billed_bytes == 11 * MB
    assert query(scanned=25 * MB).billed_bytes == 25 * MB
    assert query(scanned=None).billed_bytes == MINIMUM_BILLED_BYTES  # a DML with no figure


def test_what_athena_does_not_bill_counts_as_zero() -> None:
    assert query(state="FAILED", scanned=900 * MB).billed_bytes == 0
    assert query(state="RUNNING").billed_bytes == 0
    assert query(kind="DDL", scanned=0).billed_bytes == 0
    assert query(kind="UTILITY", scanned=0).billed_bytes == 0
    assert query(reuse=True, scanned=0).billed_bytes == 0
    assert query(dpu=4, scanned=900 * MB).billed_bytes == 0  # provisioned capacity: by DPU-hour
    assert query(state="CANCELLED", scanned=50 * MB).billed_bytes == 50 * MB  # cancelled is billed


def test_the_day_is_the_utc_day_the_query_finished() -> None:
    parsed = raw(day=1, hour=23)
    parsed["Status"]["CompletionDateTime"] = utc(2026, 12, 2, 0)
    found = parse_query(parsed, "primary", REGION)
    assert found is not None and found.day == date(2026, 12, 2)


# --- reading a record: the tag is kept, the text is not ---


def test_only_a_leading_comment_makes_a_tag_and_the_text_is_never_kept() -> None:
    tagged = parse_query(raw(text=f"/* semoss:{ID_A.upper()} */ SELECT secret FROM t"), "g", REGION)
    assert tagged is not None and tagged.semoss_query_id == ID_A
    assert "secret" not in tagged.model_dump_json() and "SELECT" not in tagged.model_dump_json()
    spaced = parse_query(raw(text=f"\n  /*semoss:{ID_A}*/\nSELECT 1"), "g", REGION)
    assert spaced is not None and spaced.semoss_query_id == ID_A
    for text in (
        f"SELECT 1 /* semoss:{ID_A} */",  # not leading
        f"SELECT '/* semoss:{ID_A} */'",  # inside a string
        "/* semoss:not-a-uuid */ SELECT 1",
        f"/* other:{ID_A} */ SELECT 1",
        "x" * 400 + f"/* semoss:{ID_A} */",
    ):
        found = parse_query(raw(text=text), "g", REGION)
        assert found is not None and found.semoss_query_id is None


def test_a_record_that_cannot_be_read_is_skipped() -> None:
    assert parse_query({"Status": {}}, "g", REGION) is None
    assert (
        parse_query({"QueryExecutionId": "q", "Status": {"State": "SUCCEEDED"}}, "g", REGION)
        is None
    )
    odd = raw()
    odd["Statistics"] = {"DataScannedInBytes": -5}
    found = parse_query(odd, "g", REGION)
    assert found is not None and found.scanned_bytes == 0


# --- reading the history ---


class History:
    """An Athena client with workgroups, each with a list of queries (id order = list order)."""

    def __init__(
        self,
        groups: dict[str, list[dict[str, Any]]],
        *,
        tags: dict[str, list[dict[str, str]]] | None = None,
        unprocessed_once: set[str] | None = None,
        unprocessed_always: set[str] | None = None,
    ) -> None:
        self.groups = groups
        self.workgroup_page = 50
        self.tags = tags or {}
        self.unprocessed_once = set(unprocessed_once or ())
        self.unprocessed_always = set(unprocessed_always or ())
        self.list_calls = 0
        self.batch_sizes: list[int] = []
        self.arns: list[str] = []

    def get_paginator(self, operation: str) -> Any:
        parent = self

        class Pager:
            def paginate(self, **kwargs: Any) -> Any:
                if operation == "list_work_groups":  # boto3 cannot paginate this one
                    raise AssertionError("list_work_groups has no paginator")
                assert kwargs["PaginationConfig"] == {"PageSize": PAGE_SIZE}
                ids = [item["QueryExecutionId"] for item in parent.groups[kwargs["WorkGroup"]]]
                for start in range(0, len(ids), PAGE_SIZE):
                    parent.list_calls += 1
                    yield {"QueryExecutionIds": ids[start : start + PAGE_SIZE]}

        return Pager()

    def list_work_groups(self, MaxResults: int, NextToken: str | None = None) -> dict[str, Any]:  # noqa: N803
        names = list(self.groups)
        start = int(NextToken or 0)
        page = names[start : start + self.workgroup_page]
        more = start + self.workgroup_page < len(names)
        return {
            "WorkGroups": [{"Name": name} for name in page],
            **({"NextToken": str(start + self.workgroup_page)} if more else {}),
        }

    def batch_get_query_execution(self, QueryExecutionIds: list[str]) -> dict[str, Any]:  # noqa: N803
        self.batch_sizes.append(len(QueryExecutionIds))
        assert len(QueryExecutionIds) <= PAGE_SIZE
        everything = {
            item["QueryExecutionId"]: item for items in self.groups.values() for item in items
        }
        found: list[dict[str, Any]] = []
        left: list[dict[str, str]] = []
        for query_id in QueryExecutionIds:
            if query_id in self.unprocessed_always or query_id in self.unprocessed_once:
                self.unprocessed_once.discard(query_id)
                left.append({"QueryExecutionId": query_id, "ErrorCode": "INTERNAL_FAILURE"})
            else:
                found.append(everything[query_id])
        return {"QueryExecutions": found, "UnprocessedQueryExecutionIds": left}

    def list_tags_for_resource(self, ResourceARN: str) -> dict[str, Any]:  # noqa: N803
        self.arns.append(ResourceARN)
        return {"Tags": self.tags.get(ResourceARN.rsplit("/", 1)[-1], [])}


class Sts:
    def get_caller_identity(self) -> dict[str, str]:
        return {"Arn": "arn:aws-us-gov:sts::123456789012:assumed-role/semoss/session"}


def reader(history: History, tag: tuple[str, str] | None = None) -> AthenaReader:
    def factory(service: str, region: str) -> Any:
        return Sts() if service == "sts" else history

    return AthenaReader(tag, factory, now=lambda: utc(2026, 12, 3))


def many(count: int, **kwargs: Any) -> list[dict[str, Any]]:
    return [raw(f"q-{index}", **kwargs) for index in range(count)]


def test_the_history_is_read_in_pages_and_only_the_windows_queries_are_kept() -> None:
    items = many(120) + [raw("old", day=1, hour=1)]
    items[5] = raw("outside", day=20)  # after the window
    history = History({"primary": items})
    read = reader(history).read_region(REGION, WINDOW)
    assert {q.query_id for q in read.queries} == {f"q-{i}" for i in range(120) if i != 5} | {"old"}
    assert history.batch_sizes == [50, 50, 21]
    assert not read.notes


def test_reading_stops_after_ten_whole_pages_older_than_the_window() -> None:
    recent = many(60)
    older = [raw(f"old-{i}", day=1, hour=1) for i in range(PAGE_SIZE * 40)]
    for item in older:
        item["Status"]["SubmissionDateTime"] = utc(2026, 11, 5)
        item["Status"]["CompletionDateTime"] = utc(2026, 11, 5)
    history = History({"primary": recent + older})
    read = reader(history).read_region(REGION, WINDOW)
    assert len(read.queries) == 60
    # 60 recent ids make two pages (the second has older ones too), then ten all-old pages
    assert history.list_calls == 2 + STALE_PAGES
    assert history.list_calls < 40


def test_an_old_page_in_the_middle_does_not_stop_the_read() -> None:
    first = [raw(f"a-{i}") for i in range(PAGE_SIZE)]
    old = [raw(f"o-{i}") for i in range(PAGE_SIZE * 3)]
    for item in old:
        item["Status"]["SubmissionDateTime"] = utc(2026, 11, 5)
        item["Status"]["CompletionDateTime"] = utc(2026, 11, 5)
    late = [raw(f"b-{i}") for i in range(PAGE_SIZE)]
    read = reader(History({"primary": first + old + late})).read_region(REGION, WINDOW)
    assert len(read.queries) == 2 * PAGE_SIZE


def test_a_workgroup_with_too_many_queries_is_not_estimated_rather_than_cut() -> None:
    history = History({"busy": many(MAX_QUERY_IDS + 1), "small": many(3)})
    read = reader(history).read_region(REGION, WINDOW)
    assert {q.workgroup for q in read.queries} == {"small"}
    assert any("busy" in note and str(MAX_QUERY_IDS) in note for note in read.notes)


def test_queries_athena_will_not_return_make_the_workgroup_unavailable() -> None:
    items = many(10)
    retried = History({"primary": items}, unprocessed_once={"q-3"})
    assert len(reader(retried).read_region(REGION, WINDOW).queries) == 10  # one retry
    stuck = History({"primary": items}, unprocessed_always={"q-3"})
    read = reader(stuck).read_region(REGION, WINDOW)
    assert read.queries == [] and "did not return 1 of its queries" in read.notes[0]


def test_workgroups_are_listed_by_following_the_token() -> None:
    history = History({f"group-{i}": [raw(f"q-{i}")] for i in range(5)})
    history.workgroup_page = 2
    read = reader(history).read_region(REGION, WINDOW)
    assert {q.workgroup for q in read.queries} == {f"group-{i}" for i in range(5)}


def test_the_time_budget_stops_a_read_and_a_tag_limits_the_workgroups() -> None:
    history = History({"primary": many(60)})
    with pytest.raises(OutOfTime):
        reader(history).read_region(REGION, WINDOW, lambda: True)
    tagged = History(
        {"mine": many(2), "theirs": [raw("t-1")]},
        tags={
            "mine": [{"Key": "app", "Value": "semoss"}],
            "theirs": [{"Key": "app", "Value": "x"}],
        },
    )
    read = reader(tagged, ("app", "semoss")).read_region(REGION, WINDOW)
    assert {q.workgroup for q in read.queries} == {"mine"}
    assert tagged.arns == [
        f"arn:aws-us-gov:athena:{REGION}:123456789012:workgroup/mine",
        f"arn:aws-us-gov:athena:{REGION}:123456789012:workgroup/theirs",
    ]


def test_a_window_older_than_the_history_says_so() -> None:
    old = SyncWindow(start=date(2026, 10, 1), end=date(2026, 10, 3))
    read = reader(History({"primary": many(1)})).read_region(REGION, old)
    assert f"keeps query history for {HISTORY_DAYS} days" in read.notes[0]
    assert "2026-10-19" in read.notes[0]


# --- the day lines ---


def test_day_totals_sum_billable_queries_per_day_and_count_provisioned_capacity() -> None:
    queries = [
        query("a", scanned=0),
        query("b", scanned=15 * MB),
        query("c", state="FAILED", scanned=500 * MB),
        query("d", day=2, scanned=100 * MB),
        query("e", dpu=8),
        query("f", kind="DDL"),
    ]
    totals, reserved = day_totals(queries)
    assert [(t.day.isoformat(), t.queries, t.scanned_bytes, t.billed_bytes) for t in totals] == [
        ("2026-12-01", 2, 15 * MB, 25 * MB),
        ("2026-12-02", 1, 100 * MB, 100 * MB),
    ]
    assert reserved == 1


def test_the_collector_prices_each_day_and_workgroup_from_the_catalog() -> None:
    prices = catalog(entry("athena_tb", "standard", "tb", ("0", "5")))
    history = History(
        {"primary": [raw("a", scanned=0), raw("b", scanned=15 * MB), raw("z", day=2)]}
    )
    result = collector(None, prices, athena=history, sts=Sts()).collect(WINDOW)  # type: ignore[arg-type]
    lines = [line for line in result.lines if line.service == "athena"]
    assert [(line.day.isoformat(), line.resource_id, line.unit) for line in lines] == [
        ("2026-12-01", "primary", "TB"),
        ("2026-12-02", "primary", "TB"),
    ]
    first = lines[0]
    assert first.quantity == (Decimal(25 * MB) / TB).quantize(Decimal("1e-12"))
    assert first.unit_usd == PRICE
    assert first.amount_usd == (Decimal(25 * MB) / TB * PRICE).quantize(Decimal("0.000001"))
    assert first.formula.startswith(
        "2 queries billed 25.0 MB (15.0 MB scanned, 10 MB minimum each)"
    )
    assert result.complete


def test_without_a_price_the_lines_are_unavailable_not_zero() -> None:
    history = History({"primary": [raw("a")]})
    result = collector(None, catalog(), athena=history).collect(WINDOW)  # type: ignore[arg-type]
    [line] = [line for line in result.lines if line.service == "athena"]
    assert line.amount_usd is None and "athena_tb" in (line.note or "")


def test_provisioned_capacity_queries_are_reported_and_left_out() -> None:
    prices = catalog(entry("athena_tb", "standard", "tb", ("0", "5")))
    history = History({"primary": [raw("a"), raw("r", dpu=8)]})
    result = collector(None, prices, athena=history).collect(WINDOW)  # type: ignore[arg-type]
    assert any("1 queries ran on provisioned capacity" in note for note in result.notes)
    [line] = [line for line in result.lines if line.service == "athena"]
    assert line.formula.startswith("1 queries billed 10.0 MB")


def test_a_sync_that_runs_out_of_time_inside_athena_is_incomplete_and_keeps_old_lines() -> None:
    prices = catalog(entry("athena_tb", "standard", "tb", ("0", "5")))
    now = [0.0]

    class Slow(History):
        def get_paginator(self, operation: str) -> Any:
            now[0] = 11.0  # reading the first workgroup's history is where the time goes
            return super().get_paginator(operation)

    settings = AwsSettings(enabled=True, regions=[REGION], sync_seconds=10)
    gather = collector(settings, prices, athena=Slow({"primary": many(60)}))  # type: ignore[arg-type]
    gather.clock = lambda: now[0]
    result = gather.collect(WINDOW)
    assert result.complete is False
    assert result.not_reached == [f"Athena in {REGION}"]
    assert result.kept_services == ["athena"]
    assert not [line for line in result.lines if line.service == "athena"]
    assert result.notes[0].startswith("The sync stopped after 10 seconds")


def test_the_athena_note_appears_only_with_athena_lines() -> None:
    assert "Athena is priced from each query's bytes scanned" in " ".join(service_notes(["athena"]))
    assert "Athena" not in " ".join(service_notes(["ec2"]))


def test_athena_engines_come_from_the_environment() -> None:
    on = {"SEMOSS_COST_AWS_ENABLED": "true", "AWS_REGION": REGION}
    assert AwsSettings.from_env(on).athena_engines == []
    found = AwsSettings.from_env({**on, "SEMOSS_COST_AWS_ATHENA_ENGINES": "db-1, db-2,"})
    assert found.athena_engines == ["db-1", "db-2"]
    with pytest.raises(ValueError):
        AwsSettings.from_env({**on, "SEMOSS_COST_AWS_ATHENA_ENGINES": "bad id!"})


# --- the price ---


def test_only_the_per_terabyte_scan_price_is_read_from_the_athena_offer() -> None:
    document = offer(
        {
            "scan": product("Athena Queries", usagetype="UGW1-DataScannedInTB"),
            "reserved": product("Athena Queries", usagetype="UGW1-ReservedCapacityInDPUHours"),
            "spark": product("Athena Spark", usagetype="UGW1-CodeExecutionInDPUHours"),
        },
        {
            "scan": term(("Terabytes", "0", "Inf", "5.00")),
            "reserved": term(("DPU-Hour", "0", "Inf", "0.30")),
            "spark": term(("DPU-Hour", "0", "Inf", "0.35")),
        },
    )
    [found] = parse_offer("AmazonAthena", document).entries
    assert (found.service, found.key, found.unit, found.tiers[0].usd) == (
        "athena_tb",
        "standard",
        "tb",
        Decimal(5),
    )


# --- matching SEMOSS queries ---


def semoss_event(
    query_id: str, *, database: str = "db-1", minute: int = 0, failed: bool | None = False
) -> CostEvent:
    return CostEvent(
        event_id=query_id,
        kind="database",
        resource_id=database,
        occurred_at=datetime(2026, 12, 1, 10, minute, tzinfo=UTC),
        duration_ms=100,
        failed=failed,
    )


ONE_DAY = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))


def tagged(tag: str, query_id: str = "q-1", **kwargs: Any) -> AthenaQuery:
    return query(query_id, text=f"/* semoss:{tag} */ SELECT 1", **kwargs)


def compare(events: list[CostEvent], queries: list[AthenaQuery], **kwargs: Any) -> Any:
    options: dict[str, Any] = {
        "window": ONE_DAY,
        "engine_ids": {"db-1"},
        "usd_per_tb": {REGION: PRICE},
        "tolerance_seconds": 120,
    }
    return compare_queries(events, queries, **{**options, **kwargs})


def statuses(found: Any) -> dict[str, list[Any]]:
    out: dict[str, list[Any]] = {}
    for row in found.rows:
        out.setdefault(row.status, []).append(row)
    return out


def test_a_tagged_query_matches_and_carries_its_exact_dollars() -> None:
    found = compare([semoss_event(ID_A)], [tagged(ID_A, scanned=15 * MB)])
    [row] = statuses(found)["matched"]
    assert row.query_id == "q-1" and row.workgroup == "primary"
    assert (row.scanned_bytes, row.billed_bytes) == (15 * MB, 15 * MB)
    assert row.amount_usd == (Decimal(15 * MB) / TB * PRICE).quantize(Decimal("0.000001"))
    assert row.detail == "The ids agree."
    assert found.summary == {"matched": 1}


def test_a_small_query_is_billed_the_minimum_and_a_failed_one_nothing() -> None:
    small = compare([semoss_event(ID_A)], [tagged(ID_A, scanned=100)])
    assert statuses(small)["matched"][0].billed_bytes == MINIMUM_BILLED_BYTES
    failed = compare(
        [semoss_event(ID_A, failed=True)], [tagged(ID_A, state="FAILED", scanned=9 * MB)]
    )
    [row] = statuses(failed)["matched"]
    assert row.billed_bytes == 0 and row.amount_usd == Decimal(0)


def test_provisioned_capacity_a_reused_result_and_a_missing_price_say_why() -> None:
    reserved = compare([semoss_event(ID_A)], [tagged(ID_A, dpu=4)])
    [row] = statuses(reserved)["matched"]
    assert row.amount_usd is None and "DPU-hour" in row.detail
    reused = compare([semoss_event(ID_A)], [tagged(ID_A, reuse=True)])
    [row] = statuses(reused)["matched"]
    assert row.amount_usd == Decimal(0) and "reused result" in row.detail
    unpriced = compare([semoss_event(ID_A)], [tagged(ID_A)], usd_per_tb={})
    assert statuses(unpriced)["matched"][0].amount_usd is None
    running = compare([semoss_event(ID_A)], [tagged(ID_A, state="RUNNING")])
    assert statuses(running)["matched"][0].amount_usd is None


def test_a_start_gap_or_a_disagreeing_failure_makes_the_row_differ() -> None:
    late = compare([semoss_event(ID_A, minute=30)], [tagged(ID_A)])
    [row] = statuses(late)["differs"]
    assert "apart" in row.detail and row.start_gap_seconds == Decimal(-1800)
    said_failed = compare([semoss_event(ID_A, failed=True)], [tagged(ID_A)])
    assert (
        "SEMOSS says it failed but Athena finished it" in statuses(said_failed)["differs"][0].detail
    )
    athena_failed = compare([semoss_event(ID_A)], [tagged(ID_A, state="FAILED")])
    assert "Athena says it failed" in statuses(athena_failed)["differs"][0].detail


def test_missing_duplicate_and_unknown_queries_are_each_reported() -> None:
    found = compare(
        [semoss_event(ID_A), semoss_event(ID_B)],
        [
            tagged(ID_B, "q-1"),
            tagged(ID_B, "q-2"),
            tagged("33333333-3333-4333-8333-333333333333", "q-3"),
        ],
    )
    groups = statuses(found)
    assert [row.semoss_query_id for row in groups["semoss_only"]] == [ID_A]
    assert groups["duplicate_tag"][0].semoss_query_id == ID_B
    [stray] = groups["athena_only"]
    assert stray.query_id == "q-3" and "no SEMOSS row" in stray.detail
    assert stray.amount_usd is not None  # Athena's own cost is still shown
    assert [row.status for row in found.rows] == [
        "duplicate_tag",
        "athena_only",
        "semoss_only",
    ]


def test_a_database_not_listed_as_athena_is_called_out_and_without_a_list_notes_say_so() -> None:
    found = compare([semoss_event(ID_A, database="db-9")], [tagged(ID_A)])
    assert statuses(found)["athena_only"][0].detail.startswith("SEMOSS has this query")
    open_ended = compare([semoss_event(ID_A)], [tagged(ID_A)], engine_ids=set())
    assert statuses(open_ended)["matched"]
    assert any("SEMOSS_COST_AWS_ATHENA_ENGINES" in note for note in open_ended.notes)


def test_only_database_events_in_the_window_count_and_a_long_list_is_cut() -> None:
    model = CostEvent(event_id=ID_B, kind="model", resource_id="db-1", occurred_at=utc(2026, 12, 1))
    outside = semoss_event(ID_A).model_copy(update={"occurred_at": utc(2026, 12, 9)})
    assert compare([model, outside], []).rows == []
    events = [semoss_event(f"{i:08d}-1111-4111-8111-111111111111") for i in range(205)]
    found = compare(events, [])
    assert len(found.rows) == 200 and found.rows_total == 205


# --- the route ---


def athena_session(history: History) -> FakeSession:
    return FakeSession(athena=history, sts=Sts())  # type: ignore[arg-type]


def athena_price(tmp_path: Path) -> AwsSettings:
    from test_platform_aws import catalog as price_catalog

    from semoss_cost.aws_prices import save_catalog

    file = tmp_path / "athena-prices.json"
    save_catalog(
        price_catalog(
            {
                "offer": "AmazonAthena",
                "service": "athena_tb",
                "key": "standard",
                "region": REGION,
                "unit": "tb",
                "tiers": [{"from_quantity": "0", "usd": "5"}],
            }
        ),
        file,
    )
    return AwsSettings(enabled=True, regions=[REGION], price_file=file, athena_engines=["db-1"])


def test_the_route_is_off_unless_aws_is_enabled_and_admin_only(tmp_path: Path) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    off, on = tmp_path / "off", tmp_path / "on"
    off.mkdir()
    on.mkdir()
    with TestClient(app_with(off, aws=AwsSettings()), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        response = client.post(
            "/platform/aws/athena-queries", json={"window": window}, headers=admin
        )
        assert response.status_code == 404
    session = athena_session(History({"primary": many(2)}))
    with TestClient(app_with(on, aws=enabled(on), session=session), base_url=ORIGIN) as client:
        assert (
            client.post("/platform/aws/athena-queries", json={"window": window}).status_code == 401
        )
        member = login(client, "bob")
        response = client.post(
            "/platform/aws/athena-queries", json={"window": window}, headers=member
        )
        assert response.status_code == 403


def test_the_route_compares_without_leaking_query_text_or_the_account(tmp_path: Path) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    secret = "SELECT ssn FROM patients"
    history = History(
        {
            "primary": [
                raw("q-1", text=f"/* semoss:{ID_A} */ {secret}", scanned=15 * MB),
                raw("q-2", text=secret),
            ]
        }
    )
    app = app_with(tmp_path, aws=athena_price(tmp_path), session=athena_session(history))
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.post(
            "/platform/sync/database", json={"window": window}, headers=admin
        ).is_success
        response = client.post(
            "/platform/aws/athena-queries", json={"window": window}, headers=admin
        )
        assert response.status_code == 200, response.text
        body = response.json()
        # the fake SEMOSS ids are not UUIDs, so its queries have no tagged Athena query
        assert body["summary"] == {"athena_only": 1, "semoss_only": 2}
        [stray] = [row for row in body["rows"] if row["status"] == "athena_only"]
        assert Decimal(stray["amount_usd"]) > 0
        assert "ssn" not in response.text and "123456789012" not in response.text
        assert (
            client.post(
                "/platform/aws/athena-queries",
                json={"window": window, "tolerance_seconds": 0},
                headers=admin,
            ).status_code
            == 422
        )


def test_the_route_reports_an_athena_failure_without_internals(tmp_path: Path) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}

    class Denied(Exception):
        response = {"Error": {"Code": "AccessDeniedException"}}

    class Broken(History):
        def list_work_groups(self, **request: Any) -> Any:
            raise Denied("arn:aws:athena:us-east-1:123456789012:workgroup/x denied")

    app = app_with(tmp_path, aws=athena_price(tmp_path), session=athena_session(Broken({})))
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        response = client.post(
            "/platform/aws/athena-queries", json={"window": window}, headers=admin
        )
        assert response.status_code == 502
        assert response.json()["detail"] == "Athena could not be read: AccessDeniedException"
        assert "123456789012" not in response.text


def test_the_route_says_when_there_is_no_price(tmp_path: Path) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    history = History({"primary": [raw("q-1", text=f"/* semoss:{ID_A} */ SELECT 1")]})
    app = app_with(tmp_path, aws=enabled(tmp_path), session=athena_session(history))
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        body = client.post(
            "/platform/aws/athena-queries", json={"window": window}, headers=admin
        ).json()
        assert any("no Athena price" in note for note in body["notes"])
        assert all(row["amount_usd"] is None for row in body["rows"])
