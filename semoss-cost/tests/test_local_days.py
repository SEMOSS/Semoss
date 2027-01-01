"""Reports count calendar days in the SEMOSS timezone, not in UTC."""

import sqlite3
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import parse_qs
from zoneinfo import ZoneInfo

import httpx
from aws_fakes import REGION, FakeClient, FakeSession
from fastapi.testclient import TestClient
from test_cost_controls import controls, event
from test_platform_api import NOW, ORIGIN, FakeSemoss, login
from test_query_usage import page
from test_semoss_connector import source

from semoss_cost.aws_usage import AwsSettings
from semoss_cost.days import day_start, local_day, zone_label
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.query_usage import QueryConnector
from semoss_cost.semoss_usage import SyncWindow

LA = ZoneInfo("America/Los_Angeles")
DAY = {"start": "2026-12-01", "end": "2026-12-02"}


def test_a_moment_belongs_to_the_day_in_the_zone_and_dst_days_keep_their_real_length() -> None:
    late = datetime(2026, 12, 2, 2, 0, tzinfo=UTC)  # 18:00 on 1 December in Los Angeles
    assert local_day(late) == date(2026, 12, 2) and local_day(late, LA) == date(2026, 12, 1)
    assert day_start(date(2026, 12, 1), LA) == datetime(2026, 12, 1, 8, 0, tzinfo=UTC)
    spring = day_start(date(2026, 3, 9), LA) - day_start(date(2026, 3, 8), LA)
    fall = day_start(date(2026, 11, 2), LA) - day_start(date(2026, 11, 1), LA)
    assert (spring.total_seconds() / 3600, fall.total_seconds() / 3600) == (23, 25)
    assert zone_label(LA) == "America/Los_Angeles" and zone_label(UTC) == "UTC"


def test_days_stored_as_utc_dates_are_rewritten_once_to_the_source_days(tmp_path: Path) -> None:
    path = tmp_path / "ledger.db"
    ledger = OperationsLedger(path)
    ledger.initialize()
    ledger.import_events(
        "local",
        "https://example/engine/runPixel",
        "America/Los_Angeles",
        "model",
        SyncWindow(start="2026-12-01", end="2026-12-02"),
        [event(kind="model", occurred_at=datetime(2026, 12, 2, 2, tzinfo=UTC))],
        controls(),
    )
    # Put the ledger back in its old state: a UTC date and no marker.
    with sqlite3.connect(path) as db:
        db.execute("UPDATE cost_events SET usage_date='2026-12-02'")
        db.execute("DELETE FROM ledger_meta WHERE key LIKE 'day_basis:%'")
    assert ledger.cost_events("local", SyncWindow(start="2026-12-01", end="2026-12-02")) == []
    ledger.initialize()
    assert len(ledger.cost_events("local", SyncWindow(start="2026-12-01", end="2026-12-02"))) == 1
    # It runs once: a later edit to the stored day is left alone.
    with sqlite3.connect(path) as db:
        db.execute("UPDATE cost_events SET usage_date='2026-12-05'")
    ledger.initialize()
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT usage_date FROM cost_events").fetchone()[0] == "2026-12-05"


def test_a_utc_ledger_and_an_empty_one_are_left_unchanged(tmp_path: Path) -> None:
    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    ledger.import_events(
        "local",
        "https://example/engine/runPixel",
        "UTC",
        "model",
        SyncWindow(start="2026-12-02", end="2026-12-03"),
        [event(kind="model", occurred_at=datetime(2026, 12, 2, 2, tzinfo=UTC))],
        controls(),
    )
    with sqlite3.connect(tmp_path / "ledger.db") as db:
        db.execute("DELETE FROM ledger_meta")
    ledger.initialize()
    assert len(ledger.cost_events("local", SyncWindow(start="2026-12-02", end="2026-12-03"))) == 1


def la_upstream() -> FakeSemoss:
    upstream = FakeSemoss()
    upstream.catalog = {"app": [], "engine": [{"ENTITY_ID": "model", "ENTITY_NAME": "Demo model"}]}
    # 09:00 and 18:00 on 1 December in Los Angeles; the second is 2 December in UTC.
    upstream.model_rows = [
        {
            "MESSAGE_ID": name,
            "MESSAGE_TYPE": "RESPONSE",
            "MODEL_ID": "model",
            "TIME": stamp,
            "USER_ID": "bob",
            "USER_TYPE": "NATIVE",
            "APP_ID": "app-one",
            "TOKENS": 10,
            "COST_MICROS": 1000,
        }
        for name, stamp in [("morning", "2026-12-01 09:00:00"), ("evening", "2026-12-01 18:00:00")]
    ]
    return upstream


def la_app(path: Path, upstream: FakeSemoss, **extra: object) -> object:
    return create_platform_app(
        enabled=True,
        database_path=path,
        settings=PlatformSettings(
            base_url="https://semoss.example/Monolith", timezone="America/Los_Angeles"
        ),
        transport=httpx.MockTransport(upstream),
        now=lambda: NOW,
        spawn=lambda job: None,
        **extra,  # type: ignore[arg-type]
    )


def test_every_report_counts_the_days_people_see_in_semoss(tmp_path: Path) -> None:
    app = la_app(tmp_path / "ledger.db", la_upstream())
    with TestClient(app, base_url=ORIGIN) as client:  # type: ignore[arg-type]
        admin = login(client, "alice")
        spend = controls(
            budgets=[
                {
                    "id": "b1",
                    "name": "December 1",
                    "scope": {"kind": "deployment"},
                    "window": DAY,
                    "amount_usd": "1",
                    "basis": "semoss_recorded_model_cost",
                }
            ]
        ).definition.model_dump(mode="json")
        assert client.put("/platform/controls", json=spend, headers=admin).status_code == 200
        assert (
            client.post("/platform/sync/model", json={"window": DAY}, headers=admin).status_code
            == 200
        )
        assert client.get("/platform/session").json()["timezone"] == "America/Los_Angeles"
        status = client.get("/platform/status").json()
        assert status["timezone"] == "America/Los_Angeles"
        assert any("America/Los_Angeles" in note for note in status["notes"])

        usage = client.post(
            "/platform/usage?scope=shared",
            json={"window": DAY, "group_by": "day"},
            headers=admin,
        ).json()
        assert usage["total_events"] == 2
        assert [group["key"] for group in usage["groups"]] == [["2026-12-01"]]
        next_day = {"start": "2026-12-02", "end": "2026-12-03"}
        empty = client.post(
            "/platform/usage?scope=shared", json={"window": next_day}, headers=admin
        ).json()
        assert empty["total_events"] == 0

        home = client.post("/platform/workspace?scope=shared", json={"window": DAY}, headers=admin)
        timeline = home.json()["usage"]["timeline"]
        assert [point["day"] for point in timeline] == ["2026-12-01"]
        assert timeline[0]["totals"]["events"] == 2
        [budget] = home.json()["budgets"]
        assert budget["known_usd"] == "0.002"  # both calls fall in the budget's December 1

        report = client.post(
            "/platform/reports/run?scope=shared",
            json={
                "name": "By day",
                "source_id": "local",
                "window": DAY,
                "group_by": "day",
                "metrics": ["response_rows", "recorded_cost_usd"],
            },
            headers=admin,
        )
        assert report.status_code == 200, report.text
        assert [group["key"] for group in report.json()["groups"]] == [["2026-12-01"]]
        options = client.get("/platform/report-options?scope=shared").json()
        assert options["groups"]["day"] == "Day (America/Los_Angeles)"
        # NOW is 16:00 on 2 December in Los Angeles, so the default window ends on the 3rd.
        assert options["default"]["window"] == {"start": "2026-12-01", "end": "2026-12-03"}


def test_a_database_window_asks_for_the_utc_moments_the_local_days_begin_and_end() -> None:
    asked: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        asked.append(parse_qs(request.content.decode())["expression"][0])
        row = ["q1", "bob", "NATIVE", "db-1", "2026-12-01 09:00:00", None, 10, False]
        late = ["q2", "bob", "NATIVE", "db-1", "2026-12-02 07:59:00", None, 10, False]
        return httpx.Response(200, json=page([row, late] if len(asked) == 1 else []))

    connector = QueryConnector(
        source(timezone="America/Los_Angeles", page_size=2),
        transport=httpx.MockTransport(respond),
    )
    events = connector.fetch_queries(SyncWindow(start="2026-12-01", end="2026-12-02"), now=NOW)
    assert "START_TIME >= TIMESTAMP '2026-12-01 08:00:00'" in asked[0]
    assert "START_TIME < TIMESTAMP '2026-12-02 08:00:00'" in asked[0]
    assert [item.event_id for item in events] == ["q1", "q2"]  # 07:59 UTC is still 1 December


def test_a_database_row_outside_the_local_window_is_rejected_not_filed_under_another_day() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        outside = ["q3", "bob", "NATIVE", "db-1", "2026-12-02 08:00:00", None, 10, False]
        return httpx.Response(200, json=page([outside]))

    connector = QueryConnector(
        source(timezone="America/Los_Angeles", page_size=2),
        transport=httpx.MockTransport(respond),
    )
    try:
        connector.fetch_queries(SyncWindow(start="2026-12-01", end="2026-12-02"), now=NOW)
    except Exception as exc:
        assert "incompatible query metadata" in str(exc)
    else:
        raise AssertionError("a row on 2 December local time must not import into 1 December")


def test_bedrock_calls_are_compared_by_utc_day_whatever_zone_reports_use(tmp_path: Path) -> None:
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
        "TIME": "2026-12-01 18:00:00",  # 02:00 UTC on 2 December
    }
    upstream.model_rows = [
        {**common, "MESSAGE_ID": "in", "MESSAGE_TYPE": "INPUT", "TOKENS": 10},
        {**common, "MESSAGE_ID": "out", "MESSAGE_TYPE": "RESPONSE", "TOKENS": 5, "COST_MICROS": 1},
    ]
    stamp = "2026-12-02 02:00:03.100"
    log = [
        {"field": "@timestamp", "value": stamp},
        {"field": "requestId", "value": "req-1"},
        {"field": "modelId", "value": "anthropic.claude-sonnet-4-5-20250929-v1:0"},
        {"field": "inputTokens", "value": "10"},
        {"field": "outputTokens", "value": "5"},
    ]
    session = FakeSession(
        logs=FakeClient(
            start_query={"queryId": "q-1"},
            get_query_results={"status": "Complete", "results": [log]},
        )
    )
    settings = AwsSettings(
        enabled=True, regions=[REGION], bedrock_log_group="/aws/bedrock/invocations"
    )
    app = la_app(tmp_path / "ledger.db", upstream, aws=settings, aws_session=session)
    with TestClient(app, base_url=ORIGIN) as client:  # type: ignore[arg-type]
        admin = login(client, "alice")
        assert (
            client.post("/platform/sync/model", json={"window": DAY}, headers=admin).status_code
            == 200
        )
        utc_day = {"start": "2026-12-02", "end": "2026-12-03"}
        result = client.post(
            "/platform/aws/bedrock-calls",
            json={"window": utc_day, "tolerance_seconds": 30},
            headers=admin,
        )
        assert result.status_code == 200, result.text
        counts = result.json()["counts"]
        # The call is on 1 December for reports, but 2 December (UTC) for Bedrock's log.
        assert counts["matched"] == 1 and counts["semoss_only"] == 0
        previous = {"start": "2026-12-01", "end": "2026-12-02"}
        other = client.post(
            "/platform/aws/bedrock-calls",
            json={"window": previous, "tolerance_seconds": 30},
            headers=admin,
        ).json()["counts"]
        assert other["semoss_only"] == 0 and other["matched"] == 0


def test_run_out_dates_and_budget_windows_use_the_local_day() -> None:
    from semoss_cost.budgets import days_early, run_out_sentence

    # 03:00 UTC on 10 December is the evening of 9 December in Los Angeles.
    moment = datetime(2026, 12, 10, 3, 0, tzinfo=UTC)
    ends = date(2026, 12, 11)
    assert "2026-12-10 (UTC)" in run_out_sentence(moment, ends)
    assert "2026-12-09 (America/Los_Angeles)" in run_out_sentence(moment, ends, LA)
    # The window ends at local midnight (08:00 UTC), so it is 29 hours away: one whole day.
    assert days_early(moment, ends, LA) == 1 and days_early(moment, ends) == 0
