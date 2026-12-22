import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr
from test_platform_api import ORIGIN, FakeSemoss, login
from test_platform_series_forecast import FIRST, app_for

from semoss_cost.costing import CostEvent
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.semoss_usage import SyncWindow
from semoss_cost.snowflake_usage import (
    DAY_SQL,
    QUERY_SQL,
    SnowflakeCollector,
    SnowflakeError,
    SnowflakeSettings,
    SqlApiClient,
    compare_queries,
    parse_day_rows,
    parse_statements,
    totals_by_warehouse,
)

TOKEN = "snowflake-secret-token-value"
HANDLE = "01b2c3d4-0000-1111-2222-333344445555"
ID_A = "11111111-1111-4111-8111-111111111111"
ID_B = "22222222-2222-4222-8222-222222222222"
ID_C = "33333333-3333-4333-8333-333333333333"
WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))


def settings(**changes: Any) -> SnowflakeSettings:
    values: dict[str, Any] = {
        "enabled": True,
        "account": "org-acct",
        "warehouse": "REPORTING_WH",
        "token": SecretStr(TOKEN),
        "credit_usd": Decimal("3"),
    }
    return SnowflakeSettings(**{**values, **changes})


def day_row(
    *,
    day: str = "2026-10-01",
    warehouse: str | None = "WH1",
    compute: str | None = "2",
    cloud: str | None = "0.5",
    hours: str | None = "24",
) -> list[str | None]:
    return [day, warehouse, compute, cloud, hours]


def history_row(
    tag: str | None = f"semoss:{ID_A}",
    *,
    query_id: str | None = "01-query-1",
    start: str | None = "2026-12-01T10:00:01.000Z",
    elapsed: str | None = "250",
    status: str | None = "SUCCESS",
    credits: str | None = "0.01",
    acceleration: str | None = None,
    warehouse: str | None = "WH1",
) -> list[str | None]:
    return [
        query_id, tag, warehouse, start, "2026-12-01T10:00:02.000Z", elapsed, status, credits,
        acceleration,
    ]  # fmt: skip


def result(rows: list[Any], *, partitions: int = 1, status: int = 200) -> httpx.Response:
    return httpx.Response(
        status,
        json={
            "statementHandle": HANDLE,
            "resultSetMetaData": {"partitionInfo": [{"rowCount": 1}] * partitions},
            "data": rows,
        },
    )


class Account:
    """Plays the Snowflake SQL API: scripted answers, and a record of what was asked."""

    def __init__(self, *answers: Any) -> None:
        self.answers = list(answers)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        reply = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, httpx.Response):
            return reply
        return httpx.Response(200, json=reply)


def client_for(account: Account, **kwargs: Any) -> SqlApiClient:
    return SqlApiClient(settings(), httpx.MockTransport(account), **kwargs)


def test_settings_are_off_by_default_and_read_from_the_environment(tmp_path: Path) -> None:
    assert SnowflakeSettings.from_env({}).enabled is False
    base = {
        "SEMOSS_COST_SNOWFLAKE_ENABLED": "true",
        "SEMOSS_COST_SNOWFLAKE_ACCOUNT": "org-acct",
        "SEMOSS_COST_SNOWFLAKE_WAREHOUSE": "REPORTING_WH",
        "SEMOSS_COST_SNOWFLAKE_TOKEN": f" {TOKEN} ",
        "SEMOSS_COST_SNOWFLAKE_ROLE": "COST_READER",
        "SEMOSS_COST_SNOWFLAKE_CREDIT_USD": "2.5",
        "SEMOSS_COST_SNOWFLAKE_ENGINE_IDS": "db-1, db_2",
    }
    loaded = SnowflakeSettings.from_env(base)
    assert loaded.enabled and loaded.engine_ids == ["db-1", "db_2"]
    assert loaded.credit_usd == Decimal("2.5") and loaded.role == "COST_READER"
    assert loaded.token is not None and loaded.token.get_secret_value() == TOKEN
    assert TOKEN not in repr(loaded) and TOKEN not in loaded.model_dump_json()
    assert loaded.base_url == "https://org-acct.snowflakecomputing.com"
    file = tmp_path / "token"
    file.write_text(f"{TOKEN}\n")
    without = {k: v for k, v in base.items() if k != "SEMOSS_COST_SNOWFLAKE_TOKEN"}
    from_file = SnowflakeSettings.from_env(
        {**without, "SEMOSS_COST_SNOWFLAKE_TOKEN_FILE": str(file)}
    )
    assert from_file.token is not None and from_file.token.get_secret_value() == TOKEN
    no_price = {k: v for k, v in base.items() if k != "SEMOSS_COST_SNOWFLAKE_CREDIT_USD"}
    assert SnowflakeSettings.from_env(no_price).credit_usd is None


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"SEMOSS_COST_SNOWFLAKE_ENABLED": "yes"}, "must be true or false"),
        ({"SEMOSS_COST_SNOWFLAKE_TOKEN": ""}, "Set SEMOSS_COST_SNOWFLAKE_TOKEN"),
        ({"SEMOSS_COST_SNOWFLAKE_TOKEN_FILE": "x"}, "only one of"),
        ({"SEMOSS_COST_SNOWFLAKE_ACCOUNT": ""}, "ACCOUNT and"),
        ({"SEMOSS_COST_SNOWFLAKE_ACCOUNT": "evil.example/x"}, "String should match"),
        ({"SEMOSS_COST_SNOWFLAKE_WAREHOUSE": "a b; DROP"}, "String should match"),
        ({"SEMOSS_COST_SNOWFLAKE_TOKEN_TYPE": "KEYPAIR_JWT"}, "TOKEN_TYPE must be one of"),
        ({"SEMOSS_COST_SNOWFLAKE_CREDIT_USD": "cheap"}, "must be a number"),
        ({"SEMOSS_COST_SNOWFLAKE_CREDIT_USD": "-1"}, "greater than 0"),
        ({"SEMOSS_COST_SNOWFLAKE_ENGINE_IDS": "a b"}, "String should match"),
    ],
)
def test_bad_settings_are_refused(changes: dict[str, str], message: str) -> None:
    env = {
        "SEMOSS_COST_SNOWFLAKE_ENABLED": "true",
        "SEMOSS_COST_SNOWFLAKE_ACCOUNT": "org-acct",
        "SEMOSS_COST_SNOWFLAKE_WAREHOUSE": "REPORTING_WH",
        "SEMOSS_COST_SNOWFLAKE_TOKEN": TOKEN,
        **changes,
    }
    with pytest.raises(ValueError, match=message):
        SnowflakeSettings.from_env(env)
    with pytest.raises(ValueError, match="needs an account"):
        SnowflakeSettings(enabled=True)


def test_day_rows_become_lines_and_dollars_need_a_stated_price() -> None:
    lines, notes = parse_day_rows(
        [
            day_row(),
            day_row(day="2026-10-02", cloud=None),
            day_row(day="2026-10-03", compute="-1"),
            day_row(day="bad"),
            day_row(warehouse=None),
            ["short"],
        ],
        Decimal("3"),
    )
    assert len(lines) == 2 and "4 result rows" in notes[0]
    first = lines[0]
    assert first.credits == Decimal("2.5") and first.amount_usd == Decimal("7.5")
    assert "2.5 credits x $3 per credit" == first.formula and first.note is None
    assert lines[1].credits_cloud_services == 0 and lines[1].amount_usd == Decimal("6")
    unpriced, _ = parse_day_rows([day_row()], None)
    assert unpriced[0].amount_usd is None and "no price per credit" in str(unpriced[0].note)
    totals = totals_by_warehouse(unpriced)
    assert totals == {"WH1": (Decimal("2.5"), None, 24)}
    assert totals_by_warehouse(lines)["WH1"] == (Decimal("4.5"), Decimal("13.5"), 48)


def test_history_rows_keep_only_semoss_tags_and_read_no_statement_text() -> None:
    statements, unreadable = parse_statements(
        [
            history_row(acceleration="0.002"),
            history_row(None),
            history_row("semoss:not-a-uuid"),
            history_row(f"semoss:{ID_B}", credits=None, status=None, elapsed="-5"),
            history_row(f"semoss:{ID_C}", start="never"),
            history_row(f"semoss:{ID_C}", credits="x"),
            ["short"],
        ]
    )
    assert unreadable == 4 and len(statements) == 3
    assert statements[0].credits == Decimal("0.01")
    assert statements[0].acceleration_credits == Decimal("0.002")
    assert statements[1].credits is None and statements[1].status == "unknown"
    assert statements[1].elapsed_ms is None
    for sql in (DAY_SQL, QUERY_SQL):
        assert "QUERY_TEXT" not in sql and "USER_NAME" not in sql


def test_a_finished_statement_sends_the_token_only_as_a_header() -> None:
    account = Account(result([day_row()]))
    client = client_for(account)
    found = SnowflakeCollector(settings(), client).collect(WINDOW)
    assert len(found.lines) == 1
    [request] = account.requests
    assert request.method == "POST" and request.url.path == "/api/v2/statements"
    assert request.headers["authorization"] == f"Bearer {TOKEN}"
    assert request.headers["x-snowflake-authorization-token-type"] == "PROGRAMMATIC_ACCESS_TOKEN"
    body = json.loads(request.content)
    assert body["warehouse"] == "REPORTING_WH" and "role" not in body
    assert body["bindings"] == {
        "1": {"type": "TEXT", "value": "2026-12-01"},
        "2": {"type": "TEXT", "value": "2026-12-02"},
    }
    assert body["parameters"] == {"TIMEZONE": "UTC"}
    assert TOKEN not in body["statement"] and "SELECT" in body["statement"]
    assert any("sync a recent day again" in note for note in found.notes)
    client.close()


def test_the_role_is_sent_when_set_and_missing_price_is_said() -> None:
    account = Account(result([day_row()]))
    configured = settings(role="COST_READER", credit_usd=None, token_type="OAUTH")
    client = SqlApiClient(configured, httpx.MockTransport(account))
    found = SnowflakeCollector(configured, client).collect(WINDOW)
    assert json.loads(account.requests[0].content)["role"] == "COST_READER"
    assert account.requests[0].headers["x-snowflake-authorization-token-type"] == "OAUTH"
    assert found.lines[0].amount_usd is None
    assert any("No price per credit" in note for note in found.notes)
    empty = Account(result([]))
    nothing = SnowflakeCollector(settings(), client_for(empty)).collect(WINDOW)
    assert nothing.lines == [] and any("no warehouse usage" in n for n in nothing.notes)


def test_a_running_statement_is_polled_and_extra_partitions_are_followed() -> None:
    account = Account(
        httpx.Response(202, json={"statementHandle": HANDLE}),
        httpx.Response(202, json={"statementHandle": HANDLE}),
        result([day_row()], partitions=2),
        httpx.Response(200, json={"data": [day_row(day="2026-10-02")]}),
    )
    pauses: list[float] = []
    rows = client_for(account, sleep=pauses.append).query("SELECT 1", [])
    assert len(rows) == 2 and len(pauses) == 2
    assert [r.method for r in account.requests] == ["POST", "GET", "GET", "GET"]
    assert account.requests[-1].url.params["partition"] == "1"


def test_a_statement_that_runs_too_long_is_cancelled() -> None:
    account = Account(httpx.Response(202, json={"statementHandle": HANDLE}))
    ticks = iter(range(0, 10_000, 100))
    with pytest.raises(SnowflakeError, match="cancelled"):
        client_for(account, sleep=lambda _: None, clock=lambda: float(next(ticks))).query("S", [])
    assert account.requests[-1].url.path.endswith("/cancel")
    pending = httpx.Response(202, json={"statementHandle": HANDLE})
    failing = Account(pending, pending, pending, httpx.ConnectError("down"))
    ticks = iter(range(0, 10_000, 100))
    with pytest.raises(SnowflakeError, match="cancelled"):
        client_for(failing, sleep=lambda _: None, clock=lambda: float(next(ticks))).query("S", [])


@pytest.mark.parametrize(
    ("reply", "message"),
    [
        (
            httpx.Response(401, json={"code": "390303", "message": TOKEN}),
            r"HTTP 401 \(code 390303\)",
        ),
        (httpx.Response(422, text="<html>nope " + TOKEN + "</html>"), "HTTP 422"),
        (httpx.Response(500, json={"code": "x"}), "HTTP 500"),
        (httpx.Response(302, headers={"location": "https://evil.example/"}), "redirect"),
        (httpx.Response(200, text="not json"), "cannot read"),
        (httpx.Response(200, json=[1]), "cannot read"),
        (httpx.Response(200, json={"data": []}), "did not name"),
        (httpx.Response(200, json={"statementHandle": "../x"}), "did not name"),
        (httpx.Response(200, json={"statementHandle": HANDLE, "data": "no"}), "cannot read"),
        (httpx.ConnectError("boom " + TOKEN), "Could not reach Snowflake"),
    ],
)
def test_failures_are_safe_to_show_and_never_carry_the_token(reply: Any, message: str) -> None:
    with pytest.raises(SnowflakeError, match=message) as caught:
        client_for(Account(reply)).query("SELECT 1", [])
    assert TOKEN not in str(caught.value)


def test_a_result_with_too_many_rows_or_parts_is_refused() -> None:
    many = [day_row()] * 20_001
    with pytest.raises(SnowflakeError, match="more than 20000 rows"):
        client_for(Account(result(many))).query("S", [])
    account = Account(result([day_row()], partitions=51), httpx.Response(200, json={"data": []}))
    with pytest.raises(SnowflakeError, match="more parts"):
        client_for(account).query("S", [])


def event(
    query_id: str,
    *,
    database: str = "db-1",
    minute: int = 0,
    failed: bool | None = False,
    day: int = 1,
) -> CostEvent:
    return CostEvent(
        event_id=query_id,
        kind="database",
        resource_id=database,
        occurred_at=datetime(2026, 12, day, 10, minute, tzinfo=UTC),
        duration_ms=100,
        failed=failed,
    )


def compare(events: list[CostEvent], rows: list[list[str | None]], **kwargs: Any) -> Any:
    statements, _ = parse_statements(rows)
    options: dict[str, Any] = {
        "window": WINDOW,
        "engine_ids": {"db-1"},
        "credit_usd": Decimal("3"),
        "tolerance_seconds": 120,
    }
    return compare_queries(events, statements, **{**options, **kwargs})


def by_status(found: Any) -> dict[str, list[Any]]:
    out: dict[str, list[Any]] = {}
    for item in found.rows:
        out.setdefault(item.status, []).append(item)
    return out


def test_a_tagged_statement_matches_and_carries_snowflakes_own_credits() -> None:
    found = compare([event(ID_A)], [history_row(acceleration="0.002")])
    [row] = by_status(found)["matched"]
    assert row.credits == Decimal("0.012") and row.amount_usd == Decimal("0.036")
    assert row.start_gap_seconds == Decimal("1.0") and row.query_id == "01-query-1"
    assert found.summary == {"matched": 1}
    assert any("Snowflake's own attribution" in note for note in found.notes)
    no_price = by_status(compare([event(ID_A)], [history_row()], credit_usd=None))["matched"][0]
    assert no_price.credits == Decimal("0.01") and no_price.amount_usd is None


def test_credits_that_have_not_posted_are_said_to_be_missing_not_zero() -> None:
    [row] = by_status(compare([event(ID_A)], [history_row(credits=None)]))["matched"]
    assert row.credits is None and row.amount_usd is None
    assert "has not attributed credits" in row.detail


def test_a_difference_in_start_or_outcome_is_flagged_not_hidden() -> None:
    far = history_row(start="2026-12-01T10:30:00.000Z")
    [late] = by_status(compare([event(ID_A)], [far]))["differs"]
    assert "apart" in late.detail
    [failed_here] = by_status(compare([event(ID_A, failed=True)], [history_row()]))["differs"]
    assert "SEMOSS says it failed" in failed_here.detail
    [failed_there] = by_status(compare([event(ID_A)], [history_row(status="FAIL")]))["differs"]
    assert "Snowflake says it failed" in failed_there.detail
    unknown = compare([event(ID_A, failed=True)], [history_row(status="RUNNING")])
    assert list(by_status(unknown)) == ["matched"]


def test_every_other_status_says_what_is_missing() -> None:
    found = compare(
        [event(ID_A), event(ID_B), event(ID_C, database="db-9")],
        [
            history_row(f"semoss:{ID_B}", query_id="q-b1"),
            history_row(f"semoss:{ID_B}", query_id="q-b2"),
            history_row(f"semoss:{ID_C}", query_id="q-c"),
            history_row(f"semoss:{'4' * 8}-4444-4444-8444-{'4' * 12}", query_id="q-d"),
        ],
    )
    groups = by_status(found)
    assert [r.semoss_query_id for r in groups["semoss_only"]] == [ID_A]
    assert [r.semoss_query_id for r in groups["duplicate_tag"]] == [ID_B]
    assert {r.query_id for r in groups["snowflake_only"]} == {"q-c", "q-d"}
    reasons = {r.query_id: r.detail for r in groups["snowflake_only"]}
    assert "not listed as Snowflake" in reasons["q-c"] and "no SEMOSS row" in reasons["q-d"]
    assert [r.status for r in found.rows][0] == "duplicate_tag"  # problems come first


def test_without_listed_engines_only_tagged_statements_are_compared_and_it_says_so() -> None:
    found = compare([event(ID_A), event(ID_B)], [history_row()], engine_ids=set())
    assert found.summary == {"matched": 1}
    assert any("SEMOSS_COST_SNOWFLAKE_ENGINE_IDS" in note for note in found.notes)


def test_only_events_in_the_window_and_of_kind_database_count() -> None:
    other = CostEvent(
        event_id=ID_B,
        kind="model",
        resource_id="db-1",
        occurred_at=datetime(2026, 12, 1, tzinfo=UTC),
    )
    found = compare([event(ID_A, day=5), other], [])
    assert found.rows == [] and found.rows_total == 0


def test_a_long_list_is_cut_but_counted() -> None:
    events = [event(f"{i:08d}-1111-4111-8111-111111111111") for i in range(205)]
    found = compare(events, [])
    assert len(found.rows) == 200 and found.rows_total == 205
    assert found.summary == {"semoss_only": 205}


def test_unreadable_history_rows_are_counted_in_a_note() -> None:
    reply = result([history_row(), ["short"]])
    client = client_for(Account(reply))
    statements, notes = SnowflakeCollector(settings(), client).statements(WINDOW)
    assert len(statements) == 1 and "1 Snowflake history rows" in notes[0]


def app_at_december(tmp_path: Path, account: Account, **changes: Any) -> Any:
    return create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: datetime(2026, 12, 3, tzinfo=UTC),
        snowflake=settings(engine_ids=["db-1"], **changes),
        snowflake_transport=httpx.MockTransport(account),
    )


def test_the_routes_sync_estimate_and_compare_without_leaking_the_token(tmp_path: Path) -> None:
    usage = result([day_row(day="2026-12-01", warehouse="WH1")])
    tagged = result([history_row(f"semoss:{ID_A}")])
    account = Account(usage, tagged)
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    with TestClient(app_at_december(tmp_path, account), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        status = client.get("/platform/snowflake/status", headers=auth).json()
        assert status["enabled"] and status["credit_price_set"] and status["last_sync_at"] is None
        assert status["host"] == "org-acct.snowflakecomputing.com"
        synced = client.post("/platform/snowflake/sync", json={"window": window}, headers=auth)
        assert synced.status_code == 200, synced.text
        assert synced.json()["lines"] == 1 and synced.json()["priced_lines"] == 1
        assert client.post(
            "/platform/sync/database", json={"window": window}, headers=auth
        ).is_success
        estimates = client.post("/platform/snowflake/estimates", json=window, headers=auth).json()
        assert estimates["totals"]["WH1"] == {
            "credits": "2.5",
            "known_usd": "7.500000",
            "hours_metered": 24,
        }
        assert estimates["days_with_usage"] == 1 and estimates["days_in_window"] == 1
        status = client.get("/platform/snowflake/status", headers=auth).json()
        assert status["last_result"]["lines"] == 1 and status["days_covered"] == [
            "2026-12-01",
            "2026-12-01",
        ]
        response = client.post("/platform/snowflake/queries", json={"window": window}, headers=auth)
        assert response.status_code == 200, response.text
        body = response.json()
        # The fake SEMOSS ids are not UUIDs, so its two queries have no tagged statement.
        assert body["summary"] == {"semoss_only": 2, "snowflake_only": 1}
        assert TOKEN not in response.text and TOKEN not in synced.text


def test_the_routes_are_admin_only_off_unless_enabled_and_report_failures(tmp_path: Path) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    failing = Account(httpx.Response(401, json={"code": "390303"}))
    with TestClient(app_at_december(tmp_path, failing), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        for path, body in (
            ("sync", {"window": window}),
            ("queries", {"window": window}),
        ):
            response = client.post(f"/platform/snowflake/{path}", json=body, headers=admin)
            assert response.status_code == 502 and "HTTP 401" in response.text
            assert TOKEN not in response.text
        assert (
            client.post(
                "/platform/snowflake/queries",
                json={"window": window, "tolerance_seconds": 0},
                headers=admin,
            ).status_code
            == 422
        )
        reader = login(client, "bob")
        for method, path in (
            ("get", "status"),
            ("post", "sync"),
            ("post", "estimates"),
            ("post", "queries"),
        ):
            sent = getattr(client, method)(
                f"/platform/snowflake/{path}",
                headers=reader,
                **({"json": {"window": window}} if method == "post" else {}),
            )
            assert sent.status_code == 403, path
    plain = create_platform_app(
        enabled=True,
        database_path=tmp_path / "other.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: datetime(2026, 12, 3, tzinfo=UTC),
        snowflake=SnowflakeSettings(),
    )
    with TestClient(plain, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.get("/platform/snowflake/status", headers=admin).json() == {"enabled": False}
        bodies: list[tuple[str, dict[str, Any]]] = [
            ("sync", {"window": window}),
            ("estimates", dict(window)),
            ("queries", {"window": window}),
        ]
        for path, body in bodies:
            sent = client.post(f"/platform/snowflake/{path}", json=body, headers=admin)
            assert sent.status_code == 404, path


def test_the_forecast_adds_a_series_per_warehouse_and_notes_unpriced_days(tmp_path: Path) -> None:
    from datetime import timedelta

    rows = [
        day_row(day=(FIRST + timedelta(days=i)).isoformat(), warehouse="WH1", compute="1")
        for i in range(30)
    ]
    account = Account(result(rows))
    snow = settings(engine_ids=["db-1"])
    app = app_for(
        tmp_path, FakeSemoss(), snowflake=snow, snowflake_transport=httpx.MockTransport(account)
    )
    window = {"start": FIRST.isoformat(), "end": (FIRST + timedelta(days=30)).isoformat()}
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        assert client.post(
            "/platform/snowflake/sync", json={"window": window}, headers=auth
        ).is_success
        body = client.post("/platform/forecast/series", json={"horizon_days": 7}, headers=auth)
        assert body.status_code == 200, body.text
        found = {s["id"]: s for s in body.json()["series"]}
        series = found["snowflake:WH1"]
        assert series["basis"] == "snowflake_usage_estimate" and "estimate" in series["basis_text"]
    unpriced = Account(result([day_row(day=FIRST.isoformat(), warehouse="WH2")]))
    (tmp_path / "unpriced").mkdir()
    app = app_for(
        tmp_path / "unpriced",
        FakeSemoss(),
        snowflake=settings(credit_usd=None),
        snowflake_transport=httpx.MockTransport(unpriced),
    )
    window = {"start": FIRST.isoformat(), "end": (FIRST + timedelta(days=1)).isoformat()}
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        assert client.post(
            "/platform/snowflake/sync", json={"window": window}, headers=auth
        ).is_success
        body = client.post(
            "/platform/forecast/series", json={"horizon_days": 7}, headers=auth
        ).json()
        assert any("no dollar figure" in note for note in body["notes"])
