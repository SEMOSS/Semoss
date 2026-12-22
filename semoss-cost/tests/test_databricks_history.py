import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from test_databricks_usage import TOKEN, Warehouse, answer, client_for, row, settings
from test_platform_api import ORIGIN, FakeSemoss, login

from semoss_cost.costing import CostEvent
from semoss_cost.databricks_history import (
    HistoryFetch,
    HistoryReader,
    WarehouseDay,
    compare_queries,
    warehouse_day_costs,
)
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.semoss_usage import SyncWindow

WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))
ID_A = "11111111-1111-4111-8111-111111111111"
ID_B = "22222222-2222-4222-8222-222222222222"
ID_C = "33333333-3333-4333-8333-333333333333"


def event(
    query_id: str,
    *,
    database: str = "db-1",
    minute: int = 0,
    duration: int | None = 100,
    failed: bool | None = False,
) -> CostEvent:
    return CostEvent(
        event_id=query_id,
        kind="database",
        resource_id=database,
        occurred_at=datetime(2026, 12, 1, 10, minute, tzinfo=UTC),
        duration_ms=duration,
        failed=failed,
    )


def statement(
    query_id: str,
    *,
    sid: str = "stmt-1",
    minute: int = 0,
    second: int = 1,
    duration: int | None = 250,
    status: str = "FINISHED",
    warehouse: str | None = "wh-1",
) -> list[str | None]:
    return [
        sid, "111", warehouse, f"2026-12-01T10:{minute:02d}:{second:02d}Z",
        f"2026-12-01T10:{minute:02d}:{second + 1:02d}Z",
        None if duration is None else str(duration), status, query_id,
    ]  # fmt: skip


def fetch(*rows: list[str | None], days: list[WarehouseDay] | None = None) -> HistoryFetch:
    reader = HistoryReader(settings(), None)  # type: ignore[arg-type]
    statements = [s for s in (reader._statement(r) for r in rows) if s is not None]
    return HistoryFetch(statements=statements, warehouse_days=days or [])


def compare(events: list[CostEvent], history: HistoryFetch, **kwargs: Any) -> Any:
    options: dict[str, Any] = {
        "window": WINDOW,
        "engine_ids": {"db-1"},
        "costs": {},
        "tolerance_seconds": 120,
    }
    return compare_queries(events, history, **{**options, **kwargs})


def by_status(result: Any) -> dict[str, list[Any]]:
    out: dict[str, list[Any]] = {}
    for item in result.rows:
        out.setdefault(item.status, []).append(item)
    return out


def test_a_tagged_statement_matches_its_semoss_query_and_gets_a_time_share_of_cost() -> None:
    day = date(2026, 12, 1)
    history = fetch(
        statement(ID_A, sid="s-a", duration=250),
        days=[WarehouseDay(warehouse_id="wh-1", day=day, statements=3, total_ms=1000)],
    )
    result = compare([event(ID_A)], history, costs={("wh-1", day): Decimal("10")})
    [matched] = by_status(result)["matched"]
    assert result.summary == {"matched": 1}
    assert matched.statement_id == "s-a" and matched.start_gap_seconds == Decimal("1.0")
    assert matched.allocated_usd == Decimal("2.5000")
    assert "ids agree" in matched.detail
    assert any("split by elapsed time" in note for note in result.notes)


def test_a_difference_in_start_or_outcome_is_flagged_not_hidden() -> None:
    late = statement(ID_A, minute=30)
    failed_there = statement(ID_B, sid="s-b", status="FAILED")
    result = compare(
        [event(ID_A), event(ID_B, failed=False)],
        fetch(late, failed_there),
    )
    rows = {r.semoss_query_id: r for r in result.rows}
    assert rows[ID_A].status == "differs" and "apart" in rows[ID_A].detail
    assert rows[ID_B].status == "differs" and "Databricks says it failed" in rows[ID_B].detail
    swapped = compare([event(ID_A, failed=True)], fetch(statement(ID_A)))
    assert "SEMOSS says it failed" in swapped.rows[0].detail
    unknown = compare([event(ID_A, failed=None)], fetch(statement(ID_A, status="FAILED")))
    assert unknown.rows[0].status == "matched"


def test_every_other_status_says_what_is_missing() -> None:
    result = compare(
        [event(ID_A), event(ID_B, database="db-2"), event(ID_C)],
        fetch(
            statement("44444444-4444-4444-8444-444444444444", sid="s-x"),
            statement(ID_C, sid="s-c1"),
            statement(ID_C, sid="s-c2"),
            statement(ID_B, sid="s-b"),
        ),
    )
    grouped = by_status(result)
    assert [r.semoss_query_id for r in grouped["semoss_only"]] == [ID_A]
    assert (
        "history lags" in grouped["semoss_only"][0].detail
        or "lags" in grouped["semoss_only"][0].detail
    )
    assert [r.semoss_query_id for r in grouped["duplicate_tag"]] == [ID_C]
    unknown = {r.statement_id: r for r in grouped["databricks_only"]}
    assert "no SEMOSS row with this id" in unknown["s-x"].detail
    assert "not listed as Databricks" in unknown["s-b"].detail
    assert [r.status for r in result.rows][:2] == ["duplicate_tag", "databricks_only"]


def test_without_listed_engines_only_tagged_statements_are_compared_and_it_says_so() -> None:
    result = compare([event(ID_A), event(ID_C)], fetch(statement(ID_A)), engine_ids=set())
    assert result.summary == {"matched": 1}
    assert any("SEMOSS_COST_DATABRICKS_ENGINE_IDS" in note for note in result.notes)


def test_a_share_of_cost_is_never_invented() -> None:
    day = date(2026, 12, 1)
    history = fetch(
        statement(ID_A),
        statement(ID_B, sid="s-b", warehouse=None),
        days=[WarehouseDay(warehouse_id="wh-1", day=day, statements=1, total_ms=250)],
    )

    def mine(result: Any, query_id: str) -> Any:
        return next(r for r in result.rows if r.semoss_query_id == query_id and r.semoss_started_at)

    nothing = mine(compare([event(ID_A)], history), ID_A)
    assert nothing.allocated_usd is None and "No Databricks cost is synced" in nothing.detail
    unpriced = mine(compare([event(ID_A)], history, costs={("wh-1", day): None}), ID_A)
    assert unpriced.allocated_usd is None and "unpriced line" in unpriced.detail
    no_warehouse = mine(compare([event(ID_B)], history, costs={("wh-1", day): Decimal(5)}), ID_B)
    assert no_warehouse.allocated_usd is None


def test_warehouse_day_cost_is_unavailable_if_any_line_is_unpriced() -> None:
    d1, d2 = date(2026, 12, 1), date(2026, 12, 2)
    costs = warehouse_day_costs(
        [
            ("wh-1", d1, Decimal("1.5")),
            ("wh-1", d1, Decimal("2")),
            ("wh-1", d2, Decimal("1")),
            ("wh-1", d2, None),
            (None, d1, Decimal("9")),
        ]
    )
    assert costs == {("wh-1", d1): Decimal("3.5"), ("wh-1", d2): None}


def test_only_events_in_the_window_and_of_kind_database_count() -> None:
    outside = event(ID_A).model_copy(update={"occurred_at": datetime(2026, 12, 5, tzinfo=UTC)})
    model = event(ID_B).model_copy(update={"kind": "model"})
    result = compare([outside, model], fetch())
    assert result.rows == [] and result.rows_total == 0


def test_the_reader_runs_two_read_only_queries_without_statement_text() -> None:
    warehouse = Warehouse(
        answer("SUCCEEDED", rows=[statement(ID_A), ["short"], statement(ID_B, sid="")]),
        answer(
            "SUCCEEDED", rows=[["wh-1", "2026-12-01", "3", "1000"], ["bad"], ["w", "x", "1", "1"]]
        ),
    )
    result = HistoryReader(settings(workspace_ids=["111"]), client_for(warehouse)).read(WINDOW)
    assert [s.semoss_query_id for s in result.statements] == [ID_A]
    assert [(d.warehouse_id, d.total_ms) for d in result.warehouse_days] == [("wh-1", 1000)]
    assert any("4 Databricks history rows could not be read" in n for n in result.notes)
    texts = [json.loads(r.content)["statement"] for r in warehouse.requests]
    assert len(texts) == 2 and all("system.query.history" in t for t in texts)
    assert all("statement_text" not in t and "executed_by" not in t for t in texts)
    assert all("IN (111)" in t for t in texts)
    assert TOKEN not in " ".join(texts)


def test_engine_ids_come_from_the_environment_and_are_validated() -> None:
    env = {
        "SEMOSS_COST_DATABRICKS_ENABLED": "true",
        "SEMOSS_COST_DATABRICKS_HOST": "https://adb-1.example.net",
        "SEMOSS_COST_DATABRICKS_WAREHOUSE_ID": "abc123def456",
        "SEMOSS_COST_DATABRICKS_TOKEN": TOKEN,
        "SEMOSS_COST_DATABRICKS_ENGINE_IDS": "db-1, db_2",
    }
    from semoss_cost.databricks_usage import DatabricksSettings

    assert DatabricksSettings.from_env(env).engine_ids == ["db-1", "db_2"]
    with pytest.raises(ValueError, match="String should match"):
        DatabricksSettings.from_env({**env, "SEMOSS_COST_DATABRICKS_ENGINE_IDS": "a b"})


def app_at_december(tmp_path: Path, warehouse: Warehouse, **changes: Any) -> Any:
    return create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: datetime(2026, 12, 3, tzinfo=UTC),
        databricks=settings(engine_ids=["db-1"], **changes),
        databricks_transport=httpx.MockTransport(warehouse),
    )


def test_the_route_compares_synced_queries_with_databricks_history(tmp_path: Path) -> None:
    usage = answer(
        "SUCCEEDED",
        rows=[row(day="2026-12-01", warehouse="wh-1", quantity="10", amount="8")],
    )
    tagged = answer(
        "SUCCEEDED",
        rows=[
            [
                "stmt-9", "111", "wh-1", "2026-12-01T00:00:01Z", "2026-12-01T00:00:02Z",
                "250", "FINISHED", "alice-query",
            ]
        ],
    )  # fmt: skip
    totals = answer("SUCCEEDED", rows=[["wh-1", "2026-12-01", "2", "1000"]])
    warehouse = Warehouse(usage, tagged, totals)
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    with TestClient(app_at_december(tmp_path, warehouse), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        for path, body in (
            ("databricks/sync", {"window": window}),
            ("sync/database", {"window": window}),
        ):
            assert client.post(f"/platform/{path}", json=body, headers=auth).status_code == 200
        response = client.post(
            "/platform/databricks/queries", json={"window": window}, headers=auth
        )
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["summary"] == {"matched": 1, "semoss_only": 1}
        rows = {r["semoss_query_id"]: r for r in body["rows"]}
        assert rows["alice-query"]["statement_id"] == "stmt-9"
        assert Decimal(rows["alice-query"]["allocated_usd"]) == Decimal("2.0000")
        assert rows["bob-query"]["status"] == "semoss_only"
        assert TOKEN not in response.text


def test_the_queries_route_is_admin_only_off_unless_enabled_and_reports_failures(
    tmp_path: Path,
) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    failing = Warehouse(httpx.Response(403, json={"error_code": "PERMISSION_DENIED"}))
    with TestClient(app_at_december(tmp_path, failing), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        response = client.post(
            "/platform/databricks/queries", json={"window": window}, headers=admin
        )
        assert response.status_code == 502 and "PERMISSION_DENIED" in response.text
        assert TOKEN not in response.text
        assert (
            client.post(
                "/platform/databricks/queries",
                json={"window": window, "tolerance_seconds": 0},
                headers=admin,
            ).status_code
            == 422
        )
        reader = login(client, "bob")
        assert (
            client.post(
                "/platform/databricks/queries", json={"window": window}, headers=reader
            ).status_code
            == 403
        )
    plain = create_platform_app(
        enabled=True,
        database_path=tmp_path / "other.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: datetime(2026, 12, 3, tzinfo=UTC),
    )
    with TestClient(plain, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert (
            client.post(
                "/platform/databricks/queries", json={"window": window}, headers=admin
            ).status_code
            == 404
        )
