import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr
from test_platform_api import ORIGIN, FakeSemoss, login
from test_platform_series_forecast import FIRST, TODAY, app_for

from semoss_cost.databricks_usage import (
    COLUMNS,
    DatabricksCollector,
    DatabricksError,
    DatabricksSettings,
    SqlStatementClient,
    parse_rows,
    usage_statement,
)
from semoss_cost.semoss_usage import SyncWindow

TOKEN = "dapi-secret-token-value"
HOST = "https://adb-1.example.net"


def settings(**changes: Any) -> DatabricksSettings:
    values: dict[str, Any] = {
        "enabled": True,
        "host": HOST,
        "warehouse_id": "abc123def456",
        "token": SecretStr(TOKEN),
    }
    return DatabricksSettings(**{**values, **changes})


def row(
    *,
    day: str = "2026-10-01",
    sku: str = "PREMIUM_SQL_PRO_COMPUTE_US_EAST_N_VIRGINIA",
    product: str = "SQL",
    warehouse: str | None = "wh-1",
    endpoint: str | None = None,
    quantity: str = "10",
    amount: str | None = "5.5",
    usage_rows: str = "2",
    joined_rows: str = "2",
    unpriced: str = "0",
    currency: str = "USD",
) -> list[str | None]:
    return [
        day, "111", sku, product, warehouse, endpoint, "DBU", quantity, amount,
        usage_rows, joined_rows, unpriced, currency, currency,
    ]  # fmt: skip


def test_settings_are_off_by_default_and_read_from_the_environment(tmp_path: Path) -> None:
    assert DatabricksSettings.from_env({}).enabled is False
    base = {
        "SEMOSS_COST_DATABRICKS_ENABLED": "true",
        "SEMOSS_COST_DATABRICKS_HOST": HOST,
        "SEMOSS_COST_DATABRICKS_WAREHOUSE_ID": "abc123def456",
        "SEMOSS_COST_DATABRICKS_TOKEN": f" {TOKEN} ",
        "SEMOSS_COST_DATABRICKS_WORKSPACE_IDS": "111, 222",
    }
    loaded = DatabricksSettings.from_env(base)
    assert loaded.enabled and loaded.workspace_ids == ["111", "222"]
    assert loaded.token is not None and loaded.token.get_secret_value() == TOKEN
    assert TOKEN not in repr(loaded) and TOKEN not in loaded.model_dump_json()
    file = tmp_path / "token"
    file.write_text(f"{TOKEN}\n")
    without = {k: v for k, v in base.items() if k != "SEMOSS_COST_DATABRICKS_TOKEN"}
    from_file = DatabricksSettings.from_env(
        {**without, "SEMOSS_COST_DATABRICKS_TOKEN_FILE": str(file)}
    )
    assert from_file.token is not None and from_file.token.get_secret_value() == TOKEN


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"SEMOSS_COST_DATABRICKS_ENABLED": "yes"}, "must be true or false"),
        ({"SEMOSS_COST_DATABRICKS_TOKEN": ""}, "Set SEMOSS_COST_DATABRICKS_TOKEN"),
        ({"SEMOSS_COST_DATABRICKS_TOKEN_FILE": "x"}, "only one of"),
        ({"SEMOSS_COST_DATABRICKS_HOST": ""}, "HOST and"),
        ({"SEMOSS_COST_DATABRICKS_HOST": "http://adb.example.net"}, "HTTPS workspace URL"),
        ({"SEMOSS_COST_DATABRICKS_HOST": "https://u:p@adb.example.net"}, "HTTPS workspace URL"),
        ({"SEMOSS_COST_DATABRICKS_HOST": "https://adb.example.net/sql"}, "HTTPS workspace URL"),
        ({"SEMOSS_COST_DATABRICKS_WORKSPACE_IDS": "1; DROP TABLE x"}, "String should match"),
        ({"SEMOSS_COST_DATABRICKS_WAREHOUSE_ID": "a b"}, "String should match"),
    ],
)
def test_bad_settings_are_refused(changes: dict[str, str], message: str) -> None:
    env = {
        "SEMOSS_COST_DATABRICKS_ENABLED": "true",
        "SEMOSS_COST_DATABRICKS_HOST": HOST,
        "SEMOSS_COST_DATABRICKS_WAREHOUSE_ID": "abc123def456",
        "SEMOSS_COST_DATABRICKS_TOKEN": TOKEN,
        **changes,
    }
    with pytest.raises(ValueError, match=message):
        DatabricksSettings.from_env(env)


def test_a_loopback_http_host_and_a_trailing_slash_are_accepted() -> None:
    assert settings(host="http://127.0.0.1:9").base_url == "http://127.0.0.1:9"
    assert settings(host=f"{HOST}/").base_url == HOST
    with pytest.raises(ValueError, match="needs a host"):
        DatabricksSettings(enabled=True)


def test_the_statement_filters_workspaces_only_with_validated_ids() -> None:
    assert "workspace_id IN" not in usage_statement(settings())
    assert "AND u.workspace_id IN (111, 222)" in usage_statement(
        settings(workspace_ids=["111", "222"])
    )
    assert ":window_start" in usage_statement(settings())


def test_rows_become_lines_and_unavailable_is_never_zero() -> None:
    lines, notes = parse_rows(
        [
            row(),
            row(day="2026-10-02", amount=None, unpriced="2"),
            row(day="2026-10-03", usage_rows="2", joined_rows="3"),
            row(day="2026-10-04", currency="EUR"),
            row(day="2026-10-05", quantity="-1.5", amount="-0.8", warehouse=None, endpoint="ep"),
            ["short"],
            row(day="not-a-day"),
        ]
    )
    by_day = {line.day: line for line in lines}
    assert len(lines) == 5
    first = by_day[date(2026, 10, 1)]
    assert first.amount_usd == Decimal("5.5") and first.unit_usd == Decimal("0.55")
    assert first.note is None and "10 DBU" in first.formula
    for day in (2, 3, 4):
        assert by_day[date(2026, 10, day)].amount_usd is None
        assert by_day[date(2026, 10, day)].note.startswith("Unavailable")  # type: ignore[union-attr]
    corrected = by_day[date(2026, 10, 5)]
    assert corrected.quantity == Decimal("-1.5") and corrected.endpoint_name == "ep"
    text = " ".join(notes)
    assert "2 result rows could not be read" in text
    assert "no matching list price" in text and "several list prices" in text
    assert "not priced in USD" in text
    assert len({line.key for line in lines}) == 5


def test_zero_quantity_has_no_unit_price() -> None:
    [line], _ = parse_rows([row(quantity="0", amount="0")])
    assert line.amount_usd == 0 and line.unit_usd is None


def answer(state: str, *, rows: list[Any] | None = None, **extra: Any) -> dict[str, Any]:
    body: dict[str, Any] = {"statement_id": "01ef-abc", "status": {"state": state}}
    if rows is not None:
        body["manifest"] = {"truncated": False}
        body["result"] = {"data_array": rows, **extra}
    return body


class Warehouse:
    """Plays the SQL Statement API: scripted answers, and a record of what was asked."""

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


def client_for(warehouse: Warehouse, **kwargs: Any) -> SqlStatementClient:
    return SqlStatementClient(settings(), httpx.MockTransport(warehouse), **kwargs)


def test_a_finished_statement_returns_rows_and_sends_the_token_only_as_a_header() -> None:
    warehouse = Warehouse(answer("SUCCEEDED", rows=[row()]))
    client = client_for(warehouse)
    rows = DatabricksCollector(settings(), client).collect(
        SyncWindow(start=date(2026, 10, 1), end=date(2026, 10, 2))
    )
    assert len(rows.lines) == 1
    [request] = warehouse.requests
    assert request.method == "POST" and request.url.path == "/api/2.0/sql/statements"
    assert request.headers["authorization"] == f"Bearer {TOKEN}"
    body = json.loads(request.content)
    assert body["warehouse_id"] == "abc123def456" and body["format"] == "JSON_ARRAY"
    assert body["parameters"] == [
        {"name": "window_start", "value": "2026-10-01", "type": "DATE"},
        {"name": "window_end", "value": "2026-10-02", "type": "DATE"},
    ]
    assert TOKEN not in body["statement"] and "SELECT" in body["statement"]
    assert any("sync a recent day again" in note for note in rows.notes)
    client.close()


def test_a_running_statement_is_polled_and_extra_chunks_are_followed() -> None:
    warehouse = Warehouse(
        answer("PENDING"),
        answer("RUNNING"),
        answer("SUCCEEDED", rows=[row()], next_chunk_index=1),
        {"data_array": [row(day="2026-10-02")], "next_chunk_index": None},
    )
    pauses: list[float] = []
    rows = client_for(warehouse, sleep=pauses.append).query("SELECT 1", [])
    assert len(rows) == 2 and len(pauses) == 2
    assert [r.method for r in warehouse.requests] == ["POST", "GET", "GET", "GET"]
    assert warehouse.requests[-1].url.path.endswith("/result/chunks/1")


def test_a_statement_that_runs_too_long_is_cancelled() -> None:
    warehouse = Warehouse(answer("RUNNING"))
    ticks = iter(range(0, 10_000, 100))
    with pytest.raises(DatabricksError, match="cancelled"):
        client_for(warehouse, sleep=lambda _: None, clock=lambda: float(next(ticks))).query("S", [])
    assert warehouse.requests[-1].url.path.endswith("/cancel")


def test_cancel_failing_does_not_hide_the_timeout() -> None:
    warehouse = Warehouse(answer("RUNNING"))
    client = client_for(warehouse)
    warehouse.answers = [httpx.ConnectError("down")]
    client.cancel("01ef-abc")  # no exception


@pytest.mark.parametrize(
    ("reply", "message"),
    [
        (
            httpx.Response(403, json={"error_code": "PERMISSION_DENIED", "message": TOKEN}),
            "HTTP 403",
        ),
        (httpx.Response(500, text="boom " + TOKEN), "HTTP 500"),
        (httpx.Response(302, headers={"location": "https://evil.example"}), "redirect"),
        (httpx.ConnectError("nope " + TOKEN), "Could not reach Databricks"),
        (httpx.Response(200, json=["not", "a", "dict"]), "cannot read"),
        (httpx.Response(200, text="not json"), "cannot read"),
        ({"status": {"state": "SUCCEEDED"}}, "did not name"),
        (
            {
                "statement_id": "stmt-1",
                "status": {"state": "FAILED", "error": {"error_code": "BAD_REQUEST"}},
            },
            "ended as FAILED \\(BAD_REQUEST\\)",
        ),
        ({"statement_id": "stmt-1", "status": {"state": "CANCELED"}}, "ended as CANCELED"),
        (
            {
                "statement_id": "stmt-1",
                "status": {"state": "SUCCEEDED"},
                "manifest": {"truncated": True},
            },
            "more than 20000 rows",
        ),
        (answer("SUCCEEDED", rows=[], next_chunk_index="x"), "chunk number"),
    ],
)
def test_failures_are_reported_safely_and_never_show_the_token(reply: Any, message: str) -> None:
    warehouse = Warehouse(reply)
    with pytest.raises(DatabricksError, match=message) as caught:
        client_for(warehouse).query("SELECT 1", [])
    assert TOKEN not in str(caught.value)
    assert [r.url.host for r in warehouse.requests] == ["adb-1.example.net"]


def test_too_many_rows_and_too_many_chunks_are_refused() -> None:
    many = [row()] * 20_001
    with pytest.raises(DatabricksError, match="more than 20000"):
        client_for(Warehouse(answer("SUCCEEDED", rows=many))).query("S", [])
    endless = Warehouse(
        answer("SUCCEEDED", rows=[row()], next_chunk_index=1),
        {"data_array": [row()], "next_chunk_index": 2},
    )
    with pytest.raises(DatabricksError, match="more chunks than expected"):
        client_for(endless).query("S", [])


def test_the_columns_match_the_statement() -> None:
    statement = usage_statement(settings())
    for name in COLUMNS:
        assert f"AS {name}" in statement


def synced(tmp_path: Path, warehouse: Warehouse, upstream: FakeSemoss | None = None) -> Any:
    return app_for(
        tmp_path,
        upstream or FakeSemoss(),
        databricks=settings(),
        databricks_transport=httpx.MockTransport(warehouse),
    )


WINDOW = {"start": "2026-10-01", "end": "2026-10-02"}


def test_databricks_is_off_unless_enabled_and_admin_only(tmp_path: Path) -> None:
    with TestClient(app_for(tmp_path, FakeSemoss()), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.get("/platform/databricks/status").json() == {"enabled": False}
        for path, body in (("sync", {"window": WINDOW}), ("estimates", WINDOW)):
            response = client.post(f"/platform/databricks/{path}", json=body, headers=admin)
            assert response.status_code == 404
        reader = login(client, "bob")
        assert client.get("/platform/databricks/status").status_code == 403
        assert (
            client.post(
                "/platform/databricks/sync", json={"window": WINDOW}, headers=reader
            ).status_code
            == 403
        )


def test_sync_stores_lines_and_estimates_total_them_by_product(tmp_path: Path) -> None:
    warehouse = Warehouse(
        answer(
            "SUCCEEDED",
            rows=[
                row(),
                row(sku="JOBS_SKU", product="JOBS", warehouse=None, quantity="4", amount="2"),
                row(sku="NO_PRICE", product="JOBS", warehouse=None, amount=None, unpriced="1"),
            ],
        )
    )
    with TestClient(synced(tmp_path, warehouse), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        status = client.get("/platform/databricks/status").json()
        assert status["enabled"] and status["host"] == "adb-1.example.net"
        assert status["last_sync_at"] is None and TOKEN not in json.dumps(status)
        result = client.post("/platform/databricks/sync", json={"window": WINDOW}, headers=auth)
        assert result.status_code == 200, result.text
        assert result.json()["lines"] == 3 and result.json()["unpriced_lines"] == 1
        assert TOKEN not in result.text
        estimate = client.post("/platform/databricks/estimates", json=WINDOW, headers=auth).json()
        assert estimate["totals"] == {
            "JOBS": {"known_usd": "2", "dbus": "14", "unpriced_lines": 1},
            "SQL": {"known_usd": "5.5", "dbus": "10", "unpriced_lines": 0},
        }
        assert estimate["days_with_usage"] == 1 and estimate["total_lines"] == 3
        assert any("not an invoice" in note for note in estimate["notes"])
        after = client.get("/platform/databricks/status").json()
        assert after["days_covered"] == ["2026-10-01", "2026-10-01"]
        # a second sync replaces the day instead of adding to it
        client.post("/platform/databricks/sync", json={"window": WINDOW}, headers=auth)
        again = client.post("/platform/databricks/estimates", json=WINDOW, headers=auth).json()
        assert again["total_lines"] == 3


def test_a_databricks_failure_is_a_bad_gateway_without_the_token(tmp_path: Path) -> None:
    warehouse = Warehouse(httpx.Response(403, json={"error_code": "PERMISSION_DENIED"}))
    with TestClient(synced(tmp_path, warehouse), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        response = client.post("/platform/databricks/sync", json={"window": WINDOW}, headers=auth)
        assert response.status_code == 502
        assert "PERMISSION_DENIED" in response.text and TOKEN not in response.text
        open_window = {"start": "2026-10-30", "end": "2026-11-01"}
        assert (
            client.post(
                "/platform/databricks/sync", json={"window": open_window}, headers=auth
            ).status_code
            == 422
        )


def test_databricks_products_get_their_own_forecast_series(tmp_path: Path) -> None:
    days = [date.fromordinal(FIRST.toordinal() + n) for n in range(30)]
    warehouse = Warehouse(
        answer(
            "SUCCEEDED",
            rows=[row(day=day.isoformat(), amount=str(5 + day.weekday())) for day in days],
        )
    )
    with TestClient(synced(tmp_path, warehouse), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        window = {"start": FIRST.isoformat(), "end": TODAY.date().isoformat()}
        assert (
            client.post(
                "/platform/databricks/sync", json={"window": window}, headers=auth
            ).status_code
            == 200
        )
        body = client.post("/platform/forecast/series", json={}, headers=auth).json()
        [series] = body["series"]
        assert series["id"] == "databricks:SQL" and series["basis"] == "databricks_usage_estimate"
        assert series["forecast"]["status"] == "available"
        assert series["forecast"]["history_days"] == 30
