from datetime import UTC, datetime
from urllib.parse import parse_qs

import httpx
import pytest
from test_semoss_connector import WINDOW, source

from semoss_cost.query_usage import QueryConnector
from semoss_cost.semoss_connector import ConnectorError

HEADERS = [
    "ID",
    "USERID",
    "USERTYPE",
    "DATABASEID",
    "START_TIME",
    "END_TIME",
    "TOTAL_EXECUTION_TIME",
    "FAILED_EXECUTION",
]


def page(rows: list[list[object]]) -> dict[str, object]:
    return {
        "pixelReturn": [
            {
                "operationType": ["TASK_DATA"],
                "output": {"data": {"headers": HEADERS, "values": rows}},
            }
        ]
    }


def test_query_metadata_only_fixed_sql_and_explicit_open_day() -> None:
    calls: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        expression = parse_qs(request.content.decode())["expression"][0]
        calls.append(expression)
        assert "QUERY_EXECUTED" not in expression
        assert "UserTrackingDatabase" in expression
        assert "START_TIME >=" in expression and "START_TIME <" in expression
        assert "ORDER BY START_TIME, ID" in expression
        return httpx.Response(
            200,
            json=page(
                [
                    ["id", "alice", "NATIVE", "db", "2026-12-01 00:15:00", None, 12, True],
                ]
            ),
        )

    rows = QueryConnector(source(), transport=httpx.MockTransport(respond)).fetch_queries(
        WINDOW,
        now=datetime(2026, 12, 1, 12, tzinfo=UTC),
        include_open_day=True,
    )
    assert len(rows) == 1 and len(calls) == 1
    assert rows[0].failed is True
    assert rows[0].duration_ms == 12
    assert rows[0].application_id is None
    assert rows[0].occurred_at.isoformat() == "2026-12-01T00:15:00+00:00"
    assert rows[0].recorded_usd is None


def test_query_metadata_accepts_lower_case_column_names() -> None:
    """PostgreSQL-backed SEMOSS returns unquoted column names in lower case."""
    row: list[object] = ["id", "alice", "NATIVE", "db", "2026-12-01 00:15:00", None, 12, False]
    payload = page([row])
    payload["pixelReturn"][0]["output"]["data"]["headers"] = [name.lower() for name in HEADERS]  # type: ignore[index]
    connector = QueryConnector(
        source(), transport=httpx.MockTransport(lambda _: httpx.Response(200, json=payload))
    )
    rows = connector.fetch_queries(WINDOW, now=datetime(2026, 12, 2, tzinfo=UTC))
    assert [event.event_id for event in rows] == ["id"]


@pytest.mark.parametrize("headers", [["id", "userid"], list(reversed(HEADERS)), [1, 2, 3], None])
def test_query_metadata_still_rejects_other_columns(headers: object) -> None:
    payload = page([])
    payload["pixelReturn"][0]["output"]["data"]["headers"] = headers  # type: ignore[index]
    connector = QueryConnector(
        source(), transport=httpx.MockTransport(lambda _: httpx.Response(200, json=payload))
    )
    with pytest.raises(ConnectorError, match="metadata"):
        connector.fetch_queries(WINDOW, now=datetime(2026, 12, 2, tzinfo=UTC))


@pytest.mark.parametrize(
    "row",
    [
        ["id", "alice", "NATIVE", "db", "2026-12-01 00:00:00", None, -1, False],
        ["id", "alice", "NATIVE", "db", "2026-11-30 23:59:59", None, 1, False],
        ["id", "alice", "NATIVE", "db", "2026-12-01 00:00:00", None, 1, "false"],
        ["id", "alice"],
    ],
)
def test_incompatible_query_rows_fail_atomically(row: list[object]) -> None:
    connector = QueryConnector(
        source(), transport=httpx.MockTransport(lambda _: httpx.Response(200, json=page([row])))
    )
    with pytest.raises(ConnectorError, match="metadata"):
        connector.fetch_queries(WINDOW, now=datetime(2026, 12, 2, tzinfo=UTC))


def test_query_paging_rejects_repeated_ids_and_closed_day_guard() -> None:
    row: list[object] = ["id", "alice", "NATIVE", "db", "2026-12-01 00:00:00", None, None, False]
    connector = QueryConnector(
        source(page_size=1),
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=page([row]))),
    )
    with pytest.raises(ConnectorError) as caught:
        connector.fetch_queries(WINDOW, now=datetime(2026, 12, 2, tzinfo=UTC))
    assert caught.value.code == "unstable_pagination"
    with pytest.raises(ConnectorError) as open_day:
        connector.fetch_queries(WINDOW, now=datetime(2026, 12, 1, tzinfo=UTC))
    assert open_day.value.code == "open_window"
