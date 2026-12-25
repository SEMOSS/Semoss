"""Textract and Transcribe: reading SEMOSS's call records and pricing them as AWS bills them."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx
import pytest
from aws_fakes import REGION, offer, product, term
from fastapi.testclient import TestClient
from test_platform_api import ORIGIN, FakeSemoss, login
from test_platform_aws import app_with, catalog
from test_platform_series_forecast import FIRST
from test_semoss_connector import source

from semoss_cost.aws_prices import parse_offer, save_catalog
from semoss_cost.aws_usage import AwsSettings
from semoss_cost.function_usage import (
    FIELDS,
    FunctionCall,
    FunctionConnector,
    PriceLookup,
    collect_function_usage,
    price_calls,
)
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.semoss_connector import ConnectorError
from semoss_cost.semoss_usage import SyncWindow

WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))
TABLES_FORMS = "AnalyzeDocument:TABLES+FORMS"
ASYNC_TEXT = "StartDocumentTextDetection"
RATES = {
    ("textract_page", "sync_tables", REGION): Decimal("0.015"),
    ("textract_page", "sync_forms", REGION): Decimal("0.05"),
    ("textract_page", "async_text", REGION): Decimal("0.0015"),
    ("transcribe_second", "standard", REGION): Decimal("0.0001"),
}


def prices(table: dict[tuple[str, str, str], Decimal] | None = None) -> PriceLookup:
    found = RATES if table is None else table
    return lambda service, key, region: found.get((service, key, region))


def call(
    kind: str = "TEXTRACT",
    detail: str = TABLES_FORMS,
    *,
    pages: int | None = 2,
    audio_ms: int | None = None,
    failed: bool = False,
    engine: str = "ocr-1",
    region: str = REGION,
    day: int = 1,
    ident: str | None = None,
) -> FunctionCall:
    return FunctionCall.model_validate(
        {
            "call_id": ident or f"{kind}-{detail}-{pages}-{audio_ms}-{failed}-{engine}-{day}",
            "engine_id": engine,
            "kind": kind,
            "detail": detail,
            "region": region,
            "day": date(2026, 12, day),
            "failed": failed,
            "pages": pages,
            "audio_ms": audio_ms,
        }
    )


def transcribe(**changes: Any) -> FunctionCall:
    return call("TRANSCRIBE", "batch", pages=None, audio_ms=61_500, engine="tr-1", **changes)


# --- the billing rules ---


def test_tables_and_forms_pages_are_billed_as_both_features() -> None:
    [line] = price_calls([call(pages=2), call(pages=3, ident="b")], prices())
    assert (line.calls, line.pages, line.failed_calls, line.unpriced_calls) == (2, 5, 0, 0)
    assert line.usd == Decimal("0.325000")  # 5 pages x (0.015 + 0.05)
    assert line.formula == "5 pages at $0.065 a page"


def test_asynchronous_text_detection_is_priced_per_page_at_the_text_rate() -> None:
    [line] = price_calls([call(detail=ASYNC_TEXT, pages=10)], prices())
    assert line.usd == Decimal("0.015000") and line.kind == "TEXTRACT"


def test_a_failed_call_is_counted_but_never_billed() -> None:
    [line] = price_calls([call(pages=2), call(pages=None, failed=True, ident="f")], prices())
    assert (line.calls, line.failed_calls, line.pages) == (2, 1, 2)
    assert line.usd == Decimal("0.130000") and "1 failed calls are not billed" in line.formula
    [only] = price_calls([call(pages=None, failed=True)], prices())
    assert only.usd == Decimal(0) and only.pages is None and only.unpriced_calls == 0


def test_a_call_with_no_recorded_pages_is_unpriced_not_zero() -> None:
    [mixed] = price_calls([call(pages=2), call(pages=None, ident="u")], prices())
    assert mixed.unpriced_calls == 1 and mixed.pages == 2 and mixed.usd == Decimal("0.130000")
    [none] = price_calls([call(pages=None)], prices())
    assert none.usd is None and none.unpriced_calls == 1 and none.pages is None
    assert none.formula.startswith("No page count was recorded")


def test_an_operation_or_region_with_no_price_leaves_dollars_unavailable() -> None:
    [odd] = price_calls([call(detail="AnalyzeExpense")], prices())
    assert odd.usd is None and odd.unpriced_calls == 1
    assert odd.formula.startswith("No price for this operation and region")
    [region] = price_calls([call(region="eu-west-1")], prices())
    assert region.usd is None and region.pages == 2
    half = {key: value for key, value in RATES.items() if key[1] != "sync_forms"}
    [partial] = price_calls([call()], prices(half))
    assert partial.usd is None  # one of the two features has no price: not a guess


def test_transcribe_is_billed_per_second_rounded_up_per_call() -> None:
    [line] = price_calls([transcribe(), transcribe(ident="b")], prices())
    assert (line.audio_seconds, line.pages) == (124, None)  # 61.5 s -> 62 s, twice
    assert line.usd == Decimal("0.012400") and line.formula == "124 seconds at $0.0001 a second"
    [exact] = price_calls([call("TRANSCRIBE", "batch", pages=None, audio_ms=3000)], prices())
    assert exact.audio_seconds == 3


def test_transcribe_without_audio_length_or_price_is_unpriced() -> None:
    [silent] = price_calls([call("TRANSCRIBE", "batch", pages=None, audio_ms=None)], prices())
    assert silent.usd is None and silent.audio_seconds is None and silent.unpriced_calls == 1
    [priceless] = price_calls([transcribe(region="eu-west-1")], prices())
    assert priceless.usd is None and priceless.audio_seconds == 62
    assert priceless.formula.startswith("No price for this region")
    [failed] = price_calls([transcribe(failed=True)], prices())
    assert failed.usd == Decimal(0) and failed.audio_seconds is None


def test_lines_are_per_day_engine_operation_and_region_and_ordered() -> None:
    lines = price_calls(
        [call(day=2), call(engine="ocr-2"), call(day=1, detail=ASYNC_TEXT), transcribe()],
        prices(),
    )
    assert [(line.day.day, line.engine_id, line.detail) for line in lines] == [
        (1, "ocr-1", ASYNC_TEXT),
        (1, "ocr-2", TABLES_FORMS),
        (1, "tr-1", "batch"),
        (2, "ocr-1", TABLES_FORMS),
    ]


def test_the_collection_keeps_only_days_in_the_window_and_explains_itself() -> None:
    result = collect_function_usage([call(), call(day=5)], WINDOW, prices())
    assert result.calls_read == 1 and len(result.lines) == 1
    assert any("lowest-volume" in note for note in result.notes)
    assert any("last spoken word" in note for note in result.notes)
    empty = collect_function_usage([], WINDOW, prices())
    assert any("recorded no Textract or Transcribe calls" in note for note in empty.notes)
    unpriced = collect_function_usage([call(pages=None)], WINDOW, prices())
    assert any("1 calls worked but have no recorded quantity" in note for note in unpriced.notes)


# --- the price list ---


def test_only_single_feature_page_prices_and_standard_audio_are_read_from_the_offers() -> None:
    textract = offer(
        {
            "tables": product("Textract Analyze API", usagetype="USE1-SyncTablesPagesProcessed"),
            "text": product("Textract Text", usagetype="USE1-AsyncTextPagesProcessed"),
            "combo": product(
                "Textract Analyze API", usagetype="USE1-SyncFormsQueriesPagesProcessed"
            ),
            "expense": product("Textract Expense", usagetype="USE1-SyncExpensePagesProcessed"),
        },
        {
            # the price list does not order a product's tiers
            "tables": term(("Pages", "1000000", "Inf", "0.01"), ("Pages", "0", "1000000", "0.015")),
            "text": term(("Pages", "0", "1000000", "0.0015")),
            "combo": term(("Pages", "0", "1000000", "0.055")),
            "expense": term(("Pages", "0", "1000000", "0.01")),
        },
    )
    found = {
        (e.service, e.key, e.unit): [t.usd for t in e.tiers]
        for e in parse_offer("AmazonTextract", textract).entries
    }
    assert found == {
        ("textract_page", "sync_tables", "page"): [Decimal("0.015"), Decimal("0.01")],
        ("textract_page", "async_text", "page"): [Decimal("0.0015")],
    }
    audio = offer(
        {
            "standard": product("Speech", usagetype="UGW1-TranscribeAudio"),
            "redaction": product("Speech", usagetype="UGW1-RedactionTranscribeAudio"),
            "clm": product("Speech", usagetype="UGW1-TranscribeClmAudio"),
        },
        {
            "standard": term(("second", "0", "Inf", "0.0001")),
            "redaction": term(("Second", "0", "15000000", "0.00004")),
            "clm": term(("seconds", "0", "15000000", "0.0001")),
        },
    )
    [second] = parse_offer("transcribe", audio).entries
    assert (second.service, second.key, second.unit) == ("transcribe_second", "standard", "second")
    assert second.tiers[0].usd == Decimal("0.0001")


# --- reading SEMOSS ---


def row(
    ident: str = "c-1",
    *,
    when: str = "2026-12-01 10:00:00",
    failed: object = False,
    pages: object = 2,
    audio: object = None,
    kind: str = "TEXTRACT",
) -> list[object]:
    return [ident, "ocr-1", kind, TABLES_FORMS, REGION, when, failed, pages, audio]


def answer(rows: list[list[object]], headers: list[str] | None = None) -> dict[str, object]:
    return {
        "pixelReturn": [
            {
                "operationType": ["TASK_DATA"],
                "output": {"data": {"headers": headers or list(FIELDS), "values": rows}},
            }
        ]
    }


def fetch(*responses: httpx.Response, include_open_day: bool = False) -> list[FunctionCall]:
    seen: list[str] = []
    queue = list(responses)

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(parse_qs(request.content.decode())["expression"][0])
        return queue.pop(0) if len(queue) > 1 else queue[0]

    found = FunctionConnector(source(), transport=httpx.MockTransport(respond)).fetch_calls(
        WINDOW, now=datetime(2026, 12, 3, tzinfo=UTC), include_open_day=include_open_day
    )
    fetch.seen = seen  # type: ignore[attr-defined]
    return found


def test_only_the_billing_fields_are_asked_for_never_a_user_a_file_or_text() -> None:
    [found] = fetch(httpx.Response(200, json=answer([row(audio=None)])))
    expression = fetch.seen[0]  # type: ignore[attr-defined]
    assert "FROM FUNCTION_TRACKING" in expression and "UserTrackingDatabase" in expression
    assert "USERID" not in expression and "QUERY_EXECUTED" not in expression
    assert "START_TIME >= TIMESTAMP '2026-12-01 00:00:00'" in expression
    assert "START_TIME < TIMESTAMP '2026-12-02 00:00:00'" in expression
    assert (found.engine_id, found.kind, found.pages, found.audio_ms) == (
        "ocr-1",
        "TEXTRACT",
        2,
        None,
    )
    assert found.day == date(2026, 12, 1) and found.region == REGION


def test_quantities_that_are_not_whole_non_negative_numbers_are_unknown_not_zero() -> None:
    rows = [
        row("a", pages=3),
        row("b", pages=-1),
        row("c", pages=True),
        row("d", pages="7"),
        row("e", pages=2.5),
        row("f", pages=10**30),
        row("g", pages=None, audio=61_500, kind="TRANSCRIBE"),
    ]
    found = fetch(httpx.Response(200, json=answer(rows[:2])), httpx.Response(200, json=answer([])))
    assert [call.pages for call in found] == [3, None]
    rest = fetch(
        httpx.Response(200, json=answer(rows[2:4])),
        httpx.Response(200, json=answer(rows[4:6])),
        httpx.Response(200, json=answer(rows[6:])),
    )
    assert [(call.pages, call.audio_ms) for call in rest] == [
        (None, None),
        (None, None),
        (None, None),
        (None, None),
        (None, 61_500),
    ]


def test_a_second_page_is_read_and_a_repeated_row_or_endless_paging_is_refused() -> None:
    first = httpx.Response(200, json=answer([row("a"), row("b")]))
    second = httpx.Response(200, json=answer([row("c")]))
    assert [call.call_id for call in fetch(first, second)] == ["a", "b", "c"]
    with pytest.raises(ConnectorError) as repeated:
        fetch(first, httpx.Response(200, json=answer([row("a")])))
    assert repeated.value.code == "unstable_pagination"
    with pytest.raises(ConnectorError) as endless:
        fetch(
            httpx.Response(200, json=answer([row("a"), row("b")])),
            httpx.Response(200, json=answer([row("c"), row("d")])),
            httpx.Response(200, json=answer([row("e"), row("f")])),
        )
    assert endless.value.code == "window_too_large"


@pytest.mark.parametrize(
    "reply",
    [
        answer([row()], headers=["ID", "ENGINEID"]),
        answer([row(failed="no")]),
        answer([row(when="2026-12-09 10:00:00")]),
        answer([row(when=None)]),  # type: ignore[arg-type]
        answer([row(kind="OTHER")]),
        answer([["short"]]),
        answer([row(), row("b"), row("c")]),  # more rows than the page size
        {"pixelReturn": []},
        {"pixelReturn": [{"operationType": ["TASK_DATA"], "output": ["not", "a", "table"]}]},
    ],
)
def test_incompatible_metadata_imports_nothing_and_says_what_kind_of_problem(
    reply: dict[str, object],
) -> None:
    with pytest.raises(ConnectorError) as caught:
        fetch(httpx.Response(200, json=reply))
    assert caught.value.code == "invalid_response"
    assert "nothing imported" in str(caught.value)


def test_a_semoss_without_the_table_gets_a_clear_message() -> None:
    rejected = {"pixelReturn": [{"operationType": ["ERROR"], "output": "no such table"}]}
    with pytest.raises(ConnectorError) as caught:
        fetch(httpx.Response(200, json=rejected))
    assert caught.value.code == "pixel_rejected" and "FUNCTION_TRACKING" in str(caught.value)
    assert "no such table" not in str(caught.value)


def test_an_open_day_needs_to_be_asked_for() -> None:
    today = SyncWindow(start=date(2026, 12, 3), end=date(2026, 12, 4))
    connector = FunctionConnector(
        source(), transport=httpx.MockTransport(lambda r: httpx.Response(200, json=answer([])))
    )
    with pytest.raises(ConnectorError):
        connector.fetch_calls(today, now=datetime(2026, 12, 3, 12, tzinfo=UTC))
    assert (
        connector.fetch_calls(
            today, now=datetime(2026, 12, 3, 12, tzinfo=UTC), include_open_day=True
        )
        == []
    )


# --- the ledger and the routes ---


def test_a_sync_replaces_the_days_it_covers_and_leaves_the_rest(tmp_path: Path) -> None:
    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    two_days = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 3))
    ledger.save_function_lines(
        two_days, collect_function_usage([call(), call(day=2)], two_days, prices())
    )
    assert len(ledger.function_lines(two_days)) == 2
    ledger.save_function_lines(WINDOW, collect_function_usage([call(pages=9)], WINDOW, prices()))
    lines = ledger.function_lines(two_days)
    assert [(line.day.day, line.pages) for line in lines] == [(1, 9), (2, 2)]
    status = ledger.function_status()
    assert status["days_covered"] == ["2026-12-01", "2026-12-02"]
    assert status["last_result"] == {
        "lines": 1,
        "calls": 1,
        "notes": status["last_result"]["notes"],  # type: ignore[index]
    }


class Recorded(FakeSemoss):
    """A SEMOSS whose user tracking database holds some Textract and Transcribe calls."""

    def __init__(self, rows: list[list[object]]) -> None:
        super().__init__()
        self.function_rows = rows
        self.function_queries: list[str] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("runPixel"):
            expression = parse_qs(request.content.decode()).get("expression", [""])[0]
            if "FUNCTION_TRACKING" in expression:
                self.function_queries.append(expression)
                return httpx.Response(200, json=answer(self.function_rows))
        return super().__call__(request)


def priced(tmp_path: Path) -> AwsSettings:
    file = tmp_path / "function-prices.json"
    entries = [
        {
            "offer": "AmazonTextract" if service == "textract_page" else "transcribe",
            "service": service,
            "key": key,
            "region": REGION,
            "unit": "page" if service == "textract_page" else "second",
            "tiers": [{"from_quantity": "0", "usd": str(usd)}],
        }
        for (service, key, _), usd in RATES.items()
    ]
    save_catalog(catalog(*entries), file)
    return AwsSettings(enabled=True, regions=[REGION], price_file=file)


BODY = {"window": {"start": "2026-12-01", "end": "2026-12-02"}}
DAY = {"start": "2026-12-01", "end": "2026-12-02"}


def test_the_routes_sync_price_and_report_what_was_recorded(tmp_path: Path) -> None:
    upstream = Recorded(
        [
            row("a", pages=2),
            row("b", pages=3),
            row("c", pages=None, failed=True),
            row("d", pages=None, audio=61_500, kind="TRANSCRIBE"),
        ]
    )
    with TestClient(
        app_with(tmp_path, aws=priced(tmp_path), upstream=upstream), base_url=ORIGIN
    ) as client:
        auth = login(client, "alice")
        before = client.get("/platform/functions/status", headers=auth).json()
        assert before["enabled"] is True and before["last_sync_at"] is None
        synced = client.post("/platform/functions/sync", json=BODY, headers=auth)
        assert synced.status_code == 200, synced.text
        assert synced.json()["calls"] == 4 and synced.json()["lines"] == 2
        estimates = client.post("/platform/functions/estimates", json=DAY, headers=auth).json()
        textract = estimates["totals"]["TEXTRACT"]
        assert (textract["calls"], textract["failed_calls"], textract["pages"]) == (3, 1, 5)
        assert Decimal(textract["usd"]) == Decimal("0.325")
        assert estimates["totals"]["TRANSCRIBE"]["audio_seconds"] == 62
        assert estimates["total_lines"] == 2 and estimates["days_in_window"] == 1
        after = client.get("/platform/functions/status", headers=auth).json()
        assert after["days_covered"] == ["2026-12-01", "2026-12-01"]
        assert "USERID" not in upstream.function_queries[0]


def test_the_routes_are_off_without_aws_admin_only_and_report_a_refusal(tmp_path: Path) -> None:
    off, on = tmp_path / "off", tmp_path / "on"
    off.mkdir()
    on.mkdir()
    with TestClient(app_with(off, aws=AwsSettings()), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.get("/platform/functions/status", headers=admin).json() == {"enabled": False}
        for path, body in (("sync", BODY), ("estimates", DAY)):
            sent = client.post(f"/platform/functions/{path}", json=body, headers=admin)
            assert sent.status_code == 404, path
    refusing = Recorded([])
    refusing.function_rows = []

    def refuse(request: httpx.Request) -> httpx.Response:
        text = request.content.decode()
        if "FUNCTION_TRACKING" in text:
            return httpx.Response(
                200, json={"pixelReturn": [{"operationType": ["ERROR"], "output": "boom"}]}
            )
        return Recorded.__call__(refusing, request)

    with TestClient(app_with(on, aws=priced(on), upstream=refusing), base_url=ORIGIN) as client:
        assert client.get("/platform/functions/status").status_code == 401
        member = login(client, "bob")
        for method, path, body in (
            ("get", "status", None),
            ("post", "sync", BODY),
            ("post", "estimates", DAY),
        ):
            sent = getattr(client, method)(
                f"/platform/functions/{path}", headers=member, **({"json": body} if body else {})
            )
            assert sent.status_code == 403, path
        admin = login(client, "alice")
        refusing.function_rows = []
        assert client.post("/platform/functions/sync", json=BODY, headers=admin).status_code == 200
        assert (
            client.get("/platform/functions/status", headers=admin).json()["last_failure"] is None
        )
        empty = client.post("/platform/functions/estimates", json=DAY, headers=admin).json()
        assert empty["totals"] == {} and any("recorded no Textract" in n for n in empty["notes"])


def test_a_semoss_that_refuses_the_read_is_reported_not_swallowed(tmp_path: Path) -> None:
    class Refusing(Recorded):
        def __call__(self, request: httpx.Request) -> httpx.Response:
            if "FUNCTION_TRACKING" in request.content.decode():
                return httpx.Response(
                    200, json={"pixelReturn": [{"operationType": ["ERROR"], "output": "boom"}]}
                )
            return FakeSemoss.__call__(self, request)

    with TestClient(
        app_with(tmp_path, aws=priced(tmp_path), upstream=Refusing([])), base_url=ORIGIN
    ) as client:
        auth = login(client, "alice")
        sent = client.post("/platform/functions/sync", json=BODY, headers=auth)
        assert sent.status_code == 502 and "FUNCTION_TRACKING" in sent.text
        assert "boom" not in sent.text
        # the failure is remembered, so the setup page does not say "nothing has been read yet"
        status = client.get("/platform/functions/status", headers=auth).json()
        assert status["last_failure"]["code"] == "pixel_rejected"
        setup = {
            row["id"]: row for row in client.get("/platform/setup", headers=auth).json()["rows"]
        }
        assert setup["functions-read"]["state"] == "action"
        assert "USER_TRACKING_ENABLED" in " ".join(setup["functions-read"]["fix"])
        assert "boom" not in str(setup["functions-read"])


def test_the_forecast_has_a_series_per_function_from_priced_days(tmp_path: Path) -> None:
    days = [FIRST + timedelta(days=i) for i in range(30)]
    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    window = SyncWindow(start=days[0], end=days[-1] + timedelta(days=1))
    calls = [
        FunctionCall.model_validate(
            {
                "call_id": f"c{i}",
                "engine_id": "ocr-1",
                "kind": "TEXTRACT",
                "detail": TABLES_FORMS,
                "region": REGION,
                "day": day,
                "failed": False,
                "pages": 10,
            }
        )
        for i, day in enumerate(days)
    ]
    ledger.save_function_lines(window, collect_function_usage(calls, window, prices()))
    from test_platform_series_forecast import app_for

    app = app_for(tmp_path, FakeSemoss(), aws=priced(tmp_path))
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        body = client.post("/platform/forecast/series", json={"horizon_days": 7}, headers=auth)
        assert body.status_code == 200, body.text
        found = {item["id"]: item for item in body.json()["series"]}
        series = found["function:TEXTRACT"]
        assert series["basis"] == "function_usage_estimate"
        assert series["label"] == "AWS Textract (recorded calls)"
        assert "not an invoice" in series["basis_text"]


def test_a_refused_session_is_not_mistaken_for_a_missing_table() -> None:
    with pytest.raises(ConnectorError) as caught:
        fetch(httpx.Response(401))
    assert caught.value.code != "pixel_rejected" and "FUNCTION_TRACKING" not in str(caught.value)
