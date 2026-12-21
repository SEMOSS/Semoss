import json
import re
import sqlite3
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import parse_qs

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from semoss_cost.api import create_app
from semoss_cost.ledger import ImportConflict, Ledger
from semoss_cost.people import PersonalAccess
from semoss_cost.semoss_connector import (
    ConnectorError,
    SemossConnector,
    SemossSource,
    load_semoss_sources,
)
from semoss_cost.semoss_usage import SemossIdentity, SyncWindow, summarize_native_usage

NOW = datetime(2026, 12, 15, tzinfo=UTC)
WINDOW = SyncWindow(start="2026-12-01", end="2026-12-02")


def source(**changes: object) -> SemossSource:
    return SemossSource.model_validate(
        {
            "name": "Test SEMOSS",
            "pixel_url": "https://semoss.example/Monolith/api/engine/runPixel",
            "session_cookie": "JSESSIONID=synthetic-session-only",
            "timezone": "UTC",
            "page_size": 2,
            "max_pages": 3,
            **changes,
        }
    )


def row(kind: str = "INPUT", **changes: object) -> dict[str, object]:
    return {
        "TIME": "2026-12-01 12:00:00.000",
        "MESSAGE_ID": f"message-{kind}",
        "TRANSACTION_ID": "request-1",
        "MESSAGE_TYPE": kind,
        "MODEL_ID": "model-1",
        "APP_ID": "app-1",
        "USER_ID": "same-id",
        "USER_TYPE": "NATIVE",
        "ROOM_ID": "room-1",
        "METHOD": "ask",
        "TOKENS": 1000 if kind == "INPUT" else 200,
        "CACHE_READ_TOKENS": 100 if kind == "INPUT" else None,
        "CACHE_CREATION_TOKENS": None,
        "THINKING_TOKENS": 20 if kind == "RESPONSE" else None,
        "LATENCY_MS": 200.5 if kind == "RESPONSE" else None,
        "COST_MICROS": 6000 if kind == "RESPONSE" else None,
        "USER_NAME": "Must not be stored",
        "MESSAGE_DATA": "Must not be stored",
        **changes,
    }


def envelope(rows: list[dict[str, object]], limit: int = 2) -> dict[str, object]:
    return {
        "pixelReturn": [
            {
                "operationType": ["MAP"],
                "output": {"rows": rows, "limit": limit, "source": "model"},
            }
        ]
    }


def test_fixed_paginated_metadata_read_and_exact_recorded_costs() -> None:
    expressions: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url == source().pixel_url
        assert request.headers["cookie"] == "JSESSIONID=synthetic-session-only"
        expression = parse_qs(request.content.decode())["expression"][0]
        expressions.append(expression)
        records = [row(), row("RESPONSE")] if len(expressions) == 1 else []
        return httpx.Response(200, json=envelope(records))

    result = SemossConnector(source(), transport=httpx.MockTransport(respond)).fetch(
        WINDOW,
        now=NOW,
    )
    assert len(expressions) == 2
    assert 'AdminGetEnterpriseUsage(source=["model"],view=["logs"]' in expressions[0]
    assert 'endDate=["2026-12-01"]' in expressions[0]
    assert "offset=[0]" in expressions[0] and "offset=[2]" in expressions[1]
    assert len(result.rows) == 2
    assert result.pages_read == 2
    assert "Must not be stored" not in result.model_dump_json()
    report = summarize_native_usage("local", WINDOW, result.rows)
    assert report.totals.recorded_cost_usd == Decimal("0.006")
    assert report.totals.input_tokens == 1000
    assert report.totals.output_tokens == 200
    assert report.totals.cache_read_tokens == 100
    assert report.totals.thinking_tokens == 20
    assert report.totals.unpriced_response_rows == 0
    assert report.synthetic is False


def sparse(record: dict[str, object]) -> dict[str, object]:
    """A row with its NULL columns left out, as some SEMOSS builds return it."""
    return {key: value for key, value in record.items() if value is not None}


def fetch_rows(records: list[dict[str, object]]) -> list[object]:
    pages = iter([records, []])
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=envelope(next(pages))))
    return SemossConnector(source(), transport=transport).fetch(WINDOW, now=NOW).rows


def test_rows_without_a_model_are_kept_under_an_unknown_model() -> None:
    records = [
        sparse(row(MODEL_ID=None, APP_ID=None, ROOM_ID=None)),
        sparse(row("RESPONSE", MODEL_ID=None, APP_ID=None, ROOM_ID=None)),
    ]
    assert all("MODEL_ID" not in record for record in records)
    rows = fetch_rows(records)
    assert [item.model_id for item in rows] == ["unknown-model", "unknown-model"]
    report = summarize_native_usage("local", WINDOW, rows)
    assert report.totals.recorded_cost_usd == Decimal("0.006")
    assert report.totals.output_tokens == 200
    assert report.totals.priced_response_rows == 1
    assert report.totals.unpriced_response_rows == 0


def test_an_explicit_null_model_is_also_unknown() -> None:
    assert fetch_rows([row("RESPONSE", MODEL_ID=None)])[0].model_id == "unknown-model"


def test_an_unknown_model_without_a_recorded_cost_is_unpriced_not_free() -> None:
    rows = fetch_rows([sparse(row("RESPONSE", MODEL_ID=None, COST_MICROS=None))])
    report = summarize_native_usage("local", WINDOW, rows)
    assert report.totals.recorded_cost_usd is None
    assert report.totals.unpriced_response_rows == 1


def test_an_incompatible_page_names_the_bad_fields_but_never_their_values() -> None:
    bad = row("RESPONSE", TOKENS=-1, MESSAGE_TYPE="PRIVATE-VALUE")
    with pytest.raises(ConnectorError) as caught:
        fetch_rows([bad])
    message = str(caught.value)
    assert "nothing imported" in message
    assert "tokens" in message and "message_type" in message
    assert "PRIVATE-VALUE" not in message and "-1" not in message


@pytest.mark.parametrize(
    "response,code",
    [
        (httpx.Response(401, text="private upstream body"), "access_denied"),
        (httpx.Response(403), "access_denied"),
        (httpx.Response(302, headers={"location": "https://elsewhere.example/"}), "access_denied"),
        (httpx.Response(500), "upstream_failure"),
        (httpx.Response(200, text="<html>Login</html>"), "invalid_response"),
        (
            httpx.Response(
                200,
                json={
                    "pixelReturn": [
                        {"operationType": ["ERROR"], "output": "private upstream error"},
                    ]
                },
            ),
            "pixel_rejected",
        ),
        (httpx.Response(200, json=envelope([row(TOKENS=-1)])), "invalid_response"),
        (
            httpx.Response(200, json=envelope([row(TIME="2026-11-30T23:00:00Z")])),
            "invalid_response",
        ),
    ],
)
def test_errors_are_explicit_without_upstream_body_leaks(
    response: httpx.Response,
    code: str,
) -> None:
    with pytest.raises(ConnectorError) as caught:
        SemossConnector(source(), transport=httpx.MockTransport(lambda _: response)).fetch(
            WINDOW,
            now=NOW,
        )
    assert caught.value.code == code
    assert "private" not in str(caught.value)


def test_network_timeout_page_limit_and_duplicate_rows_fail_closed() -> None:
    def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("sensitive URL", request=request)

    with pytest.raises(ConnectorError, match="request failed"):
        SemossConnector(source(), transport=httpx.MockTransport(timeout)).fetch(WINDOW, now=NOW)
    full = httpx.MockTransport(
        lambda _: httpx.Response(200, json=envelope([row(), row("RESPONSE")]))
    )
    with pytest.raises(ConnectorError) as limited:
        SemossConnector(source(max_pages=1), transport=full).fetch(WINDOW, now=NOW)
    assert limited.value.code == "window_too_large"
    with pytest.raises(ConnectorError) as unstable:
        SemossConnector(source(), transport=full).fetch(WINDOW, now=NOW)
    assert unstable.value.code == "unstable_pagination"


def test_open_days_are_not_paged_as_a_stable_history() -> None:
    def unexpected(_: httpx.Request) -> httpx.Response:
        pytest.fail("No network request expected")

    with pytest.raises(ConnectorError) as caught:
        SemossConnector(source(), transport=httpx.MockTransport(unexpected)).fetch(
            SyncWindow(start="2026-12-15", end="2026-12-16"),
            now=NOW,
        )
    assert caught.value.code == "open_window"


def test_live_metadata_requires_explicit_open_day_opt_in_and_forwards_csrf() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.headers["x-csrf-token"] == "synthetic-csrf"
        return httpx.Response(200, json=envelope([row()]))

    result = SemossConnector(
        source(csrf_token="synthetic-csrf"), transport=httpx.MockTransport(respond)
    ).fetch(WINDOW, now=datetime(2026, 12, 1, 12, tzinfo=UTC), include_open_day=True)
    assert len(result.rows) == 1


def test_local_timestamps_and_unknowns_are_not_guessed() -> None:
    wire = row(
        "RESPONSE", TIME="2026-12-01 23:30:00", COST_MICROS=None, TOKENS=None, USER_TYPE=None
    )
    result = SemossConnector(
        source(timezone="America/Los_Angeles"),
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=envelope([wire]))),
    ).fetch(WINDOW, now=NOW)
    assert result.rows[0].occurred_at.isoformat() == "2026-12-02T07:30:00+00:00"
    report = summarize_native_usage("local", WINDOW, result.rows)
    assert report.totals.recorded_cost_usd is None
    assert report.totals.output_tokens is None
    assert report.totals.unpriced_response_rows == 1
    assert report.totals.unattributed_rows == 1
    assert result.rows[0].matches(SemossIdentity(user_id="same-id", login_type="NATIVE")) is False


@pytest.mark.parametrize(
    "invalid",
    [
        {"pixel_url": "http://remote.example/api/engine/runPixel"},
        {"pixel_url": "https://user:secret@semoss.example/api/engine/runPixel"},
        {"pixel_url": "https://semoss.example/api/engine/runPixel?token=x"},
        {"pixel_url": "https://semoss.example/anything"},
        {"session_cookie": "JSESSIONID=foo\r\nX-Injected: secret"},
        {"timezone": "unknown/timezone"},
        {"page_size": 501},
    ],
)
def test_invalid_source_configuration(invalid: dict[str, object]) -> None:
    with pytest.raises(ValidationError) as caught:
        source(**invalid)
    assert "secret" not in str(caught.value)


def test_env_configuration_is_opt_in_and_secrets_are_not_serialized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for key in ("URL", "COOKIE", "TIMEZONE"):
        monkeypatch.delenv(f"SEMOSS_COST_SEMOSS_{key}", raising=False)
    assert load_semoss_sources() == {}
    monkeypatch.setenv("SEMOSS_COST_SEMOSS_URL", source().pixel_url)
    with pytest.raises(ValueError, match="together"):
        load_semoss_sources()
    monkeypatch.setenv("SEMOSS_COST_SEMOSS_COOKIE", "JSESSIONID=synthetic-session-only")
    monkeypatch.setenv("SEMOSS_COST_SEMOSS_TIMEZONE", "UTC")
    sources = load_semoss_sources()
    assert sources["local"].name == "Local SEMOSS"
    assert "synthetic-session-only" not in json.dumps(sources["local"].public_config())


OPERATOR = "synthetic-semoss-operator-test-token-only"
PERSONAL = "synthetic-semoss-personal-test-token-only"


class FakeSemoss:
    def __init__(self) -> None:
        self.rows = [row(), row("RESPONSE")]
        self.fail_offset: int | None = None
        self.calls = 0

    def respond(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        expression = parse_qs(request.content.decode())["expression"][0]
        match = re.search(r"offset=\[(\d+)\]", expression)
        assert match is not None
        offset = int(match.group(1))
        if self.fail_offset == offset:
            return httpx.Response(403)
        return httpx.Response(200, json=envelope(self.rows[offset : offset + 2]))


def api_client(path: Path, fake: FakeSemoss, settings: SemossSource | None = None) -> TestClient:
    return TestClient(
        create_app(
            database_path=path,
            api_token=OPERATOR,
            semoss_sources={"local": settings or source()},
            semoss_transport=httpx.MockTransport(fake.respond),
            personal_tokens={
                PERSONAL: PersonalAccess(
                    person_id="alice",
                    deployment_ids=[],
                    semoss_identities={
                        "local": SemossIdentity(user_id="same-id", login_type="NATIVE")
                    },
                )
            },
        ),
        headers={"Authorization": f"Bearer {OPERATOR}"},
    )


SYNC = "/semoss/sources/local/sync"
REPORT = "/semoss/sources/local/usage?start=2026-12-01&end=2026-12-02"


def test_atomic_idempotent_sync_corrections_and_restart(tmp_path: Path) -> None:
    fake = FakeSemoss()
    path = tmp_path / "native.db"
    with api_client(path, fake) as client:
        status = client.get("/semoss/sources")
        assert status.status_code == 200
        assert status.json()[0]["last_sync_at"] is None
        assert "synthetic-session-only" not in status.text
        assert client.get(REPORT).status_code == 404
        first = client.post(SYNC, json=WINDOW.model_dump(mode="json"))
        assert first.status_code == 200, first.text
        assert first.json()["inserted"] == 2
        repeat = client.post(SYNC, json=WINDOW.model_dump(mode="json")).json()
        assert repeat["unchanged"] == 2 and repeat["inserted"] == 0
        report = client.get(REPORT).json()
        assert report["totals"]["recorded_cost_usd"] == "0.006"
        assert report["cost_basis"] == "semoss_recorded_model_cost"
        assert report["last_sync_at"] is not None
        assert client.get("/connections").json() == []
        fake.rows[1]["COST_MICROS"] = 9000
        corrected = client.post(SYNC, json=WINDOW.model_dump(mode="json")).json()
        assert corrected["updated"] == 1 and corrected["unchanged"] == 1
        assert client.get(REPORT).json()["totals"]["recorded_cost_usd"] == "0.009"
        fake.rows[1]["COST_MICROS"] = 10000
        fake.fail_offset = 2
        denied = client.post(SYNC, json=WINDOW.model_dump(mode="json"))
        assert denied.status_code == 403
        assert denied.json()["code"] == "access_denied"
        assert client.get(REPORT).json()["totals"]["recorded_cost_usd"] == "0.009"
    with api_client(path, fake) as client:
        assert client.get(REPORT).json()["totals"]["recorded_cost_usd"] == "0.009"
    with api_client(
        path, fake, source(pixel_url="https://other.example/api/engine/runPixel")
    ) as client:
        assert client.get(REPORT).status_code == 409
        calls = fake.calls
        assert client.post(SYNC, json=WINDOW.model_dump(mode="json")).status_code == 409
        assert fake.calls == calls


def test_personal_access_matches_both_identity_parts_and_never_grants_sync(tmp_path: Path) -> None:
    fake = FakeSemoss()
    fake.rows += [
        row("RESPONSE", MESSAGE_ID="other-login", USER_TYPE="MICROSOFT", COST_MICROS=18000),
        row("RESPONSE", MESSAGE_ID="legacy", USER_TYPE=None, COST_MICROS=50000),
    ]
    with api_client(tmp_path / "people.db", fake) as client:
        assert client.post(SYNC, json=WINDOW.model_dump(mode="json")).status_code == 200
        headers = {"Authorization": f"Bearer {PERSONAL}"}
        own = client.get("/me" + REPORT + "&user_id=another&user_type=MICROSOFT", headers=headers)
        assert own.status_code == 200, own.text
        assert own.json()["totals"]["recorded_cost_usd"] == "0.006"
        assert own.json()["totals"]["response_rows"] == 1
        assert own.headers["cache-control"] == "private, no-store"
        assert client.get(REPORT, headers=headers).status_code == 401
        assert (
            client.post(SYNC, json=WINDOW.model_dump(mode="json"), headers=headers).status_code
            == 401
        )
        assert client.get("/semoss/sources", headers=headers).status_code == 401
        assert (
            client.get("/me" + REPORT.replace("local", "other"), headers=headers).status_code == 403
        )
        assert client.get("/me" + REPORT).status_code == 401
        assert client.get(REPORT).json()["totals"]["recorded_cost_usd"] == "0.074"


def test_disabled_connector_and_invalid_window_do_not_contact_semoss(tmp_path: Path) -> None:
    with TestClient(
        create_app(database_path=tmp_path / "disabled.db", api_token=OPERATOR, semoss_sources={}),
        headers={"Authorization": f"Bearer {OPERATOR}"},
    ) as client:
        assert client.get("/semoss/sources").json() == []
        assert client.post(SYNC, json=WINDOW.model_dump(mode="json")).status_code == 404
    fake = FakeSemoss()
    with api_client(tmp_path / "enabled.db", fake) as client:
        assert (
            client.post(SYNC, json={"start": "2026-01-01", "end": "2026-12-01"}).status_code == 422
        )
        assert client.get(REPORT.replace("2026-12-02", "2026-12-01")).status_code == 422
        assert fake.calls == 0


def test_concurrent_sync_cannot_overwrite_a_newer_commit(tmp_path: Path) -> None:
    settings = source()
    ledger = Ledger(tmp_path / "race.db")
    ledger.initialize()
    fetched = SemossConnector(
        settings,
        transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json=envelope([row("RESPONSE")]))
        ),
    ).fetch(WINDOW, now=NOW)
    first = ledger.import_semoss_usage(
        "local",
        settings.pixel_url,
        settings.timezone,
        WINDOW,
        fetched,
        expected_sync=None,
    )
    assert ledger.semoss_revision("local") == first.sync_id
    fetched.rows[0].cost_micros = 1
    with pytest.raises(ImportConflict, match="another sync"):
        ledger.import_semoss_usage(
            "local",
            settings.pixel_url,
            settings.timezone,
            WINDOW,
            fetched,
            expected_sync=None,
        )
    assert ledger.semoss_report("local", WINDOW).totals.recorded_cost_usd == Decimal("0.006")


def test_import_history_contains_only_allowed_metadata(tmp_path: Path) -> None:
    path = tmp_path / "redacted.db"
    fake = FakeSemoss()
    with api_client(path, fake) as client:
        client.post(SYNC, json=WINDOW.model_dump(mode="json"))
        fake.rows[1]["COST_MICROS"] = 9000
        client.post(SYNC, json=WINDOW.model_dump(mode="json"))
    with sqlite3.connect(path) as db:
        snapshots = db.execute("SELECT payload FROM semoss_syncs ORDER BY rowid").fetchall()
        assert len(snapshots) == 2
        assert json.loads(snapshots[0][0])["rows"][1]["cost_micros"] == 6000
        assert json.loads(snapshots[1][0])["rows"][1]["cost_micros"] == 9000
        for (payload,) in snapshots:
            assert "Must not be stored" not in payload
            assert "synthetic-session-only" not in payload


def test_oversized_body_and_invalid_envelopes_are_rejected() -> None:
    samples = [
        (source(), WINDOW, httpx.Response(200, content=b"x" * 2_000_001)),
        (source(), WINDOW, httpx.Response(200, json={"pixelReturn": []})),
        (source(), WINDOW, httpx.Response(200, json={"pixelReturn": ["invalid"]})),
        (source(), WINDOW, httpx.Response(200, json=envelope([row(), row(), row()]))),
        (source(), WINDOW, httpx.Response(200, json=envelope([row(TIME=None)]))),
    ]
    for settings, window, response in samples:
        with pytest.raises(ConnectorError):
            SemossConnector(
                settings, transport=httpx.MockTransport(lambda _, response=response: response)
            ).fetch(
                window,
                now=NOW,
            )


def test_identity_ids_are_not_trimmed_and_explicit_zero_is_known() -> None:
    result = SemossConnector(
        source(),
        transport=httpx.MockTransport(
            lambda _: httpx.Response(
                200,
                json=envelope(
                    [
                        row("RESPONSE", USER_ID="same-id ", COST_MICROS=0, APP_ID=None),
                    ]
                ),
            )
        ),
    ).fetch(WINDOW, now=NOW)
    assert not result.rows[0].matches(SemossIdentity(user_id="same-id", login_type="NATIVE"))
    totals = summarize_native_usage("local", WINDOW, result.rows)
    assert totals.unassigned_application.recorded_cost_usd == Decimal("0")
    assert totals.totals.priced_response_rows == 1
    assert totals.totals.unpriced_response_rows == 0


def fetch_in(
    zone: str, window: SyncWindow, records: list[dict[str, object]], page_size: int = 10
) -> object:
    pages = iter([records, []])
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, json=envelope(next(pages), page_size))
    )
    return SemossConnector(source(timezone=zone, page_size=page_size), transport=transport).fetch(
        window, now=NOW
    )


def test_daylight_saving_repeat_and_gap_are_read_at_the_earlier_offset_and_counted() -> None:
    fall = SyncWindow(start="2026-11-01", end="2026-11-02")
    result = fetch_in(
        "America/New_York",
        fall,
        [
            row("RESPONSE", MESSAGE_ID="repeat", TIME="2026-11-01 01:30:00"),
            row("RESPONSE", MESSAGE_ID="plain", TIME="2026-11-01 12:00:00"),
        ],
    )
    by_id = {item.message_id: item for item in result.rows}  # type: ignore[attr-defined]
    # 01:30 happens twice that night; the first (daylight) reading is 05:30 UTC.
    assert by_id["repeat"].occurred_at.isoformat() == "2026-11-01T05:30:00+00:00"
    assert by_id["plain"].occurred_at.isoformat() == "2026-11-01T17:00:00+00:00"
    assert result.dst_adjusted == 1  # type: ignore[attr-defined]

    spring = SyncWindow(start="2026-03-08", end="2026-03-09")
    result = fetch_in(
        "America/New_York",
        spring,
        [
            row("RESPONSE", MESSAGE_ID="gap", TIME="2026-03-08 02:30:00"),
            row("RESPONSE", MESSAGE_ID="plain", TIME="2026-03-08 12:00:00"),
        ],
    )
    by_id = {item.message_id: item for item in result.rows}  # type: ignore[attr-defined]
    # 02:30 never exists that day; it is read with the pre-change (standard) offset.
    assert by_id["gap"].occurred_at.isoformat() == "2026-03-08T07:30:00+00:00"
    assert result.dst_adjusted == 1  # type: ignore[attr-defined]
    # Reading it again gives the identical instant, so a re-sync stays idempotent.
    again = fetch_in(
        "America/New_York", spring, [row("RESPONSE", MESSAGE_ID="gap", TIME="2026-03-08 02:30:00")]
    )
    assert again.rows[0].occurred_at == by_id["gap"].occurred_at  # type: ignore[attr-defined]


def test_ordinary_times_and_utc_sources_report_no_daylight_saving_adjustment() -> None:
    result = fetch_in(
        "America/New_York",
        SyncWindow(start="2026-11-01", end="2026-11-02"),
        [row("RESPONSE", TIME="2026-11-01 12:00:00")],
    )
    assert result.dst_adjusted == 0  # type: ignore[attr-defined]
    utc = fetch_in("UTC", WINDOW, [row("RESPONSE", TIME="2026-12-01 01:30:00")])
    assert utc.dst_adjusted == 0  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "column",
    [
        "TOKENS",
        "CACHE_READ_TOKENS",
        "CACHE_CREATION_TOKENS",
        "THINKING_TOKENS",
        "LATENCY_MS",
        "COST_MICROS",
    ],
)
@pytest.mark.parametrize("bad", [-1, -5, -1_000_000])
def test_negative_counts_costs_and_latency_fail_the_whole_sync(column: str, bad: int) -> None:
    records = [row("RESPONSE", MESSAGE_ID="bad", **{column: bad}), row("INPUT", MESSAGE_ID="ok")]
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=envelope(records)))
    with pytest.raises(ConnectorError) as raised:
        SemossConnector(source(), transport=transport).fetch(WINDOW, now=NOW)
    assert raised.value.code == "invalid_response"
    assert str(bad) not in str(raised.value)
