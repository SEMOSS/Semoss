import json
import re
import sys
import types
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr
from test_platform_api import ORIGIN, FakeSemoss, login
from test_platform_series_forecast import FIRST, app_for

from semoss_cost.bigquery_usage import (
    DAY_SQL,
    QUERY_SQL,
    BigQueryCollector,
    BigQueryError,
    BigQuerySettings,
    QueryClient,
    adc_token,
    compare_queries,
    parse_day_rows,
    parse_jobs,
    resolve_token,
    totals_by_project,
    view_for,
)
from semoss_cost.costing import CostEvent
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.semoss_usage import SyncWindow

TOKEN = "ya29.bigquery-secret-token-value"
ID_A = "11111111-1111-4111-8111-111111111111"
ID_B = "22222222-2222-4222-8222-222222222222"
ID_C = "33333333-3333-4333-8333-333333333333"
WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))
TIB = 1024**4
PRICE = Decimal("6.25")


def settings(**changes: Any) -> BigQuerySettings:
    values: dict[str, Any] = {
        "enabled": True,
        "projects": ["semoss-prod"],
        "token": SecretStr(TOKEN),
        "tib_usd": PRICE,
    }
    return BigQuerySettings(**{**values, **changes})


def day_row(
    *,
    day: str | None = "2026-12-01",
    mode: str | None = "on_demand",
    jobs: str | None = "4",
    billed: str | None = str(TIB // 2),
    slots: str | None = "1000",
) -> list[str | None]:
    return [day, mode, jobs, billed, slots]


def job_row(
    tag: str | None = ID_A,
    *,
    job_id: str | None = "bquxjob_1",
    created: str | None = "2026-12-01T10:00:01.000Z",
    ended: str | None = "2026-12-01T10:00:02.500Z",
    state: str | None = "DONE",
    error: str | None = None,
    cache_hit: str | None = "false",
    billed: str | None = str(TIB // 4),
    slots: str | None = "500",
    mode: str | None = "on_demand",
) -> list[str | None]:
    return [job_id, tag, created, ended, state, error, cache_hit, billed, slots, mode]


def answer(
    rows: list[list[str | None]],
    *,
    complete: bool = True,
    token: str | None = None,
    job: str = "bquxjob_1",
) -> httpx.Response:
    body: dict[str, Any] = {
        "jobReference": {"projectId": "semoss-prod", "jobId": job, "location": "US"},
        "jobComplete": complete,
    }
    if complete:
        body["rows"] = [{"f": [{"v": cell} for cell in row]} for row in rows]
    if token:
        body["pageToken"] = token
    return httpx.Response(200, json=body)


class Project:
    """Plays the BigQuery REST API: scripted answers, and a record of what was asked."""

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

    def bodies(self) -> list[dict[str, Any]]:
        return [json.loads(r.content) for r in self.requests if r.content]


def client_for(project: Project, **kwargs: Any) -> QueryClient:
    return QueryClient(settings(), httpx.MockTransport(project), **kwargs)


def test_settings_are_off_by_default_and_read_from_the_environment(tmp_path: Path) -> None:
    assert BigQuerySettings.from_env({}).enabled is False
    base = {
        "SEMOSS_COST_BIGQUERY_ENABLED": "true",
        "SEMOSS_COST_BIGQUERY_PROJECTS": "semoss-prod, semoss-dev, semoss-prod",
        "SEMOSS_COST_BIGQUERY_LOCATIONS": "us, europe-west1",
        "SEMOSS_COST_BIGQUERY_TOKEN": f" {TOKEN} ",
        "SEMOSS_COST_BIGQUERY_TIB_USD": "6.25",
        "SEMOSS_COST_BIGQUERY_ENGINE_IDS": "db-1, db_2",
    }
    loaded = BigQuerySettings.from_env(base)
    assert loaded.projects == ["semoss-prod", "semoss-dev"]
    assert loaded.locations == ["us", "europe-west1"] and loaded.engine_ids == ["db-1", "db_2"]
    assert loaded.tib_usd == PRICE and loaded.adc is False
    assert loaded.token is not None and loaded.token.get_secret_value() == TOKEN
    assert TOKEN not in repr(loaded) and TOKEN not in loaded.model_dump_json()
    plain = {k: v for k, v in base.items() if k != "SEMOSS_COST_BIGQUERY_LOCATIONS"}
    assert BigQuerySettings.from_env(plain).locations == ["us"]
    file = tmp_path / "token"
    file.write_text(f"{TOKEN}\n")
    without = {k: v for k, v in base.items() if k != "SEMOSS_COST_BIGQUERY_TOKEN"}
    from_file = BigQuerySettings.from_env({**without, "SEMOSS_COST_BIGQUERY_TOKEN_FILE": str(file)})
    assert from_file.token is None and from_file.token_file == file
    adc = BigQuerySettings.from_env({**without, "SEMOSS_COST_BIGQUERY_ADC": "true"})
    assert adc.adc is True and adc.token is None
    no_price = {k: v for k, v in base.items() if k != "SEMOSS_COST_BIGQUERY_TIB_USD"}
    assert BigQuerySettings.from_env(no_price).tib_usd is None


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"SEMOSS_COST_BIGQUERY_ENABLED": "yes"}, "must be true or false"),
        ({"SEMOSS_COST_BIGQUERY_ADC": "maybe"}, "ADC must be true or false"),
        ({"SEMOSS_COST_BIGQUERY_TOKEN": ""}, "Set exactly one of"),
        ({"SEMOSS_COST_BIGQUERY_ADC": "true"}, "Set exactly one of"),
        ({"SEMOSS_COST_BIGQUERY_PROJECTS": ""}, "Set SEMOSS_COST_BIGQUERY_PROJECTS"),
        ({"SEMOSS_COST_BIGQUERY_PROJECTS": "p`; DROP"}, "String should match"),
        ({"SEMOSS_COST_BIGQUERY_LOCATIONS": "us`x"}, "String should match"),
        ({"SEMOSS_COST_BIGQUERY_TIB_USD": "cheap"}, "must be a number"),
        ({"SEMOSS_COST_BIGQUERY_TIB_USD": "-1"}, "greater than 0"),
        ({"SEMOSS_COST_BIGQUERY_ENGINE_IDS": "a b"}, "String should match"),
    ],
)
def test_bad_settings_are_refused(changes: dict[str, str], message: str) -> None:
    env = {
        "SEMOSS_COST_BIGQUERY_ENABLED": "true",
        "SEMOSS_COST_BIGQUERY_PROJECTS": "semoss-prod",
        "SEMOSS_COST_BIGQUERY_TOKEN": TOKEN,
        **changes,
    }
    with pytest.raises(ValueError, match=message):
        BigQuerySettings.from_env(env)


def test_the_settings_model_needs_a_project_and_exactly_one_token_source(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="at least one project"):
        BigQuerySettings(enabled=True, token=SecretStr(TOKEN))
    with pytest.raises(ValueError, match="exactly one way"):
        BigQuerySettings(enabled=True, projects=["semoss-prod"])
    with pytest.raises(ValueError, match="exactly one way"):
        BigQuerySettings(enabled=True, projects=["semoss-prod"], token=SecretStr(TOKEN), adc=True)
    empty = tmp_path / "empty"
    empty.write_text("\n")
    with pytest.raises(ValueError, match="TOKEN_FILE is empty"):
        BigQuerySettings.from_env(
            {
                "SEMOSS_COST_BIGQUERY_ENABLED": "true",
                "SEMOSS_COST_BIGQUERY_PROJECTS": "semoss-prod",
                "SEMOSS_COST_BIGQUERY_TOKEN_FILE": str(empty),
            }
        )
    with pytest.raises(ValueError, match="only one|exactly one"):
        BigQuerySettings.from_env(
            {
                "SEMOSS_COST_BIGQUERY_ENABLED": "true",
                "SEMOSS_COST_BIGQUERY_PROJECTS": "semoss-prod",
                "SEMOSS_COST_BIGQUERY_TOKEN": TOKEN,
                "SEMOSS_COST_BIGQUERY_ADC": "true",
            }
        )


def test_a_token_file_is_read_again_on_every_use(tmp_path: Path) -> None:
    file = tmp_path / "token"
    file.write_text("first\n")
    rotating = settings(token=None, token_file=file)
    assert resolve_token(rotating) == "first"
    file.write_text("second\n")
    assert resolve_token(rotating) == "second"
    file.write_text("  \n")
    with pytest.raises(BigQueryError, match="token is empty"):
        resolve_token(rotating)
    file.unlink()
    with pytest.raises(BigQueryError, match="could not be read"):
        resolve_token(rotating)
    assert resolve_token(settings(token=None, adc=True), adc=lambda: "from-adc") == "from-adc"


def test_adc_asks_google_auth_and_reports_trouble_without_its_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Credentials:
        token: str | None = None

        def refresh(self, request: object) -> None:
            self.token = "adc-token"

    seen: dict[str, Any] = {}

    def default(*, scopes: list[str]) -> tuple[Credentials, str]:
        seen["scopes"] = scopes
        return Credentials(), "project"

    auth = types.ModuleType("google.auth")
    auth.default = default  # type: ignore[attr-defined]
    transport = types.ModuleType("google.auth.transport")
    requests = types.ModuleType("google.auth.transport.requests")
    requests.Request = object  # type: ignore[attr-defined]
    google = types.ModuleType("google")
    google.auth = auth  # type: ignore[attr-defined]
    auth.transport = transport  # type: ignore[attr-defined]
    transport.requests = requests  # type: ignore[attr-defined]
    for name, module in (
        ("google", google),
        ("google.auth", auth),
        ("google.auth.transport", transport),
        ("google.auth.transport.requests", requests),
    ):
        monkeypatch.setitem(sys.modules, name, module)
    assert adc_token() == "adc-token"
    assert seen["scopes"] == ["https://www.googleapis.com/auth/bigquery.readonly"]

    def broken(*, scopes: list[str]) -> None:
        raise RuntimeError("secret-service-account@example.iam.gserviceaccount.com")

    auth.default = broken  # type: ignore[attr-defined]
    with pytest.raises(BigQueryError, match="RuntimeError") as caught:
        adc_token()
    assert "gserviceaccount" not in str(caught.value)

    class Tokenless:
        token = None

        def refresh(self, request: object) -> None:
            return None

    auth.default = lambda *, scopes: (Tokenless(), "p")  # type: ignore[attr-defined]
    with pytest.raises(BigQueryError, match="no access token"):
        adc_token()


def test_adc_without_google_auth_says_how_to_install_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "google", None)
    monkeypatch.setitem(sys.modules, "google.auth", None)
    with pytest.raises(BigQueryError, match=r"semoss-cost\[gcp\]"):
        adc_token()


def test_the_sql_reads_billed_bytes_and_never_selects_text_or_people() -> None:
    for sql in (DAY_SQL, QUERY_SQL):
        assert "user_email" not in sql and "principal_subject" not in sql
        assert "job_type = 'QUERY'" in sql and "FROM $VIEW" in sql
        # the only use of the statement text is inside a pattern match, in BigQuery
        outside = re.sub(r"REGEXP_\w+\(query,", "", sql)
        assert not re.search(r"\bquery\b", outside), sql
    assert "total_bytes_billed" in DAY_SQL and "SCRIPT" in DAY_SQL
    assert view_for("semoss-prod", "us") == (
        "`semoss-prod`.`region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT"
    )


def test_day_rows_become_lines_and_dollars_need_a_stated_price() -> None:
    read = parse_day_rows([day_row(jobs="4", billed=str(TIB // 2))], "semoss-prod", "us", PRICE)
    [line] = read.lines
    assert line.bytes_billed == TIB // 2 and line.jobs == 4
    assert line.amount_usd == Decimal("3.125000") and line.tib == Decimal("0.5")
    assert line.formula == "4 queries billed 524,288.0 MB = 0.500000000000 TiB x $6.25 per TiB"
    assert line.key == ("2026-12-01", "semoss-prod", "us") and line.note is None
    unpriced = parse_day_rows([day_row()], "semoss-prod", "us", None).lines[0]
    assert unpriced.amount_usd is None and "no price per TiB" in (unpriced.note or "")
    assert "per TiB" not in unpriced.formula
    assert parse_day_rows([day_row(billed="0")], "p", "us", PRICE).lines[0].amount_usd == 0


def test_reservation_jobs_are_counted_but_not_priced_and_bad_rows_are_counted() -> None:
    read = parse_day_rows(
        [
            day_row(),
            day_row(mode="reservation", jobs="7", slots="7200000"),
            day_row(mode="reservation", jobs="1", slots="0"),
            day_row(day="not-a-date"),
            day_row(mode="flat"),
            day_row(jobs=None),
            day_row(billed="-1"),
            day_row(slots="1.5"),
            [None, None],
        ],
        "semoss-prod",
        "us",
        PRICE,
    )
    assert len(read.lines) == 1
    assert read.reservation_jobs == 8 and read.reservation_slot_ms == 7_200_000
    assert read.unreadable == 6


def test_job_rows_keep_only_semoss_tags_and_carry_no_statement_text() -> None:
    jobs, unreadable = parse_jobs(
        [
            job_row(ID_A),
            job_row(None, job_id="bquxjob_2"),
            job_row("not-a-tag", job_id="bquxjob_3"),
            job_row(ID_B, job_id="bad id"),
            job_row(ID_B, job_id="bquxjob_5", created=None),
            job_row(ID_B, job_id="bquxjob_6", error="accessDenied", state="DONE", cache_hit=None),
            job_row(ID_C, job_id="bquxjob_7", error="x; DROP", billed=None, mode="reservation"),
            ["short"],
        ],
        "semoss-prod",
        "us",
    )
    assert unreadable == 5
    first, failed, odd = jobs
    assert first.semoss_query_id == ID_A and first.bytes_billed == TIB // 4
    assert first.elapsed_ms == 1500 and first.cache_hit is False and not first.failed
    assert failed.failed and failed.error_reason == "accessDenied" and failed.cache_hit is None
    assert odd.error_reason == "error" and odd.reservation and odd.bytes_billed is None
    assert "query" not in first.model_dump()
    assert first.model_copy(update={"ended_at": None}).elapsed_ms is None


def test_a_query_sends_the_token_only_as_a_header_and_asks_for_billed_bytes() -> None:
    project = Project(answer([day_row()]))
    client = client_for(project)
    rows = client.query("semoss-prod", "us", "SELECT 1", date(2026, 12, 1), date(2026, 12, 2))
    assert rows == [day_row()]
    [request] = project.requests
    assert request.url.path == "/bigquery/v2/projects/semoss-prod/queries"
    assert request.headers["authorization"] == f"Bearer {TOKEN}"
    assert TOKEN not in str(request.url) and TOKEN.encode() not in request.content
    [body] = project.bodies()
    assert body["location"] == "US" and body["useLegacySql"] is False
    assert body["useQueryCache"] is False and body["maximumBytesBilled"] == str(1024**3)
    assert body["queryParameters"][0] == {
        "name": "start",
        "parameterType": {"type": "DATE"},
        "parameterValue": {"value": "2026-12-01"},
    }
    assert body["queryParameters"][1]["parameterValue"]["value"] == "2026-12-02"
    assert body["labels"] == {"semoss_cost": "usage_read"}
    client.close()


def test_locations_other_than_the_two_multi_regions_are_sent_as_given() -> None:
    project = Project(answer([]))
    client_for(project).query(
        "semoss-prod", "europe-west1", "S", date(2026, 12, 1), date(2026, 12, 2)
    )
    assert project.bodies()[0]["location"] == "europe-west1"


def test_a_running_job_is_polled_and_extra_pages_are_followed() -> None:
    naps: list[float] = []
    project = Project(
        answer([], complete=False),
        answer([], complete=False),
        answer([day_row(day="2026-12-01")], token="page-2"),
        answer([day_row(day="2026-12-02")]),
    )
    client = client_for(project, sleep=naps.append)
    rows = client.query("semoss-prod", "us", "S", date(2026, 12, 1), date(2026, 12, 3))
    assert [row[0] for row in rows] == ["2026-12-01", "2026-12-02"]
    assert naps == [2.0, 2.0]
    methods = [(r.method, r.url.path.rsplit("/", 1)[-1]) for r in project.requests]
    assert methods == [("POST", "queries"), *[("GET", "bquxjob_1")] * 3]
    assert project.requests[-1].url.params["pageToken"] == "page-2"
    assert project.requests[1].url.params["location"] == "US"


def test_a_job_that_runs_too_long_is_cancelled() -> None:
    ticks = iter([0.0, 10.0, 400.0])
    project = Project(answer([], complete=False))
    client = client_for(project, sleep=lambda _: None, clock=lambda: next(ticks))
    with pytest.raises(BigQueryError, match="did not finish within 300 seconds"):
        client.query("semoss-prod", "us", "S", date(2026, 12, 1), date(2026, 12, 2))
    cancelled = project.requests[-1]
    assert cancelled.method == "POST" and cancelled.url.path.endswith("/jobs/bquxjob_1/cancel")
    failing = Project(answer([], complete=False), httpx.ConnectError("down"))
    ticks = iter([0.0, 400.0])
    with pytest.raises(BigQueryError, match="did not finish"):
        client_for(failing, sleep=lambda _: None, clock=lambda: next(ticks)).query(
            "semoss-prod", "us", "S", date(2026, 12, 1), date(2026, 12, 2)
        )


@pytest.mark.parametrize(
    ("reply", "message"),
    [
        (
            httpx.Response(403, json={"error": {"status": "PERMISSION_DENIED", "message": TOKEN}}),
            "HTTP 403 .PERMISSION_DENIED.",
        ),
        (httpx.Response(401, text="not json " + TOKEN), "HTTP 401"),
        (httpx.Response(500, json={"error": {"status": "lowercase <script>"}}), "HTTP 500"),
        (
            httpx.Response(
                400,
                json={
                    "error": {
                        "status": "INVALID_ARGUMENT",
                        "errors": [{"reason": "bytesBilledLimitExceeded", "message": TOKEN}],
                    }
                },
            ),
            "more than 1 GiB",
        ),
        (
            httpx.Response(400, json={"error": {"errors": [{"reason": "invalidQuery"}]}}),
            r"\(invalidQuery\)",
        ),
        (httpx.Response(302, headers={"location": "https://evil.example/"}), "redirect"),
        (httpx.Response(200, json=["not", "an", "object"]), "cannot read"),
        (httpx.Response(200, json={"jobComplete": True}), "did not name the job"),
        (
            httpx.Response(200, json={"jobReference": {"jobId": "a/b"}, "jobComplete": True}),
            "did not name the job",
        ),
        (httpx.ConnectError(f"boom {TOKEN}"), "Could not reach BigQuery .ConnectError."),
    ],
)
def test_failures_are_safe_to_show_and_never_carry_the_token(reply: Any, message: str) -> None:
    with pytest.raises(BigQueryError, match=message) as caught:
        client_for(Project(reply)).query(
            "p-roject", "us", "S", date(2026, 12, 1), date(2026, 12, 2)
        )
    assert TOKEN not in str(caught.value) and "evil.example" not in str(caught.value)


def test_a_result_this_add_on_cannot_read_or_that_is_too_big_is_refused() -> None:
    def ask(*replies: httpx.Response) -> None:
        client_for(Project(*replies), sleep=lambda _: None).query(
            "semoss-prod", "us", "S", date(2026, 12, 1), date(2026, 12, 2)
        )

    with pytest.raises(BigQueryError, match="cannot read"):
        ask(httpx.Response(200, json={**answer([]).json(), "rows": "nope"}))
    with pytest.raises(BigQueryError, match="cannot read"):
        ask(httpx.Response(200, json={**answer([]).json(), "rows": [{"nope": 1}]}))
    with pytest.raises(BigQueryError, match="cannot read"):
        ask(answer([day_row()], token="x" * 5000))
    many = [day_row()] * 10_001
    with pytest.raises(BigQueryError, match="more than 20000 rows"):
        ask(answer(many, token="more"), answer(many, token="more"), answer(many))
    pages = [answer([day_row()], token=f"p{index}") for index in range(25)]
    with pytest.raises(BigQueryError, match="more pages"):
        ask(*pages)


def test_a_client_without_a_test_transport_checks_google_with_the_default_trust() -> None:
    client = QueryClient(settings())
    assert client.client.base_url == httpx.URL("https://bigquery.googleapis.com")
    assert client.client.follow_redirects is False
    client.close()


def test_odd_numbers_and_times_are_read_as_missing_not_guessed() -> None:
    read = parse_day_rows([day_row(jobs="many"), day_row(billed="1e999")], "p", "us", PRICE)
    assert read.lines == [] and read.unreadable == 2
    [job], _ = parse_jobs(
        [job_row(created="2026-12-01T10:00:01", ended="soon", billed="lots", slots="NaN")],
        "semoss-prod",
        "us",
    )
    assert job.created_at == datetime(2026, 12, 1, 10, 0, 1, tzinfo=UTC)
    assert job.ended_at is None and job.bytes_billed is None and job.slot_ms is None


def test_non_string_cells_are_read_as_missing() -> None:
    body = {
        **answer([]).json(),
        "rows": [{"f": [{"v": "x"}, {"v": None}, {"v": 5}, "odd", {}]}],
    }
    [row] = client_for(Project(httpx.Response(200, json=body))).query(
        "semoss-prod", "us", "S", date(2026, 12, 1), date(2026, 12, 2)
    )
    assert row == ["x", None, None, None, None]


def test_the_collector_reads_every_project_and_location_and_says_what_it_left_out() -> None:
    project = Project(
        answer([day_row(), day_row(mode="reservation", jobs="3", slots="3600000"), ["bad"]]),
        answer([day_row(day="2026-12-01", billed=str(TIB))]),
        answer([]),
        answer([]),
    )
    config = settings(projects=["semoss-prod", "semoss-dev"], locations=["us", "eu"])
    collected = BigQueryCollector(
        config, QueryClient(config, httpx.MockTransport(project))
    ).collect(WINDOW)
    assert [(line.project, line.location) for line in collected.lines] == [
        ("semoss-prod", "us"),
        ("semoss-prod", "eu"),
    ]
    texts = [b["query"] for b in project.bodies()]
    assert "`semoss-prod`.`region-us`" in texts[0] and "`semoss-dev`.`region-eu`" in texts[3]
    notes = " ".join(collected.notes)
    assert "3 queries in semoss-prod (us) ran in a reservation (1.00 slot-hours)" in notes
    assert "1 result rows for semoss-prod in us" in notes
    assert "One price per TiB is applied to every location" in notes
    assert "first TiB each month" in notes and "No price per TiB" not in notes


def test_the_collector_says_so_when_nothing_came_back_or_no_price_is_set() -> None:
    config = settings(tib_usd=None)
    client = QueryClient(config, httpx.MockTransport(Project(answer([]))))
    notes = " ".join(BigQueryCollector(config, client).collect(WINDOW).notes)
    assert "no on-demand query usage" in notes and "dollars are unavailable" in notes
    assert "One price per TiB" not in notes


def test_the_collector_lists_labelled_jobs_and_counts_unreadable_rows() -> None:
    config = settings()
    project = Project(answer([job_row(ID_A), ["short"]]))
    client = QueryClient(config, httpx.MockTransport(project))
    jobs, notes = BigQueryCollector(config, client).jobs(WINDOW)
    assert [job.semoss_query_id for job in jobs] == [ID_A]
    assert notes == [
        "1 BigQuery history rows for semoss-prod in us could not be read and were left out."
    ]
    assert "semoss:" in project.bodies()[0]["query"]


def test_totals_by_project_leave_a_project_with_an_unpriced_day_without_dollars() -> None:
    priced = parse_day_rows([day_row(billed=str(TIB))], "a", "us", PRICE).lines
    more = parse_day_rows([day_row(day="2026-12-02", billed=str(TIB))], "a", "us", PRICE).lines
    unpriced = parse_day_rows([day_row()], "b", "us", None).lines
    totals = totals_by_project([*priced, *more, *unpriced])
    assert totals["a"] == (2 * TIB, Decimal("12.500000"), 8)
    assert totals["b"] == (TIB // 2, None, 4)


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
    jobs, _ = parse_jobs(rows, "semoss-prod", "us")
    options: dict[str, Any] = {
        "window": WINDOW,
        "engine_ids": {"db-1"},
        "tib_usd": PRICE,
        "tolerance_seconds": 120,
    }
    return compare_queries(events, jobs, **{**options, **kwargs})


def by_status(found: Any) -> dict[str, list[Any]]:
    out: dict[str, list[Any]] = {}
    for item in found.rows:
        out.setdefault(item.status, []).append(item)
    return out


def test_a_labelled_job_matches_and_is_priced_from_google_billed_bytes() -> None:
    found = compare([event(ID_A)], [job_row(billed=str(TIB // 4))])
    [row] = by_status(found)["matched"]
    assert row.bytes_billed == TIB // 4 and row.amount_usd == Decimal("1.562500")
    assert row.billing == "on_demand" and row.start_gap_seconds == Decimal("1")
    assert row.job_id == "bquxjob_1" and row.bigquery_duration_ms == 1500
    assert found.summary == {"matched": 1} and "billed for that job" in found.notes[-1]
    assert "SEMOSS_COST_BIGQUERY_ENGINE_IDS" not in " ".join(found.notes)


def test_a_price_is_left_out_when_the_job_cannot_be_priced_and_says_why() -> None:
    cases = {
        "reservation": (job_row(mode="reservation"), "billed by capacity"),
        "running": (job_row(state="RUNNING", billed=None), "had not finished"),
        "no bytes": (job_row(billed=None), "no billed bytes"),
    }
    for name, (row, text) in cases.items():
        [found] = compare([event(ID_A)], [row]).rows
        assert found.amount_usd is None and text in found.detail, name
    [reserved] = compare([event(ID_A)], [job_row(mode="reservation")]).rows
    assert reserved.billing == "reservation"
    [cached] = compare([event(ID_A)], [job_row(cache_hit="true", billed="0")]).rows
    assert cached.amount_usd == 0 and "answered from the cache" in cached.detail
    [free] = compare([event(ID_A)], [job_row(billed=str(TIB))], tib_usd=None).rows
    assert free.amount_usd is None and free.bytes_billed == TIB


def test_a_difference_in_start_or_outcome_is_flagged_not_hidden() -> None:
    far = job_row(ID_A, created="2026-12-01T10:30:00.000Z")
    [late] = compare([event(ID_A)], [far]).rows
    assert late.status == "differs" and "apart (more than 120 s)" in late.detail
    failed_there = job_row(ID_A, error="invalidQuery")
    [one] = compare([event(ID_A, failed=False)], [failed_there]).rows
    assert one.status == "differs" and "BigQuery says it failed" in one.detail
    [two] = compare([event(ID_A, failed=True)], [job_row(ID_A)]).rows
    assert two.status == "differs" and "SEMOSS says it failed" in two.detail
    [unknown] = compare([event(ID_A, failed=None)], [failed_there]).rows
    assert unknown.status == "matched"
    [running] = compare([event(ID_A, failed=True)], [job_row(ID_A, state="RUNNING")]).rows
    assert running.status == "matched"


def test_every_other_status_says_what_is_missing() -> None:
    found = compare(
        [event(ID_A), event(ID_B, database="other"), event(ID_C, minute=5)],
        [job_row(ID_B, job_id="bquxjob_b"), job_row(ID_C, job_id="j1"), job_row(ID_C, job_id="j2")],
        engine_ids={"db-1"},
    )
    groups = by_status(found)
    assert [r.semoss_query_id for r in groups["semoss_only"]] == [ID_A]
    assert "No BigQuery job carries this query's id" in groups["semoss_only"][0].detail
    assert [r.job_id for r in groups["bigquery_only"]] == ["bquxjob_b"]
    assert "not listed as BigQuery" in groups["bigquery_only"][0].detail
    assert groups["duplicate_tag"][0].semoss_query_id == ID_C
    assert "2 BigQuery jobs carry this id" in groups["duplicate_tag"][0].detail
    unseen = compare([], [job_row(ID_A)]).rows[0]
    assert unseen.status == "bigquery_only" and "no SEMOSS row with this id" in unseen.detail
    assert [r.status for r in found.rows] == [
        "duplicate_tag",
        "bigquery_only",
        "semoss_only",
    ]


def test_without_listed_engines_only_labelled_jobs_are_compared_and_it_says_so() -> None:
    found = compare([event(ID_A), event(ID_B)], [job_row(ID_A)], engine_ids=set())
    assert found.summary == {"matched": 1}
    assert "SEMOSS_COST_BIGQUERY_ENGINE_IDS" in found.notes[0]


def test_only_events_in_the_window_and_of_kind_database_count() -> None:
    other = event(ID_B, day=5)
    chat = CostEvent(
        event_id=ID_C,
        kind="model",
        resource_id="db-1",
        occurred_at=datetime(2026, 12, 1, 10, tzinfo=UTC),
    )
    found = compare([event(ID_A), other, chat], [job_row(ID_A)])
    assert found.summary == {"matched": 1}


def test_a_long_list_is_cut_but_counted() -> None:
    ids = [f"{index:08d}-1111-4111-8111-111111111111" for index in range(230)]
    found = compare([], [job_row(tag, job_id=f"j{n}") for n, tag in enumerate(ids)])
    assert len(found.rows) == 200 and found.rows_total == 230


def app_at_december(tmp_path: Path, project: Project, **changes: Any) -> Any:
    return create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: datetime(2026, 12, 3, tzinfo=UTC),
        bigquery=settings(engine_ids=["db-1"], **changes),
        bigquery_transport=httpx.MockTransport(project),
    )


def test_the_routes_sync_estimate_and_compare_without_leaking_the_token(tmp_path: Path) -> None:
    usage = answer([day_row(day="2026-12-01"), day_row(day="2026-12-01", mode="reservation")])
    project = Project(usage, answer([job_row(ID_A)]))
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    with TestClient(app_at_december(tmp_path, project), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        status = client.get("/platform/bigquery/status", headers=auth).json()
        assert status["enabled"] and status["price_set"] and status["last_sync_at"] is None
        assert status["projects"] == ["semoss-prod"] and status["locations"] == ["us"]
        synced = client.post("/platform/bigquery/sync", json={"window": window}, headers=auth)
        assert synced.status_code == 200, synced.text
        assert synced.json()["lines"] == 1 and synced.json()["priced_lines"] == 1
        assert any("ran in a reservation" in note for note in synced.json()["notes"])
        assert client.post(
            "/platform/sync/database", json={"window": window}, headers=auth
        ).is_success
        estimates = client.post("/platform/bigquery/estimates", json=window, headers=auth).json()
        assert estimates["totals"]["semoss-prod"] == {
            "bytes_billed": TIB // 2,
            "known_usd": "3.125000",
            "jobs": 4,
        }
        assert estimates["days_with_usage"] == 1 and estimates["days_in_window"] == 1
        status = client.get("/platform/bigquery/status", headers=auth).json()
        assert status["last_result"]["lines"] == 1 and status["days_covered"] == [
            "2026-12-01",
            "2026-12-01",
        ]
        response = client.post("/platform/bigquery/queries", json={"window": window}, headers=auth)
        assert response.status_code == 200, response.text
        # The fake SEMOSS ids are not UUIDs, so its two queries have no labelled job.
        assert response.json()["summary"] == {"semoss_only": 2, "bigquery_only": 1}
        assert TOKEN not in response.text and TOKEN not in synced.text
    again = Project(answer([day_row(day="2026-12-01", jobs="9")]))
    refreshed = app_at_december(tmp_path, again)
    with TestClient(refreshed, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        assert client.post(
            "/platform/bigquery/sync", json={"window": window}, headers=auth
        ).is_success
        lines = client.post("/platform/bigquery/estimates", json=window, headers=auth).json()
        # a second sync replaces the day, it does not add to it
        assert [line["jobs"] for line in lines["lines"]] == [9]


def test_the_routes_are_admin_only_off_unless_enabled_and_report_failures(tmp_path: Path) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    failing = Project(httpx.Response(403, json={"error": {"status": "PERMISSION_DENIED"}}))
    with TestClient(app_at_december(tmp_path, failing), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        for path in ("sync", "queries"):
            response = client.post(
                f"/platform/bigquery/{path}", json={"window": window}, headers=admin
            )
            assert response.status_code == 502 and "HTTP 403" in response.text
            assert TOKEN not in response.text
        assert (
            client.post(
                "/platform/bigquery/queries",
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
                f"/platform/bigquery/{path}",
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
        bigquery=BigQuerySettings(),
    )
    with TestClient(plain, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.get("/platform/bigquery/status", headers=admin).json() == {"enabled": False}
        bodies: list[tuple[str, dict[str, Any]]] = [
            ("sync", {"window": window}),
            ("estimates", dict(window)),
            ("queries", {"window": window}),
        ]
        for path, body in bodies:
            sent = client.post(f"/platform/bigquery/{path}", json=body, headers=admin)
            assert sent.status_code == 404, path


def test_a_failure_to_get_a_token_is_reported_without_internals(tmp_path: Path) -> None:
    def refuse() -> str:
        raise BigQueryError("Google could not give this add-on an access token (RuntimeError).")

    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "adc.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: datetime(2026, 12, 3, tzinfo=UTC),
        bigquery=settings(token=None, adc=True),
        bigquery_transport=httpx.MockTransport(Project(answer([]))),
        bigquery_adc=refuse,
    )
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        sent = client.post("/platform/bigquery/sync", json={"window": window}, headers=admin)
        assert sent.status_code == 502 and "access token" in sent.text
    working = create_platform_app(
        enabled=True,
        database_path=tmp_path / "adc2.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(FakeSemoss()),
        now=lambda: datetime(2026, 12, 3, tzinfo=UTC),
        bigquery=settings(token=None, adc=True),
        bigquery_transport=httpx.MockTransport(Project(answer([day_row()]))),
        bigquery_adc=lambda: "adc-token",
    )
    with TestClient(working, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        sent = client.post("/platform/bigquery/sync", json={"window": window}, headers=admin)
        assert sent.status_code == 200, sent.text


def test_the_forecast_adds_a_series_per_project_and_notes_unpriced_days(tmp_path: Path) -> None:
    rows = [
        day_row(day=(FIRST + timedelta(days=i)).isoformat(), billed=str(TIB // 10))
        for i in range(30)
    ]
    project = Project(answer(rows))
    app = app_for(
        tmp_path,
        FakeSemoss(),
        bigquery=settings(),
        bigquery_transport=httpx.MockTransport(project),
    )
    window = {"start": FIRST.isoformat(), "end": (FIRST + timedelta(days=30)).isoformat()}
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        assert client.post(
            "/platform/bigquery/sync", json={"window": window}, headers=auth
        ).is_success
        body = client.post("/platform/forecast/series", json={"horizon_days": 7}, headers=auth)
        assert body.status_code == 200, body.text
        found = {s["id"]: s for s in body.json()["series"]}
        series = found["bigquery:semoss-prod"]
        assert series["basis"] == "bigquery_usage_estimate" and "estimate" in series["basis_text"]
    (tmp_path / "unpriced").mkdir()
    app = app_for(
        tmp_path / "unpriced",
        FakeSemoss(),
        bigquery=settings(tib_usd=None),
        bigquery_transport=httpx.MockTransport(Project(answer([day_row(day=FIRST.isoformat())]))),
    )
    window = {"start": FIRST.isoformat(), "end": (FIRST + timedelta(days=1)).isoformat()}
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        assert client.post(
            "/platform/bigquery/sync", json={"window": window}, headers=auth
        ).is_success
        body = client.post(
            "/platform/forecast/series", json={"horizon_days": 7}, headers=auth
        ).json()
        assert any("no dollar figure" in note for note in body["notes"])
