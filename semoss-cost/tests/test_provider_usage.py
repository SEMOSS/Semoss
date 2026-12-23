import json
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

from semoss_cost import provider_usage
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.provider_reconcile import engine_key, model_key, reconcile_provider
from semoss_cost.provider_usage import (
    ProviderClient,
    ProviderCollection,
    ProviderCollector,
    ProviderError,
    ProviderLine,
    ProviderSettings,
    resolve_key,
)
from semoss_cost.semoss_usage import UNKNOWN_MODEL, NativeUsageRow, SyncWindow

KEY = "sk-admin-secret-key-value"
WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 3))
DAY = {"start": "2026-12-01", "end": "2026-12-02"}


def stamp(day: int) -> int:
    return int(datetime(2026, 12, day, tzinfo=UTC).timestamp())


def iso(day: int) -> str:
    return f"2026-12-{day:02d}T00:00:00Z"


def settings(provider: str = "openai", **changes: Any) -> ProviderSettings:
    values: dict[str, Any] = {"provider": provider, "enabled": True, "admin_key": SecretStr(KEY)}
    return ProviderSettings(**{**values, **changes})


def page(buckets: list[dict[str, Any]], *, more: bool = False, token: str | None = None) -> Any:
    return httpx.Response(
        200, json={"object": "page", "data": buckets, "has_more": more, "next_page": token}
    )


def openai_bucket(day: int, *results: dict[str, Any]) -> dict[str, Any]:
    return {
        "object": "bucket",
        "start_time": stamp(day),
        "end_time": stamp(day + 1),
        "results": list(results),
    }


def openai_usage(model: str | None = "gpt-5", **changes: Any) -> dict[str, Any]:
    return {
        "object": "organization.usage.completions.result",
        "input_tokens": 1000,
        "output_tokens": 200,
        "input_cached_tokens": 100,
        "num_model_requests": 4,
        "model": model,
        "project_id": "proj_a",
        **changes,
    }


def openai_cost(
    value: object = 0.5, item: str | None = "gpt-5, input", **changes: Any
) -> dict[str, Any]:
    return {
        "object": "organization.costs.result",
        "amount": {"value": value, "currency": "usd"},
        "line_item": item,
        "project_id": "proj_a",
        **changes,
    }


def anthropic_bucket(day: int, *results: dict[str, Any]) -> dict[str, Any]:
    return {"starting_at": iso(day), "ending_at": iso(day + 1), "results": list(results)}


def anthropic_usage(
    model: str | None = "claude-sonnet-4-5-20250929", **changes: Any
) -> dict[str, Any]:
    return {
        "uncached_input_tokens": 1000,
        "cache_creation": {"ephemeral_1h_input_tokens": 30, "ephemeral_5m_input_tokens": 20},
        "cache_read_input_tokens": 400,
        "output_tokens": 200,
        "model": model,
        "workspace_id": "wrkspc_a",
        **changes,
    }


def anthropic_cost(cents: object = "123.45", **changes: Any) -> dict[str, Any]:
    return {
        "amount": cents,
        "currency": "USD",
        "description": "Claude Sonnet 4.5 Usage - Input Tokens",
        "cost_type": "tokens",
        "model": "claude-sonnet-4-5-20250929",
        "token_type": "uncached_input_tokens",
        "workspace_id": "wrkspc_a",
        **changes,
    }


class Provider:
    """Plays a provider's report API: scripted answers, and a record of what was asked."""

    def __init__(self, *answers: Any) -> None:
        self.answers = list(answers)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        reply = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(reply, Exception):
            raise reply
        return reply  # type: ignore[no-any-return]


def client_for(provider: Provider, config: ProviderSettings | None = None) -> ProviderClient:
    return ProviderClient(config or settings(), httpx.MockTransport(provider))


def test_settings_are_off_by_default_and_read_from_the_environment(tmp_path: Path) -> None:
    for name in ("openai", "anthropic"):
        assert ProviderSettings.from_env(name, {}).enabled is False  # type: ignore[arg-type]
    base = {
        "SEMOSS_COST_OPENAI_ENABLED": "true",
        "SEMOSS_COST_OPENAI_ADMIN_KEY": f" {KEY} ",
        "SEMOSS_COST_OPENAI_PROJECT_IDS": "proj_a, proj_b",
        "SEMOSS_COST_OPENAI_MODELS": "engine-1=gpt-5, engine_2 = gpt-4.1",
    }
    loaded = ProviderSettings.from_env("openai", base)
    assert loaded.enabled and loaded.scope_ids == ["proj_a", "proj_b"]
    assert loaded.models == {"engine-1": "gpt-5", "engine_2": "gpt-4.1"}
    assert loaded.admin_key is not None and loaded.admin_key.get_secret_value() == KEY
    assert KEY not in repr(loaded) and KEY not in loaded.model_dump_json()
    file = tmp_path / "key"
    file.write_text(f"{KEY}\n")
    anthropic = ProviderSettings.from_env(
        "anthropic",
        {
            "SEMOSS_COST_ANTHROPIC_ENABLED": "true",
            "SEMOSS_COST_ANTHROPIC_ADMIN_KEY_FILE": str(file),
            "SEMOSS_COST_ANTHROPIC_WORKSPACE_IDS": "wrkspc_a",
            "SEMOSS_COST_ANTHROPIC_CA": str(tmp_path / "ca.pem"),
        },
    )
    assert anthropic.admin_key is None and anthropic.key_file == file
    assert anthropic.scope_ids == ["wrkspc_a"] and anthropic.ca_file == tmp_path / "ca.pem"


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"SEMOSS_COST_OPENAI_ENABLED": "yes"}, "must be true or false"),
        ({"SEMOSS_COST_OPENAI_ADMIN_KEY": ""}, "Set exactly one of"),
        ({"SEMOSS_COST_OPENAI_ADMIN_KEY_FILE": "x"}, "Set exactly one of"),
        ({"SEMOSS_COST_OPENAI_PROJECT_IDS": "a b"}, "String should match"),
        ({"SEMOSS_COST_OPENAI_MODELS": "engine-1"}, "look like engine_id=model_name"),
        ({"SEMOSS_COST_OPENAI_MODELS": "bad id=gpt-5"}, "String should match"),
        ({"SEMOSS_COST_OPENAI_MODELS": "engine-1=gpt 5!"}, "String should match"),
    ],
)
def test_bad_settings_are_refused(changes: dict[str, str], message: str) -> None:
    env = {
        "SEMOSS_COST_OPENAI_ENABLED": "true",
        "SEMOSS_COST_OPENAI_ADMIN_KEY": KEY,
        **changes,
    }
    with pytest.raises(ValueError, match=message):
        ProviderSettings.from_env("openai", env)
    with pytest.raises(ValueError, match="exactly one admin key"):
        ProviderSettings(enabled=True)


def test_an_empty_key_file_is_refused_and_a_key_file_is_read_again_on_every_use(
    tmp_path: Path,
) -> None:
    file = tmp_path / "key"
    file.write_text("\n")
    with pytest.raises(ValueError, match="KEY_FILE is empty"):
        ProviderSettings.from_env(
            "openai",
            {"SEMOSS_COST_OPENAI_ENABLED": "true", "SEMOSS_COST_OPENAI_ADMIN_KEY_FILE": str(file)},
        )
    file.write_text("first\n")
    rotating = settings(admin_key=None, key_file=file)
    assert resolve_key(rotating) == "first"
    file.write_text("second\n")
    assert resolve_key(rotating) == "second"
    file.write_text(" \n")
    with pytest.raises(ProviderError, match="key is empty"):
        resolve_key(rotating)
    file.unlink()
    with pytest.raises(ProviderError, match="could not be read"):
        resolve_key(rotating)


def test_openai_usage_and_costs_become_lines_and_the_key_is_only_a_bearer_header() -> None:
    provider = Provider(
        page([openai_bucket(1, openai_usage(), openai_usage("gpt-4.1", num_model_requests=None))]),
        page([openai_bucket(1, openai_cost(0.5), openai_cost(0.25, "gpt-4.1, output"))]),
    )
    client = client_for(provider, settings(scope_ids=["proj_a", "proj_b"]))
    collection = ProviderCollector(settings(scope_ids=["proj_a", "proj_b"]), client).collect(WINDOW)
    tokens = [line for line in collection.lines if line.kind == "tokens"]
    costs = [line for line in collection.lines if line.kind == "cost"]
    five = next(line for line in tokens if line.model == "gpt-5")
    assert (five.input_tokens, five.output_tokens, five.cached_input_tokens) == (1000, 200, 100)
    assert five.requests == 4 and five.scope == "proj_a" and five.day == date(2026, 12, 1)
    assert five.formula == (
        "Reported by OpenAI: 4 requests, 1,000 input and 200 output tokens, 100 cached input"
    )
    assert next(line for line in tokens if line.model == "gpt-4.1").requests is None
    assert {(line.item, line.amount_usd) for line in costs} == {
        ("gpt-5, input", Decimal("0.500000")),
        ("gpt-4.1, output", Decimal("0.250000")),
    }
    assert all(line.model is None for line in costs)
    usage_request, cost_request = provider.requests
    assert usage_request.url.path == "/v1/organization/usage/completions"
    assert cost_request.url.path == "/v1/organization/costs"
    assert usage_request.headers["authorization"] == f"Bearer {KEY}"
    assert "x-api-key" not in usage_request.headers
    assert KEY not in str(usage_request.url)
    query = usage_request.url.params
    assert query["start_time"] == str(stamp(1)) and query["end_time"] == str(stamp(3))
    assert query["bucket_width"] == "1d" and query["limit"] == "31"
    assert query.get_list("group_by") == ["model", "project_id"]
    assert query.get_list("project_ids") == ["proj_a", "proj_b"]
    assert cost_request.url.params.get_list("group_by") == ["line_item", "project_id"]
    assert any("not a model" in note for note in collection.notes)
    assert any("every caller" in note for note in collection.notes)


def test_anthropic_cents_become_dollars_and_cache_writes_are_added_up() -> None:
    config = settings("anthropic", scope_ids=["wrkspc_a"])
    provider = Provider(
        page([anthropic_bucket(1, anthropic_usage(), anthropic_usage(workspace_id=None))]),
        page(
            [
                anthropic_bucket(
                    1,
                    anthropic_cost("123.45"),
                    anthropic_cost("50", workspace_id="wrkspc_other"),
                    anthropic_cost(
                        "7", model=None, description="Web search", cost_type="web_search"
                    ),
                )
            ]
        ),
    )
    collection = ProviderCollector(config, client_for(provider, config)).collect(WINDOW)
    tokens = [line for line in collection.lines if line.kind == "tokens"]
    scoped = next(line for line in tokens if line.scope == "wrkspc_a")
    assert (scoped.input_tokens, scoped.cached_input_tokens, scoped.cache_write_tokens) == (
        1000,
        400,
        50,
    )
    assert scoped.requests is None and scoped.output_tokens == 200
    assert next(line for line in tokens if line.scope == "").model == "claude-sonnet-4-5-20250929"
    costs = {line.item: line for line in collection.lines if line.kind == "cost"}
    assert costs["Claude Sonnet 4.5 Usage - Input Tokens"].amount_usd == Decimal("1.234500")
    assert costs["Web search"].model is None and costs["Web search"].amount_usd == Decimal("0.07")
    # a workspace the operator did not list is left out of the costs, as the filter does for usage
    assert len([line for line in collection.lines if line.kind == "cost"]) == 2
    usage_request, cost_request = provider.requests
    assert usage_request.url.path == "/v1/organizations/usage_report/messages"
    assert cost_request.url.path == "/v1/organizations/cost_report"
    assert usage_request.headers["x-api-key"] == KEY
    assert usage_request.headers["anthropic-version"] == "2023-06-01"
    assert "authorization" not in usage_request.headers
    assert usage_request.url.params["starting_at"] == iso(1)
    assert usage_request.url.params["ending_at"] == iso(3)
    assert usage_request.url.params.get_list("group_by[]") == ["model", "workspace_id"]
    assert usage_request.url.params.get_list("workspace_ids[]") == ["wrkspc_a"]
    assert cost_request.url.params.get_list("group_by[]") == ["description", "workspace_id"]
    assert "workspace_ids[]" not in cost_request.url.params
    assert any("Priority Tier" in note for note in collection.notes)


def test_the_same_group_in_two_buckets_rows_adds_up_and_days_outside_the_window_are_skipped() -> (
    None
):
    provider = Provider(
        page(
            [
                openai_bucket(1, openai_usage(), openai_usage()),
                openai_bucket(5, openai_usage()),
            ]
        ),
        page(
            [openai_bucket(2, openai_cost(0.5), openai_cost(0.5)), openai_bucket(9, openai_cost(9))]
        ),
    )
    lines = ProviderCollector(settings(), client_for(provider)).collect(WINDOW).lines
    [tokens] = [line for line in lines if line.kind == "tokens"]
    assert tokens.input_tokens == 2000 and tokens.requests == 8
    [cost] = [line for line in lines if line.kind == "cost"]
    assert cost.amount_usd == Decimal("1.000000") and cost.day == date(2026, 12, 2)


def test_rows_that_cannot_be_read_are_counted_not_guessed() -> None:
    provider = Provider(
        page(
            [
                openai_bucket(
                    1,
                    openai_usage(),
                    openai_usage(input_tokens=None),
                    openai_usage(output_tokens=-5),
                    openai_usage(output_tokens=1.5),
                    openai_usage(output_tokens=True),
                    openai_usage(output_tokens="1e999"),
                    "not an object",  # type: ignore[arg-type]
                    openai_usage("bad model name!", input_tokens="7"),
                )
            ]
        ),
        page(
            [
                openai_bucket(
                    1,
                    openai_cost(0.5),
                    openai_cost(-1),
                    openai_cost("cheap"),
                    openai_cost(2, amount={"value": 2, "currency": "eur"}),
                    {"amount": "nope"},
                    openai_cost(1, item=None),
                    openai_cost(1, project_id="bad id"),
                )
            ]
        ),
    )
    collection = ProviderCollector(settings(), client_for(provider)).collect(WINDOW)
    assert collection.notes[0] == "10 result rows could not be read and were left out."
    tokens = [line for line in collection.lines if line.kind == "tokens"]
    assert {line.model for line in tokens} == {"gpt-5", None}
    odd = next(line for line in tokens if line.model is None)
    assert odd.input_tokens == 7
    costs = [line for line in collection.lines if line.kind == "cost"]
    assert sorted(line.item for line in costs) == ["", "gpt-5, input", "gpt-5, input"]
    assert {line.scope for line in costs} == {"", "proj_a"}


def test_anthropic_rows_that_cannot_be_read_are_counted_and_days_outside_are_skipped() -> None:
    config = settings("anthropic")
    provider = Provider(
        page(
            [
                anthropic_bucket(
                    1,
                    anthropic_usage(),
                    anthropic_usage(uncached_input_tokens="many"),
                    anthropic_usage(output_tokens=None),
                    anthropic_usage(cache_creation=None, cache_read_input_tokens="x", model="c1"),
                    "not an object",  # type: ignore[arg-type]
                ),
                anthropic_bucket(7, anthropic_usage()),
            ]
        ),
        page(
            [
                anthropic_bucket(
                    1,
                    anthropic_cost("12"),
                    anthropic_cost(None),
                    anthropic_cost("-3"),
                    anthropic_cost("5", currency="EUR"),
                    "not an object",  # type: ignore[arg-type]
                    anthropic_cost("2", description=None, workspace_id="bad id"),
                ),
                anthropic_bucket(7, anthropic_cost("99")),
            ]
        ),
    )
    collection = ProviderCollector(config, client_for(provider, config)).collect(WINDOW)
    assert collection.notes[0] == "7 result rows could not be read and were left out."
    tokens = [line for line in collection.lines if line.kind == "tokens"]
    odd = next(line for line in tokens if line.model == "c1")
    assert odd.cache_write_tokens is None and odd.cached_input_tokens is None
    assert len(tokens) == 2
    assert sorted(line.amount_usd or 0 for line in collection.lines if line.kind == "cost") == [
        Decimal("0.02"),
        Decimal("0.12"),
    ]


def test_a_window_with_no_model_usage_says_so() -> None:
    provider = Provider(page([openai_bucket(1)]), page([openai_bucket(1)]))
    notes = ProviderCollector(settings(), client_for(provider)).collect(WINDOW).notes
    assert any("reported no model usage" in note for note in notes)


def test_pages_are_followed_with_the_providers_own_token() -> None:
    provider = Provider(
        page([openai_bucket(1, openai_usage())], more=True, token="page_abc123"),
        page([openai_bucket(2, openai_usage())]),
        page([]),
    )
    lines = ProviderCollector(settings(), client_for(provider)).collect(WINDOW).lines
    assert [line.day.day for line in lines] == [1, 2]
    assert "page" not in provider.requests[0].url.params
    assert provider.requests[1].url.params["page"] == "page_abc123"
    assert provider.requests[1].url.params["start_time"] == str(stamp(1))


@pytest.mark.parametrize(
    ("reply", "message"),
    [
        (httpx.Response(401, json={"error": {"message": KEY}}), "HTTP 401.*admin key"),
        (httpx.Response(403, text=KEY), "HTTP 403"),
        (httpx.Response(500, text="<html>" + KEY), "HTTP 500"),
        (httpx.Response(302, headers={"location": "https://evil.example/"}), "redirect"),
        (httpx.Response(200, text="not json " + KEY), "cannot read"),
        (httpx.Response(200, json=["a"]), "cannot read"),
        (httpx.Response(200, json={"data": "nope"}), "cannot read"),
        (httpx.Response(200, json={"data": [{"results": []}]}), "cannot read"),
        (httpx.Response(200, json={"data": ["not a bucket"]}), "cannot read"),
        (
            httpx.Response(200, json={"data": [{"start_time": stamp(1), "results": 5}]}),
            "cannot read",
        ),
        (
            httpx.Response(200, json={"data": [{"start_time": "garbage", "results": []}]}),
            "cannot read",
        ),
        (httpx.Response(200, json={"data": [{"start_time": True, "results": []}]}), "cannot read"),
        (httpx.Response(200, json={"data": [{"start_time": 1e30, "results": []}]}), "cannot read"),
        (httpx.Response(200, json={"data": [], "has_more": True}), "cannot read"),
        (
            httpx.Response(200, json={"data": [], "has_more": True, "next_page": "a b"}),
            "cannot read",
        ),
        (httpx.ConnectError(f"boom {KEY}"), "Could not reach OpenAI .ConnectError."),
    ],
)
def test_failures_are_safe_to_show_and_never_carry_the_key(reply: Any, message: str) -> None:
    with pytest.raises(ProviderError, match=message) as caught:
        ProviderCollector(settings(), client_for(Provider(reply))).collect(WINDOW)
    assert KEY not in str(caught.value) and "evil.example" not in str(caught.value)


def test_too_many_results_or_pages_are_refused_not_kept_partly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(provider_usage, "MAX_RESULTS", 3)
    many = page([openai_bucket(1, *[openai_usage()] * 4)])
    with pytest.raises(ProviderError, match="more than 3 results"):
        ProviderCollector(settings(), client_for(Provider(many))).collect(WINDOW)
    monkeypatch.setattr(provider_usage, "MAX_PAGES", 2)
    endless = page([openai_bucket(1)], more=True, token="next")
    with pytest.raises(ProviderError, match="more pages than expected"):
        ProviderCollector(settings(), client_for(Provider(endless))).collect(WINDOW)


def test_a_client_without_a_test_transport_uses_the_providers_host() -> None:
    client = ProviderClient(settings("anthropic"))
    assert client.client.base_url == httpx.URL("https://api.anthropic.com")
    assert client.client.follow_redirects is False
    client.close()


def test_model_names_match_across_date_suffixes_and_engine_mappings() -> None:
    assert model_key("claude-sonnet-4-5-20250929") == "claudesonnet45"
    assert model_key("Claude Sonnet 4.5") == "claudesonnet45"
    assert model_key("gpt-4o-2024-08-06") == model_key("gpt-4o") == "gpt4o"
    assert model_key("gpt-5-latest") == "gpt5" and model_key("openai/gpt-5") == "gpt5"
    config = settings(models={"engine-9": "gpt-4o-2024-08-06"})
    assert engine_key("engine-9", {}, config) == "gpt4o"
    assert engine_key("engine-1", {"engine-1": "GPT 5"}, config) == "gpt5"
    assert engine_key("engine-2", {}, config) == "engine2"


def semoss_row(
    kind: str,
    tokens: int | None,
    *,
    engine: str = "engine-1",
    cost: int | None = None,
    day: int = 1,
) -> NativeUsageRow:
    return NativeUsageRow.model_validate(
        {
            "message_id": f"{kind}-{engine}-{day}-{tokens}-{cost}",
            "message_type": kind,
            "occurred_at": datetime(2026, 12, day, 1, tzinfo=UTC),
            "model_id": engine,
            "tokens": tokens,
            "cost_micros": cost,
        }
    )


def tokens_line(
    model: str, inp: int, out: int, *, provider: Any = "anthropic", day: int = 1
) -> ProviderLine:
    return ProviderLine(
        provider=provider,
        day=date(2026, 12, day),
        kind="tokens",
        model=model,
        scope="w",
        input_tokens=inp,
        output_tokens=out,
        formula="tokens",
    )


def cost_line(
    usd: str, model: str | None, *, provider: Any = "anthropic", day: int = 1
) -> ProviderLine:
    return ProviderLine(
        provider=provider,
        day=date(2026, 12, day),
        kind="cost",
        model=model,
        item="x",
        scope="w",
        amount_usd=Decimal(usd),
        formula="cost",
    )


NAMES = {"engine-1": "Claude Sonnet 4.5"}
SONNET = "claude-sonnet-4-5-20250929"


def reconcile(
    provider: Any, rows: list[NativeUsageRow], lines: list[ProviderLine], **kwargs: Any
) -> Any:
    return reconcile_provider(
        provider,
        rows,
        lines,
        window=WINDOW,
        names=kwargs.pop("names", NAMES),
        settings=kwargs.pop("settings", settings(provider)),
        **kwargs,
    )


def test_anthropic_agrees_when_tokens_and_dollars_match() -> None:
    rows = [semoss_row("INPUT", 1000), semoss_row("RESPONSE", 200, cost=1_234_500)]
    lines = [tokens_line(SONNET, 1000, 200), cost_line("1.2345", SONNET)]
    result = reconcile("anthropic", rows, lines)
    [row] = result.models
    assert row.verdict == "agrees" and row.status == "matched" and row.label == SONNET
    assert row.usd.check == "agrees" and row.provider.reported_usd == Decimal("1.2345")
    assert result.provider_reported_usd == Decimal("1.2345") and result.unattributed_usd is None
    assert result.counts["agrees"] == 1 and len(result.days) == 1
    assert any("uncached" in note for note in result.notes)


def test_a_difference_beyond_the_tolerance_is_flagged_and_within_it_is_not() -> None:
    rows = [semoss_row("INPUT", 1000), semoss_row("RESPONSE", 200, cost=1_000_000)]
    lines = [tokens_line(SONNET, 1040, 200), cost_line("1.0", SONNET)]
    assert reconcile("anthropic", rows, lines).models[0].verdict == "agrees"
    lines = [tokens_line(SONNET, 1100, 200), cost_line("1.0", SONNET)]
    [row] = reconcile("anthropic", rows, lines).models
    assert row.verdict == "differs" and row.input_tokens.check == "differs"
    assert any("above 5%" in flag for flag in row.flags)
    [loose] = reconcile("anthropic", rows, lines, tolerance_percent=Decimal(20)).models
    assert loose.verdict == "agrees"


def test_missing_cost_or_tokens_make_a_row_incomplete_not_agreeing() -> None:
    rows = [semoss_row("INPUT", 1000), semoss_row("RESPONSE", 200, cost=1_000_000)]
    [no_cost] = reconcile("anthropic", rows, [tokens_line(SONNET, 1000, 200)]).models
    assert no_cost.verdict == "incomplete" and no_cost.usd.check == "unknown"
    assert any("reported no cost" in flag for flag in no_cost.flags)
    partial = [semoss_row("INPUT", None), semoss_row("RESPONSE", 200, cost=None)]
    lines = [tokens_line(SONNET, 1000, 200), cost_line("1", SONNET)]
    [row] = reconcile("anthropic", partial, lines).models
    assert row.verdict == "incomplete"
    assert any("did not record tokens" in flag for flag in row.flags)
    assert any("recorded no cost" in flag for flag in row.flags)


def test_openai_compares_tokens_only_and_totals_dollars_it_cannot_tie_to_a_model() -> None:
    rows = [semoss_row("INPUT", 1000), semoss_row("RESPONSE", 200, cost=500_000)]
    lines = [
        tokens_line("gpt-5", 1000, 200, provider="openai"),
        cost_line("0.5", None, provider="openai"),
        cost_line("0.25", None, provider="openai", day=2),
    ]
    result = reconcile("openai", rows, lines, names={"engine-1": "GPT-5"})
    [row] = result.models
    assert row.verdict == "agrees" and row.usd is None
    assert row.provider.reported_usd is None
    assert result.provider_reported_usd == Decimal("0.75") and result.unattributed_usd == Decimal(
        "0.75"
    )
    assert any("cached tokens" in note for note in result.notes)
    assert all("(costs" not in item.key for item in result.models + result.days)


def test_a_model_on_one_side_only_says_which_side_and_what_to_do() -> None:
    rows = [
        semoss_row("INPUT", 10, engine="engine-2"),
        semoss_row("INPUT", 5, engine="unknown-model"),
    ]
    lines = [tokens_line("claude-haiku-4-5", 100, 20)]
    result = reconcile("anthropic", rows, lines, names={})
    by = {item.key: item for item in result.models}
    assert by["engine2"].status == "semoss_only"
    assert "another provider" in by["engine2"].flags[0]
    assert by["claudehaiku45"].status == "provider_only"
    assert "outside SEMOSS" in by["claudehaiku45"].flags[0]
    assert result.counts["one_side_only"] == 3
    nameless = reconcile(
        "anthropic",
        [semoss_row("INPUT", 5, engine=UNKNOWN_MODEL)],
        [],
        names={},
    )
    assert "without a model" in nameless.models[0].flags[0]


def test_days_reconcile_separately_and_nothing_stored_says_to_sync_first() -> None:
    rows = [
        row
        for day in (1, 2)
        for row in (
            semoss_row("INPUT", 1000, day=day),
            semoss_row("RESPONSE", 100, cost=1_000_000, day=day),
        )
    ]
    lines = [
        tokens_line(SONNET, 1000, 100, day=1),
        cost_line("1.0", SONNET, day=1),
        tokens_line(SONNET, 2000, 100, day=2),
        cost_line("1.0", SONNET, day=2),
    ]
    result = reconcile("anthropic", rows, lines)
    verdicts = {item.day.day: item.verdict for item in result.days if item.day}
    assert verdicts == {1: "agrees", 2: "differs"}
    empty = reconcile("openai", rows, [])
    assert empty.notes[0].startswith("No OpenAI usage is stored")


def test_save_replaces_only_that_providers_days(tmp_path: Path) -> None:
    ledger = OperationsLedger(tmp_path / "x.db")
    ledger.initialize()
    window = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))
    a = ProviderCollection(
        provider="openai", lines=[tokens_line("gpt-5", 1, 1, provider="openai")], notes=["n"]
    )
    b = ProviderCollection(provider="anthropic", lines=[tokens_line(SONNET, 2, 2)], notes=[])
    ledger.save_provider_lines(window, a)
    ledger.save_provider_lines(window, b)
    again = ProviderCollection(
        provider="openai", lines=[tokens_line("gpt-5", 9, 9, provider="openai")]
    )
    ledger.save_provider_lines(window, again)
    assert [line.input_tokens for line in ledger.provider_lines(window, "openai")] == [9]
    assert [line.input_tokens for line in ledger.provider_lines(window, "anthropic")] == [2]
    status = ledger.provider_status("openai")
    assert status["last_result"] == {"lines": 1, "notes": []}
    assert status["days_covered"] == ["2026-12-01", "2026-12-01"]
    assert ledger.provider_status("anthropic")["last_sync_at"] is not None


def app_at_december(tmp_path: Path, transport: Provider, **configs: ProviderSettings) -> Any:
    upstream = FakeSemoss()
    upstream.catalog = {
        "app": [],
        "engine": [{"ENTITY_ID": "engine-1", "ENTITY_NAME": "Claude Sonnet 4.5"}],
    }
    common = {
        "MODEL_ID": "engine-1",
        "TIME": "2026-12-01 01:00:00",
        "USER_ID": "alice",
        "USER_TYPE": "NATIVE",
    }
    upstream.model_rows = [
        {**common, "MESSAGE_ID": "in", "MESSAGE_TYPE": "INPUT", "TOKENS": 1000},
        {
            **common,
            "MESSAGE_ID": "out",
            "MESSAGE_TYPE": "RESPONSE",
            "TOKENS": 200,
            "COST_MICROS": 1_234_500,
        },
    ]
    return create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(upstream),
        now=lambda: datetime(2026, 12, 3, tzinfo=UTC),
        providers=configs,
        provider_transport=httpx.MockTransport(transport),
    )


def test_the_routes_sync_estimate_and_reconcile_without_leaking_the_key(tmp_path: Path) -> None:
    config = settings("anthropic")
    transport = Provider(
        page([anthropic_bucket(1, anthropic_usage(uncached_input_tokens=1000))]),
        page([anthropic_bucket(1, anthropic_cost("123.45"), anthropic_cost("7", model=None))]),
    )
    with TestClient(
        app_at_december(tmp_path, transport, anthropic=config), base_url=ORIGIN
    ) as client:
        auth = login(client, "alice")
        status = client.get("/platform/providers/status", headers=auth).json()
        assert status["enabled"] and list(status["providers"]) == ["anthropic"]
        assert status["providers"]["anthropic"]["last_sync_at"] is None
        synced = client.post(
            "/platform/providers/sync", json={"provider": "anthropic", "window": DAY}, headers=auth
        )
        assert synced.status_code == 200, synced.text
        assert synced.json()["token_lines"] == 1 and synced.json()["cost_lines"] == 2
        estimates = client.post(
            "/platform/providers/estimates", json={**DAY, "provider": "anthropic"}, headers=auth
        ).json()
        assert estimates["models"][SONNET] == {
            "requests": 0,
            "input_tokens": 1000,
            "output_tokens": 200,
            "cached_input_tokens": 400,
            "reported_usd": "1.234500",
        }
        assert estimates["reported_usd"] == "1.304500"
        assert estimates["unattributed_usd"] == "0.070000"
        assert estimates["total_lines"] == 3 and estimates["days_in_window"] == 1
        early = client.post(
            "/platform/providers/reconciliation",
            json={"provider": "anthropic", "window": DAY},
            headers=auth,
        )
        assert early.status_code == 409 and "Sync SEMOSS model usage" in early.text
        assert client.post("/platform/sync/model", json={"window": DAY}, headers=auth).is_success
        result = client.post(
            "/platform/providers/reconciliation",
            json={"provider": "anthropic", "window": DAY},
            headers=auth,
        )
        assert result.status_code == 200, result.text
        [row] = result.json()["models"]
        assert row["verdict"] == "agrees" and row["usd"]["check"] == "agrees"
        assert result.json()["unattributed_usd"] == "0.070000"
        assert KEY not in result.text and KEY not in synced.text
        assert (
            client.post(
                "/platform/providers/reconciliation",
                json={"provider": "anthropic", "window": DAY, "tolerance_percent": "101"},
                headers=auth,
            ).status_code
            == 422
        )
        status = client.get("/platform/providers/status", headers=auth).json()
        assert status["providers"]["anthropic"]["days_covered"] == ["2026-12-01", "2026-12-01"]


def test_the_routes_are_admin_only_off_unless_enabled_and_report_failures(tmp_path: Path) -> None:
    failing = Provider(httpx.Response(403, json={"error": KEY}))
    config = settings("openai")
    with TestClient(app_at_december(tmp_path, failing, openai=config), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        sent = client.post(
            "/platform/providers/sync", json={"provider": "openai", "window": DAY}, headers=admin
        )
        assert sent.status_code == 502 and "HTTP 403" in sent.text and KEY not in sent.text
        off = client.post(
            "/platform/providers/sync", json={"provider": "anthropic", "window": DAY}, headers=admin
        )
        assert off.status_code == 404 and "Anthropic usage is not enabled" in off.text
        bad = client.post(
            "/platform/providers/sync", json={"provider": "gemini", "window": DAY}, headers=admin
        )
        assert bad.status_code == 422
        reader = login(client, "bob")
        for method, path, body in (
            ("get", "status", None),
            ("post", "sync", {"provider": "openai", "window": DAY}),
            ("post", "estimates", {**DAY, "provider": "openai"}),
            ("post", "reconciliation", {"provider": "openai", "window": DAY}),
        ):
            sent = getattr(client, method)(
                f"/platform/providers/{path}", headers=reader, **({"json": body} if body else {})
            )
            assert sent.status_code == 403, path
    (tmp_path / "x").mkdir()
    plain = app_at_december(tmp_path / "x", Provider(page([])))
    with TestClient(plain, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.get("/platform/providers/status", headers=admin).json() == {"enabled": False}
        for path, body in (
            ("estimates", {**DAY, "provider": "openai"}),
            ("reconciliation", {"provider": "openai", "window": DAY}),
        ):
            assert (
                client.post(f"/platform/providers/{path}", json=body, headers=admin).status_code
                == 404
            ), path


def test_an_unreadable_key_file_is_a_safe_failure_on_sync(tmp_path: Path) -> None:
    file = tmp_path / "key"
    file.write_text(KEY)
    config = settings("openai", admin_key=None, key_file=file)
    with TestClient(
        app_at_december(tmp_path, Provider(page([])), openai=config), base_url=ORIGIN
    ) as client:
        admin = login(client, "alice")
        file.unlink()
        sent = client.post(
            "/platform/providers/sync", json={"provider": "openai", "window": DAY}, headers=admin
        )
        assert sent.status_code == 502 and "could not be read" in sent.text


def test_the_forecast_adds_a_series_per_provider_from_reported_dollars(tmp_path: Path) -> None:
    days = [FIRST + timedelta(days=i) for i in range(30)]
    buckets = [
        {
            "start_time": int(datetime.combine(day, datetime.min.time(), UTC).timestamp()),
            "results": [openai_cost(1.5)],
        }
        for day in days
    ]
    transport = Provider(page([]), page(buckets))
    app = app_for(
        tmp_path,
        FakeSemoss(),
        providers={"openai": settings("openai")},
        provider_transport=httpx.MockTransport(transport),
    )
    window = {"start": FIRST.isoformat(), "end": (FIRST + timedelta(days=30)).isoformat()}
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        sent = client.post(
            "/platform/providers/sync", json={"provider": "openai", "window": window}, headers=auth
        )
        assert sent.status_code == 200, sent.text
        body = client.post("/platform/forecast/series", json={"horizon_days": 7}, headers=auth)
        assert body.status_code == 200, body.text
        found = {s["id"]: s for s in body.json()["series"]}
        series = found["provider:openai"]
        assert series["basis"] == "provider_reported" and "not the invoice" in series["basis_text"]
        assert series["label"] == "OpenAI (provider report)"


def zilliz_day(day: int, *items: dict[str, Any], currency: str = "USD") -> dict[str, Any]:
    return {
        "intervalStart": iso(day),
        "intervalEnd": iso(day + 1),
        "total": 1,
        "currency": currency,
        "items": list(items),
    }


def zilliz_item(
    kind: str = "compute", amount: object = 1.25, cluster: str | None = "in01-abc", **changes: Any
) -> dict[str, Any]:
    properties = {"clusterId": cluster} if cluster else {}
    return {
        "costType": kind,
        "quantity": 2,
        "unit": "CU-hour",
        "amount": amount,
        "properties": properties,
        **changes,
    }


def zilliz_answer(*days: dict[str, Any]) -> Any:
    return httpx.Response(200, json={"code": 200, "data": {"results": list(days)}})


def test_zilliz_usage_becomes_cost_lines_per_cost_type_and_cluster() -> None:
    transport = Provider(
        zilliz_answer(
            zilliz_day(
                1,
                zilliz_item("compute", 1.25),
                zilliz_item("compute", "0.75"),
                zilliz_item("storage", 0.1),
                zilliz_item("data_transfer", 0.05, cluster=None),
            ),
            zilliz_day(2, zilliz_item("compute", 9)),
            zilliz_day(3, zilliz_item("compute", 99)),
        )
    )
    config = settings("zilliz")
    collection = ProviderCollector(config, client_for(transport, config)).collect(WINDOW)
    assert [
        (line.day.day, line.item, line.scope, line.amount_usd) for line in collection.lines
    ] == [
        (1, "compute", "in01-abc", Decimal("2.000000")),
        (1, "data_transfer", "", Decimal("0.050000")),
        (1, "storage", "in01-abc", Decimal("0.100000")),
        (2, "compute", "in01-abc", Decimal("9.000000")),
    ]
    assert all(line.kind == "cost" and line.model is None for line in collection.lines)
    assert collection.lines[0].formula == "Reported by Zilliz Cloud: $2.000000"
    [request] = transport.requests
    assert (
        request.method == "POST"
        and str(request.url) == "https://api.cloud.zilliz.com/v2/usage/query"
    )
    assert request.headers["authorization"] == f"Bearer {KEY}"
    assert json.loads(request.content) == {"start": iso(1), "end": iso(2)}  # end is inclusive
    assert any("no model or collection breakdown" in note for note in collection.notes)
    assert not any("model usage" in note for note in collection.notes)


def test_zilliz_is_asked_once_with_an_inclusive_end_and_a_quiet_window_says_so() -> None:
    transport = Provider(zilliz_answer())
    config = settings("zilliz")
    one_day = SyncWindow(start=date(2026, 12, 5), end=date(2026, 12, 6))
    collection = ProviderCollector(config, client_for(transport, config)).collect(one_day)
    [request] = transport.requests
    assert json.loads(request.content) == {"start": iso(5), "end": iso(5)}
    assert collection.lines == []
    assert any("reported no usage" in note for note in collection.notes)


def test_zilliz_clusters_can_be_limited_and_odd_items_are_counted_not_guessed() -> None:
    transport = Provider(
        zilliz_answer(
            zilliz_day(
                1,
                zilliz_item("compute", 1, cluster="in01-abc"),
                zilliz_item("compute", 5, cluster="in01-other"),
                zilliz_item("storage", 3, cluster=None),
                zilliz_item("compute", "lots"),
                zilliz_item("compute", -1),
                zilliz_item("compute", True),
                "not an item",
            ),
            zilliz_day(2, zilliz_item("compute", 1), currency="CNY"),
        )
    )
    config = settings("zilliz", scope_ids=["in01-abc"])
    collection = ProviderCollector(config, client_for(transport, config)).collect(WINDOW)
    assert [(line.scope, line.amount_usd) for line in collection.lines] == [
        ("in01-abc", Decimal("1.000000"))
    ]
    assert collection.notes[0] == "5 result rows could not be read and were left out."


@pytest.mark.parametrize(
    ("reply", "message"),
    [
        (
            httpx.Response(401),
            "HTTP 401. Check that the key is a valid Zilliz Cloud organization owner",
        ),
        (httpx.Response(500), "HTTP 500."),
        (httpx.Response(302, headers={"location": "https://evil.example/x"}), "redirect"),
        (httpx.Response(200, json=[]), "cannot read"),
        (httpx.Response(200, json={"data": {}}), "cannot read"),
        (httpx.Response(200, json={"data": {"results": [1]}}), "cannot read"),
        (
            httpx.Response(200, json={"data": {"results": [{"intervalStart": iso(1)}]}}),
            "cannot read",
        ),
        (httpx.ConnectError(f"boom {KEY}"), "Could not reach Zilliz Cloud"),
    ],
)
def test_zilliz_failures_are_safe_to_show_and_never_carry_the_key(reply: Any, message: str) -> None:
    config = settings("zilliz")
    with pytest.raises(ProviderError, match=message) as caught:
        ProviderCollector(config, client_for(Provider(reply), config)).collect(WINDOW)
    assert KEY not in str(caught.value) and "evil.example" not in str(caught.value)


def test_zilliz_refuses_more_results_than_the_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(provider_usage, "MAX_RESULTS", 1)
    config = settings("zilliz")
    answer = zilliz_answer(zilliz_day(1), zilliz_day(2))
    with pytest.raises(ProviderError, match="more than 1 results"):
        ProviderCollector(config, client_for(Provider(answer), config)).collect(WINDOW)


def test_zilliz_settings_use_cluster_ids_and_refuse_models() -> None:
    env = {
        "SEMOSS_COST_ZILLIZ_ENABLED": "true",
        "SEMOSS_COST_ZILLIZ_ADMIN_KEY": KEY,
        "SEMOSS_COST_ZILLIZ_CLUSTER_IDS": "in01-abc, in01-def",
    }
    loaded = ProviderSettings.from_env("zilliz", env)
    assert loaded.scope_ids == ["in01-abc", "in01-def"] and loaded.models == {}
    with pytest.raises(ValueError, match="reports no models"):
        ProviderSettings.from_env("zilliz", {**env, "SEMOSS_COST_ZILLIZ_MODELS": "e=m"})
    assert ProviderSettings.from_env("zilliz", {}).enabled is False
    client = ProviderClient(settings("zilliz"))
    assert client.client.base_url == httpx.URL("https://api.cloud.zilliz.com")
    client.close()


def test_zilliz_routes_list_dollars_by_cost_type_and_have_no_comparison(tmp_path: Path) -> None:
    transport = Provider(
        zilliz_answer(
            zilliz_day(
                1,
                zilliz_item("compute", 1.5),
                zilliz_item("storage", 0.5),
                zilliz_item("compute", 2, cluster="in01-two"),
            )
        )
    )
    with TestClient(
        app_at_december(tmp_path, transport, zilliz=settings("zilliz")), base_url=ORIGIN
    ) as client:
        auth = login(client, "alice")
        status = client.get("/platform/providers/status", headers=auth).json()
        assert status["providers"]["zilliz"]["label"] == "Zilliz Cloud"
        assert status["providers"]["zilliz"]["compares_models"] is False
        synced = client.post(
            "/platform/providers/sync", json={"provider": "zilliz", "window": DAY}, headers=auth
        )
        assert synced.status_code == 200, synced.text
        assert synced.json()["token_lines"] == 0 and synced.json()["cost_lines"] == 3
        estimates = client.post(
            "/platform/providers/estimates", json={**DAY, "provider": "zilliz"}, headers=auth
        ).json()
        assert estimates["items"] == {"compute": "3.500000", "storage": "0.500000"}
        assert estimates["reported_usd"] == "4.000000" and estimates["models"] == {}
        assert KEY not in synced.text
        refused = client.post(
            "/platform/providers/reconciliation",
            json={"provider": "zilliz", "window": DAY},
            headers=auth,
        )
        assert refused.status_code == 422


def test_zilliz_dollars_become_a_forecast_series(tmp_path: Path) -> None:
    days = [FIRST + timedelta(days=i) for i in range(30)]
    answer = httpx.Response(
        200,
        json={
            "data": {
                "results": [
                    {
                        "intervalStart": f"{day.isoformat()}T00:00:00Z",
                        "currency": "USD",
                        "items": [zilliz_item("compute", 2)],
                    }
                    for day in days
                ]
            }
        },
    )
    app = app_for(
        tmp_path,
        FakeSemoss(),
        providers={"zilliz": settings("zilliz")},
        provider_transport=httpx.MockTransport(Provider(answer)),
    )
    window = {"start": FIRST.isoformat(), "end": (FIRST + timedelta(days=30)).isoformat()}
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        sent = client.post(
            "/platform/providers/sync", json={"provider": "zilliz", "window": window}, headers=auth
        )
        assert sent.status_code == 200, sent.text
        body = client.post("/platform/forecast/series", json={"horizon_days": 7}, headers=auth)
        found = {s["id"]: s for s in body.json()["series"]}
        assert found["provider:zilliz"]["label"] == "Zilliz Cloud (provider report)"
