from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from aws_fakes import REGION, FakeClient, FakeSession
from fastapi.testclient import TestClient
from test_aws_usage import bedrock_cloudwatch, entry
from test_platform_api import ORIGIN, FakeSemoss, login
from test_platform_aws import WINDOW as DAY
from test_platform_aws import app_with

from semoss_cost.aws_prices import PriceCatalog, save_catalog
from semoss_cost.aws_usage import AwsDayLine, AwsSettings
from semoss_cost.bedrock_reconcile import UNKNOWN_MODEL, reconcile
from semoss_cost.semoss_usage import NativeUsageRow, SyncWindow

WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 3))
SONNET = "anthropic.claude-sonnet-4-5-20250929-v1:0"
SETTINGS = AwsSettings(enabled=True, regions=[REGION])


def semoss_row(
    kind: str,
    tokens: int | None,
    *,
    engine: str = "engine-1",
    cost: int | None = None,
    day: int = 1,
    name: str = "m",
) -> NativeUsageRow:
    return NativeUsageRow.model_validate(
        {
            "message_id": f"{name}-{kind}-{engine}-{day}-{tokens}-{cost}",
            "message_type": kind,
            "occurred_at": datetime(2026, 12, day, 1, tzinfo=UTC),
            "model_id": engine,
            "tokens": tokens,
            "cost_micros": cost,
        }
    )


def bedrock_line(
    component: str,
    tokens: str,
    usd: str | None,
    *,
    model: str = SONNET,
    day: int = 1,
) -> AwsDayLine:
    return AwsDayLine(
        day=date(2026, 12, day),
        service="bedrock",
        component=component,
        resource_id=model,
        resource_name="Claude Sonnet 4.5",
        region=REGION,
        quantity=Decimal(tokens),
        unit="tokens",
        amount_usd=None if usd is None else Decimal(usd),
        formula="tokens / 1,000,000",
    )


NAMES = {"engine-1": "Claude Sonnet 4.5"}


def agreeing() -> tuple[list[NativeUsageRow], list[AwsDayLine]]:
    return (
        [
            semoss_row("INPUT", 2_000_000),
            semoss_row("RESPONSE", 500_000, cost=16_200_000),
        ],
        [
            bedrock_line("input tokens", "2000000", "7.2"),
            bedrock_line("output tokens", "500000", "9"),
        ],
    )


def run(
    rows: list[NativeUsageRow],
    lines: list[AwsDayLine],
    settings: AwsSettings = SETTINGS,
    tolerance: str = "5",
) -> Any:
    return reconcile(
        rows,
        lines,
        window=WINDOW,
        names=NAMES,
        settings=settings,
        tolerance_percent=Decimal(tolerance),
    )


def test_a_model_matched_by_name_whose_two_sides_agree() -> None:
    rows, lines = agreeing()
    result = run(rows, lines)
    [model] = result.models
    assert (model.status, model.verdict) == ("matched", "agrees")
    assert model.label == "Claude Sonnet 4.5"
    assert model.semoss.recorded_usd == Decimal("16.2") and model.bedrock.estimate_usd == Decimal(
        "16.2"
    )
    assert model.usd.amount == 0 and model.input_tokens.amount == 0
    assert result.counts["agrees"] == 1
    assert result.semoss_recorded_usd == result.bedrock_estimate_usd == Decimal("16.2")


def test_a_gap_beyond_the_tolerance_is_flagged_and_within_it_is_not() -> None:
    rows, _ = agreeing()
    lines = [
        bedrock_line("input tokens", "2000000", "7.2"),
        bedrock_line("output tokens", "1000000", "18"),
    ]
    [model] = run(rows, lines).models
    assert model.verdict == "differs"
    assert model.output_tokens.amount == Decimal(500_000)
    assert model.output_tokens.percent == Decimal(100)
    assert model.input_tokens.check == "agrees"
    assert model.usd.check == "differs"
    assert any("needs a look" in flag for flag in model.flags)
    assert run(rows, lines, tolerance="100").models[0].verdict == "agrees"


def test_missing_values_make_a_row_incomplete_never_zero() -> None:
    rows, lines = agreeing()
    unpriced_semoss = [rows[0], semoss_row("RESPONSE", 500_000, cost=None)]
    [model] = run(unpriced_semoss, lines).models
    assert model.verdict == "incomplete" and model.usd.check == "unknown"
    assert model.semoss.recorded_usd is None
    assert any("recorded no cost for 1 responses" in flag for flag in model.flags)

    untokened = [semoss_row("INPUT", None), rows[1]]
    [model] = run(untokened, lines).models
    assert model.verdict == "incomplete" and model.input_tokens.check == "unknown"

    [model] = run(rows, [lines[0], bedrock_line("output tokens", "500000", None)]).models
    assert model.verdict == "incomplete" and model.bedrock.unpriced_lines == 1
    assert any("no price" in flag for flag in model.flags)


def test_models_on_one_side_only_are_listed_not_dropped() -> None:
    rows, lines = agreeing()
    other = [
        semoss_row("RESPONSE", 10, engine="engine-2", cost=5),
        semoss_row("RESPONSE", 3, engine=UNKNOWN_MODEL, cost=7),
    ]
    stray = [bedrock_line("input tokens", "9", "0.01", model="meta.llama3-70b-instruct-v1:0")]
    result = run(rows + other, lines + stray)
    by = {item.key: item for item in result.models}
    assert by["claudesonnet45"].status == "matched"
    assert by["engine2"].status == "semoss_only" and by["engine2"].bedrock is None
    assert by["unknownmodel"].status == "semoss_only"
    assert any("without a model" in flag for flag in by["unknownmodel"].flags)
    # A mapping cannot help calls that have no model, so the row says only that.
    assert len(by["unknownmodel"].flags) == 1 and "mapping" not in by["unknownmodel"].flags[0]
    assert "mapping" in by["engine2"].flags[0]
    assert by["llama370binstruct"].status == "bedrock_only"
    assert result.counts == {"differs": 0, "incomplete": 0, "one_side_only": 3, "agrees": 1}
    assert result.models[-1].verdict == "agrees"  # needs-a-look rows come first


def test_an_explicit_engine_mapping_joins_models_that_names_cannot() -> None:
    rows, lines = agreeing()
    renamed = [row.model_copy(update={"model_id": "engine-9"}) for row in rows]
    unmapped = run(renamed, lines).counts
    assert unmapped["one_side_only"] == 2
    mapped = AwsSettings(enabled=True, regions=[REGION], bedrock_engines={"engine-9": SONNET})
    result = run(renamed, lines, mapped)
    assert [(item.status, item.verdict) for item in result.models] == [("matched", "agrees")]
    # A Bedrock model mapped to a price-list name is matched the same way on both sides.
    aliased = AwsSettings(
        enabled=True,
        regions=[REGION],
        bedrock_models={"mystery.model-v1:0": "Claude Sonnet 4.5"},
        bedrock_engines={"engine-9": "mystery.model-v1:0"},
    )
    stray = [line.model_copy(update={"resource_id": "mystery.model-v1:0"}) for line in lines]
    assert run(renamed, stray, aliased).models[0].status == "matched"


def test_days_reconcile_separately_and_a_gap_shows_on_the_day_it_happened() -> None:
    rows, lines = agreeing()
    second = [
        semoss_row("INPUT", 1_000, day=2),
        semoss_row("RESPONSE", 1_000, day=2, cost=1_000),
    ]
    lines2 = [
        bedrock_line("input tokens", "1000", "0.0036", day=2),
        bedrock_line("output tokens", "5000", "0.09", day=2),
    ]
    result = run(rows + second, lines + lines2)
    assert [(item.day, item.verdict) for item in result.days] == [
        (date(2026, 12, 1), "agrees"),
        (date(2026, 12, 2), "differs"),
    ]
    assert result.models[0].bedrock.input_tokens == Decimal(2_001_000)


def test_no_bedrock_usage_says_so_instead_of_showing_a_clean_result() -> None:
    rows, _ = agreeing()
    result = run(rows, [])
    assert result.models[0].status == "semoss_only"
    assert "No Bedrock usage is stored" in result.notes[0]
    assert result.bedrock_estimate_usd is None


def test_a_never_synced_window_does_not_blame_a_missing_mapping() -> None:
    rows, lines = agreeing()
    # Nothing from AWS is stored for these dates, so the likely cause is a sync never run.
    unsynced = run(rows, [])
    flag = unsynced.models[0].flags[0]
    assert "may not have been synced" in flag
    assert "mapping" not in flag and "provider" not in flag
    # Once AWS usage is stored, a SEMOSS model with no Bedrock match keeps the mapping hint.
    other = [semoss_row("RESPONSE", 10, engine="engine-2", cost=5)]
    synced = run(rows + other, lines)
    unmatched = next(item for item in synced.models if item.key == "engine2")
    assert "mapping" in unmatched.flags[0] and "synced" not in unmatched.flags[0]


def test_non_bedrock_aws_lines_are_ignored() -> None:
    rows, lines = agreeing()
    ec2 = AwsDayLine(
        day=date(2026, 12, 1),
        service="ec2",
        component="compute",
        resource_id="i-1",
        region=REGION,
        quantity=Decimal(24),
        unit="hours",
        amount_usd=Decimal(6),
        formula="24 hours",
    )
    assert run(rows, [*lines, ec2]).bedrock_estimate_usd == Decimal("16.2")


def test_engine_mapping_setting_is_read_from_the_environment() -> None:
    on = {"SEMOSS_COST_AWS_ENABLED": "true", "AWS_REGION": REGION}
    parsed = AwsSettings.from_env({**on, "SEMOSS_COST_AWS_BEDROCK_ENGINES": f"e-1={SONNET};e-2=x"})
    assert parsed.bedrock_engines == {"e-1": SONNET, "e-2": "x"}
    assert AwsSettings.from_env(on).bedrock_engines == {}
    with pytest.raises(ValueError, match="BEDROCK_ENGINES"):
        AwsSettings.from_env({**on, "SEMOSS_COST_AWS_BEDROCK_ENGINES": "missing-model"})


def priced_catalog(tmp_path: Path) -> Path:
    file = tmp_path / "prices.json"
    save_catalog(
        PriceCatalog.model_validate(
            {
                "retrieved_at": "2026-12-01T00:00:00Z",
                "entries": [
                    entry("bedrock_input", "claudesonnet45", "million_tokens", ("0", "3.6")),
                    entry("bedrock_output", "claudesonnet45", "million_tokens", ("0", "18")),
                ],
            }
        ),
        file,
    )
    return file


def test_endpoint_is_admin_only_and_compares_synced_usage(tmp_path: Path) -> None:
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
        {**common, "MESSAGE_ID": "in", "MESSAGE_TYPE": "INPUT", "TOKENS": 2_000_000},
        {
            **common,
            "MESSAGE_ID": "out",
            "MESSAGE_TYPE": "RESPONSE",
            "TOKENS": 500_000,
            "COST_MICROS": 16_200_000,
        },
    ]
    settings = AwsSettings(
        enabled=True, regions=[REGION], price_file=priced_catalog(tmp_path), bedrock_models={}
    )
    session = FakeSession(
        ec2=FakeClient(describe_instances=[], describe_volumes=[]),
        cloudwatch=bedrock_cloudwatch(),
    )
    app = app_with(tmp_path, aws=settings, session=session, upstream=upstream)
    request = {"window": DAY}
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        url = "/platform/aws/bedrock-reconciliation"
        # Nothing synced from SEMOSS yet: say what to do, never an empty "all clear".
        early = client.post(url, json=request, headers=admin)
        assert early.status_code == 409 and "Sync SEMOSS model usage" in early.json()["detail"]
        for kind in ("model", "database"):
            assert (
                client.post(
                    f"/platform/sync/{kind}", json={"window": DAY}, headers=admin
                ).status_code
                == 200
            )
        assert (
            client.post("/platform/aws/sync", json={"window": DAY}, headers=admin).status_code
            == 200
        )
        result = client.post(url, json=request, headers=admin)
        assert result.status_code == 200, result.text
        body = result.json()
        by = {item["key"]: item for item in body["models"]}
        sonnet = by["claudesonnet45"]
        assert sonnet["verdict"] == "agrees" and sonnet["status"] == "matched"
        assert sonnet["semoss"]["recorded_usd"] == "16.2"
        assert Decimal(sonnet["bedrock"]["estimate_usd"]) == Decimal("16.2")
        # The fake account also served a model SEMOSS never called.
        stray = by["model"]  # mystery.model-v1:0, which has no price and no SEMOSS engine
        assert stray["status"] == "bedrock_only" and stray["bedrock"]["unpriced_lines"] == 2
        assert body["tolerance_percent"] == "5"
        assert len(body["days"]) == 2
        assert (
            client.post(
                url, json={**request, "tolerance_percent": "101"}, headers=admin
            ).status_code
            == 422
        )

        reader = login(client, "bob")
        assert client.post(url, json=request, headers=reader).status_code == 403


def test_endpoint_is_absent_unless_aws_is_enabled(tmp_path: Path) -> None:
    with TestClient(app_with(tmp_path, aws=AwsSettings()), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        response = client.post(
            "/platform/aws/bedrock-reconciliation", json={"window": DAY}, headers=admin
        )
        assert response.status_code == 404
        assert client.get("/platform.js").text.count("bedrock-reconciliation") == 1
