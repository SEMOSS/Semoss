import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from aws_fakes import REGION, FakeClient, offer, product, term, write_offer

from semoss_cost.aws_prices import (
    IndexedCatalog,
    PriceCatalog,
    Tier,
    fetch_prices_api,
    load_catalog,
    main,
    model_key_from_id,
    parse_offer,
    parse_offer_file,
    price_key,
    save_catalog,
    suggest_model_names,
    tiered_cost,
)

HOURS = ("Hrs", "0", "Inf")


def s3_offer() -> dict[str, object]:
    return offer(
        {
            "s3std": product(
                "Storage",
                volumeType="Standard",
                usagetype="UGW1-TimedStorage-ByteHrs",
            ),
            "s3tables": product(
                "Storage", volumeType="Tables", usagetype="UGW1-Tables-TimedStorage-ByteHrs"
            ),
            "s3api": product("API Request", usagetype="UGW1-Requests-Tier1"),
        },
        {
            "s3std": term(
                ("GB-Mo", "0", "51200", "0.0390000000"),
                ("GB-Mo", "51200", "512000", "0.0370000000"),
                ("GB-Mo", "512000", "Inf", "0.0355000000"),
            ),
            "s3tables": term(("GB-Mo", "0", "Inf", "0.0448500000")),
            "s3api": term(("Requests", "0", "Inf", "0.0000050000")),
        },
    )


def test_s3_standard_keeps_tiers_and_ignores_other_products() -> None:
    catalog = parse_offer("AmazonS3", s3_offer())
    [entry] = catalog.entries
    assert (entry.service, entry.key, entry.region, entry.unit) == (
        "s3_standard",
        "standard",
        REGION,
        "gb_month",
    )
    assert [(t.from_quantity, t.usd) for t in entry.tiers] == [
        (Decimal(0), Decimal("0.039")),
        (Decimal(51200), Decimal("0.037")),
        (Decimal(512000), Decimal("0.0355")),
    ]
    assert catalog.sources[0].publication_date == "2026-12-10T00:00:00Z"
    assert "Estimates, not invoices" in catalog.note


def test_tiered_cost_prices_only_the_quantity_above_each_boundary() -> None:
    tiers = [
        Tier(from_quantity=Decimal(0), usd=Decimal("0.039")),
        Tier(from_quantity=Decimal(51200), usd=Decimal("0.037")),
    ]
    assert tiered_cost(Decimal(100), tiers) == Decimal("3.9")
    assert tiered_cost(Decimal(51200), tiers) == Decimal(51200) * Decimal("0.039")
    assert tiered_cost(Decimal(60000), tiers) == (
        Decimal(51200) * Decimal("0.039") + Decimal(8800) * Decimal("0.037")
    )
    assert tiered_cost(Decimal(0), tiers) == 0


def test_fargate_prices_split_by_architecture_and_skip_windows_and_storage() -> None:
    document = offer(
        {
            "cpu": product("Compute", usagetype="UGW1-Fargate-vCPU-Hours:perCPU"),
            "gb": product("Compute", usagetype="UGW1-Fargate-GB-Hours"),
            "armcpu": product("Compute", usagetype="UGW1-Fargate-ARM-vCPU-Hours:perCPU"),
            "armgb": product("Compute", usagetype="UGW1-Fargate-ARM-GB-Hours"),
            "win": product("Compute", usagetype="UGW1-Fargate-Windows-vCPU-Hours:perCPU"),
            "disk": product("Compute", usagetype="UGW1-Fargate-EphemeralStorage-GB-Hours"),
        },
        {
            "cpu": term(("hours", "0", "Inf", "0.0486000000")),
            "gb": term(("hours", "0", "Inf", "0.0053000000")),
            "armcpu": term(("hours", "0", "Inf", "0.0374304000")),
            "armgb": term(("hours", "0", "Inf", "0.0040866000")),
            "win": term(("hours", "0", "Inf", "0.0558900000")),
            "disk": term(("GB-Hours", "0", "Inf", "0.0001330000")),
        },
    )
    found = {(e.service, e.key): e.tiers[0].usd for e in parse_offer("AmazonECS", document).entries}
    assert found == {
        ("fargate_vcpu", "x86"): Decimal("0.0486"),
        ("fargate_gb", "x86"): Decimal("0.0053"),
        ("fargate_vcpu", "arm"): Decimal("0.0374304"),
        ("fargate_gb", "arm"): Decimal("0.0040866"),
    }


def test_ec2_and_ebs_prices_use_shared_tenancy_without_extra_software() -> None:
    linux = {
        "instanceType": "m5.large",
        "tenancy": "Shared",
        "operatingSystem": "Linux",
        "preInstalledSw": "NA",
        "capacitystatus": "Used",
        "licenseModel": "No License required",
    }
    document = offer(
        {
            "linux": product("Compute Instance", **linux),
            "windows": product("Compute Instance", **{**linux, "operatingSystem": "Windows"}),
            "dedicated": product("Compute Instance", **{**linux, "tenancy": "Dedicated"}),
            "sql": product("Compute Instance", **{**linux, "preInstalledSw": "SQL Std"}),
            "reserved": product("Compute Instance", **{**linux, "capacitystatus": "AllocatedHost"}),
            "gp3": product("Storage", volumeApiName="gp3"),
            "iops": product("System Operation", volumeApiName="io1"),
        },
        {
            "linux": term(("Hrs", "0", "Inf", "0.1200000000")),
            "windows": term(("Hrs", "0", "Inf", "0.2000000000")),
            "dedicated": term(("Hrs", "0", "Inf", "9")),
            "sql": term(("Hrs", "0", "Inf", "9")),
            "reserved": term(("Hrs", "0", "Inf", "9")),
            "gp3": term(("GB-Mo", "0", "Inf", "0.0960000000")),
            "iops": term(("IOPS-Mo", "0", "Inf", "0.1")),
        },
    )
    found = {(e.service, e.key): e.tiers[0].usd for e in parse_offer("AmazonEC2", document).entries}
    assert found == {
        ("ec2", "m5.large|linux"): Decimal("0.12"),
        ("ec2", "m5.large|windows"): Decimal("0.2"),
        ("ebs", "gp3"): Decimal("0.096"),
    }


def test_a_volume_type_with_a_multi_az_product_is_still_priced_at_its_standard_price() -> None:
    document = offer(
        {
            "gp3": product("Storage", volumeApiName="gp3", usagetype="EBS:VolumeUsage.gp3"),
            "gp3-multi": product(
                "Storage", volumeApiName="gp3", usagetype="EBS:VolumeUsage.MULTI_AZ_1.gp3"
            ),
            "io2": product("Storage", volumeApiName="io2", usagetype="EBS:VolumeUsage.io2"),
            "io2-multi": product(
                "Storage", volumeApiName="io2", usagetype="EBS:VolumeUsage.MULTI_AZ_1.io2"
            ),
        },
        {
            "gp3": term(("GB-Mo", "0", "Inf", "0.0800000000")),
            "gp3-multi": term(("GB-Mo", "0", "Inf", "0.1600000000")),
            # the price list spells this one's unit out
            "io2": term(("GB-month", "0", "Inf", "0.1250000000")),
            "io2-multi": term(("GB-month", "0", "Inf", "0.2500000000")),
        },
    )
    found = {(e.service, e.key): e.tiers[0].usd for e in parse_offer("AmazonEC2", document).entries}
    assert found == {("ebs", "gp3"): Decimal("0.08"), ("ebs", "io2"): Decimal("0.125")}


def test_rds_prices_skip_licensed_engines_and_keep_deployment_option() -> None:
    base = {"instanceType": "db.m5.large", "databaseEngine": "PostgreSQL"}
    document = offer(
        {
            "single": product(
                "Database Instance",
                **base,
                deploymentOption="Single-AZ",
                licenseModel="No license required",
            ),
            "multi": product(
                "Database Instance",
                **base,
                deploymentOption="Multi-AZ",
                licenseModel="No license required",
            ),
            "byol": product(
                "Database Instance",
                instanceType="db.m5.large",
                databaseEngine="Oracle",
                deploymentOption="Single-AZ",
                licenseModel="Bring your own license",
            ),
            "mirror": product(
                "Database Instance",
                **base,
                deploymentOption="Multi-AZ (SQL Server Mirror)",
                licenseModel="No license required",
            ),
            "disk": product(
                "Database Storage",
                volumeType="General Purpose-GP3",
                databaseEngine="PostgreSQL",
                deploymentOption="Single-AZ",
            ),
        },
        {
            "single": term(("Hrs", "0", "Inf", "0.1710000000")),
            "multi": term(("Hrs", "0", "Inf", "0.3420000000")),
            "byol": term(("Hrs", "0", "Inf", "9")),
            "mirror": term(("Hrs", "0", "Inf", "9")),
            "disk": term(("GB-Mo", "0", "Inf", "0.1150000000")),
        },
    )
    found = {(e.service, e.key): e.tiers[0].usd for e in parse_offer("AmazonRDS", document).entries}
    assert found == {
        ("rds", "db.m5.large|postgresql|single-az"): Decimal("0.171"),
        ("rds", "db.m5.large|postgresql|multi-az"): Decimal("0.342"),
        ("rds_storage", "General Purpose-GP3|postgresql|single-az"): Decimal("0.115"),
    }


def test_bedrock_prices_convert_units_and_drop_ambiguous_models() -> None:
    document = offer(
        {
            "in": product(
                "Amazon Bedrock",
                model="Claude Sonnet 4.5",
                inferenceType="Input tokens",
                feature="On-demand Inference",
                usagetype="UGW1-MP:UGW1_input_tokens_standard-Units",
            ),
            "out": product(
                "Amazon Bedrock",
                model="Claude Sonnet 4.5",
                inferenceType="Output tokens",
                feature="On-demand Inference",
                usagetype="UGW1-MP:UGW1_output_tokens_standard-Units",
            ),
            "long": product(
                "Amazon Bedrock",
                model="Claude Sonnet 4.5",
                inferenceType="Input tokens",
                feature="On-demand Inference",
                usagetype="UGW1-MP:UGW1_input_tokens_long_ctx_standard-Units",
            ),
            "batch": product(
                "Amazon Bedrock",
                model="Claude Sonnet 4.5",
                inferenceType="Output tokens",
                feature="Batch Inference",
                usagetype="UGW1-MP:UGW1_OutputTokenCount_Batch-Units",
            ),
            "llama": product(
                "Amazon Bedrock",
                model="Llama 3 8B",
                inferenceType="Input tokens",
                usagetype="UGW1-Llama3-8B-input-tokens",
            ),
            "dup1": product(
                "Amazon Bedrock",
                model="Twice Priced",
                inferenceType="Input tokens",
                feature="On-demand Inference",
                usagetype="a",
            ),
            "dup2": product(
                "Amazon Bedrock",
                model="Twice Priced",
                inferenceType="Input tokens",
                feature="On-demand Inference",
                usagetype="b",
            ),
        },
        {
            "in": term(("1M tokens", "0", "Inf", "3.6")),
            "out": term(("1M tokens", "0", "Inf", "18")),
            "long": term(("1M tokens", "0", "Inf", "7.2")),
            "batch": term(("1M tokens", "0", "Inf", "9")),
            "llama": term(("1K tokens", "0", "Inf", "0.0003")),
            "dup1": term(("1M tokens", "0", "Inf", "1")),
            "dup2": term(("1M tokens", "0", "Inf", "2")),
        },
    )
    found = {
        (e.service, e.key): (e.tiers[0].usd, e.label)
        for e in parse_offer("AmazonBedrock", document).entries
    }
    assert found == {
        ("bedrock_input", "claudesonnet45"): (Decimal("3.6"), "Claude Sonnet 4.5"),
        ("bedrock_output", "claudesonnet45"): (Decimal(18), "Claude Sonnet 4.5"),
        ("bedrock_input", "llama38b"): (Decimal("0.3"), "Llama 3 8B"),
    }


def test_a_models_global_price_is_kept_apart_from_its_in_geography_price() -> None:
    def tokens(sku: str, kind: str, usage: str) -> dict[str, object]:
        return product(
            "Amazon Bedrock",
            model="Claude Haiku 5.5",
            inferenceType=kind,
            feature="On-demand Inference",
            usagetype=usage,
        )

    document = offer(
        {
            "in": tokens("in", "Input tokens", "USE1-MP:USE1_input_tokens_standard-Units"),
            "gin": tokens("gin", "Input tokens", "USE1-MP:USE1_input_tokens_global_standard-Units"),
        },
        {
            "in": term(("1M tokens", "0", "Inf", "1.0")),
            "gin": term(("1M tokens", "0", "Inf", "0.9")),
        },
    )
    found = {e.key: e.tiers[0].usd for e in parse_offer("AmazonBedrock", document).entries}
    assert found == {"claudehaiku55": Decimal("1.0"), "claudehaiku55global": Decimal("0.9")}
    assert price_key("us.anthropic.claude-haiku-5-5") == "claudehaiku55"
    assert price_key("global.anthropic.claude-haiku-5-5") == "claudehaiku55global"
    assert (
        price_key("global.anthropic.claude-haiku-5-5", "Claude Haiku 5.5") == "claudehaiku55global"
    )
    assert price_key("eu.anthropic.claude-haiku-5-5", "Claude Haiku 5.5") == "claudehaiku55"
    # the comparable model name used for matching SEMOSS to Bedrock ignores the price tier
    assert model_key_from_id("global.anthropic.claude-haiku-5-5") == "claudehaiku55"


def test_a_global_price_listed_as_its_own_kind_is_priced_and_other_global_kinds_are_not() -> None:
    """Some newer models list their global price under "Input tokens global" rather than
    "Input tokens". That is still the on-demand global price; priority, flex and batch are not."""

    def tokens(kind: str, usage: str) -> dict[str, object]:
        return product("Amazon Bedrock", model="Grok 4.7", inferenceType=kind, usagetype=usage)

    base = "USE1-xai.grok-4.7-mantle-"
    document = offer(
        {
            "in": tokens("Input tokens", base + "input-tokens-standard"),
            "out": tokens("Output tokens", base + "output-tokens-standard"),
            "gin": tokens("Input tokens global", base + "input-tokens-global-standard"),
            "gout": tokens("Output tokens global", base + "output-tokens-global-standard"),
            "gflex": tokens("Input tokens global flex", base + "input-tokens-global-flex"),
            "gprio": tokens(
                "Output tokens global priority", base + "output-tokens-global-priority"
            ),
            "gbatch": tokens("input tokens global batch", base + "input-tokens-global-batch"),
        },
        {
            "in": term(("1K tokens", "0", "Inf", "0.0022")),
            "out": term(("1K tokens", "0", "Inf", "0.0066")),
            "gin": term(("1K tokens", "0", "Inf", "0.002")),
            "gout": term(("1K tokens", "0", "Inf", "0.006")),
            "gflex": term(("1K tokens", "0", "Inf", "0.001")),
            "gprio": term(("1K tokens", "0", "Inf", "0.012")),
            "gbatch": term(("1K tokens", "0", "Inf", "0.0005")),
        },
    )
    found = {
        (e.service, e.key): e.tiers[0].usd for e in parse_offer("AmazonBedrock", document).entries
    }
    assert found == {
        ("bedrock_input", "grok47"): Decimal("2.2"),
        ("bedrock_output", "grok47"): Decimal("6.6"),
        ("bedrock_input", "grok47global"): Decimal("2"),
        ("bedrock_output", "grok47global"): Decimal("6"),
    }
    assert price_key("global.xai.grok-4.7") == "grok47global"
    assert price_key("us.xai.grok-4.7") == "grok47"


def test_close_price_list_names_are_suggested_but_never_priced_from() -> None:
    names = ["OpenAI GPT-6 Sol", "OpenAI GPT-6 Luna", "Claude Sonnet 4.5", "Claude Sonnet 4.6"]
    assert suggest_model_names("us.anthropic.claude-sonnet-4-5-20250929-v1:0", names) == (
        ["Claude Sonnet 4.5"],
        True,
    )
    assert suggest_model_names("us.openai.gpt-6-luna", names) == (["OpenAI GPT-6 Luna"], True)
    assert suggest_model_names("amazon.titan-embed-text-v2:0", names) == ([], False)
    assert suggest_model_names("mystery.model-v1:0", names) == ([], False)
    assert suggest_model_names("", names) == ([], False)


def test_an_entry_named_like_a_model_id_is_priced_for_that_id() -> None:
    document = offer(
        {
            "g": product(
                "Amazon Bedrock",
                model="xai.grok-4.6",
                inferenceType="Input tokens",
                feature="On-demand Inference",
                usagetype="USE1-MP:USE1_input_tokens_standard-Units",
            ),
            "n": product(
                "Amazon Bedrock",
                model="Nova 2.0 Lite",
                inferenceType="Input tokens",
                feature="On-demand Inference",
                usagetype="USE1-MP:USE1_input_tokens_standard-Units",
            ),
        },
        {"g": term(("1M tokens", "0", "Inf", "2.0")), "n": term(("1M tokens", "0", "Inf", "0.3"))},
    )
    found = {e.key: e.label for e in parse_offer("AmazonBedrock", document).entries}
    # the id-style entry meets the id; an ordinary name keeps its letters-and-digits key
    assert found == {"grok46": "xai.grok-4.6", "nova20lite": "Nova 2.0 Lite"}
    assert price_key("global.xai.grok-4.6") == "grok46global"
    assert price_key("us.xai.grok-4.6") == "grok46"
    # a model mapped to an id-style name meets the same key; an ordinary name is unchanged
    assert price_key("some.model-1", "xai.grok-4.6") == "grok46"
    assert price_key("some.model-1", "Nova 2.0 Lite") == "nova20lite"
    assert price_key("some.model-1", "llama3.1") == "llama31"


def test_other_spellings_of_a_model_name_are_matched_exactly() -> None:
    names = [
        "Nova 2.0 Lite",
        "Ministral 14B 3.0",
        "Gemma 3 12B",
        "gpt-oss-120b",
        "GPT OSS Safeguard 120B",
        "Writer Palmyra Vision 7B",
        "Mistral Large 3",
        "Mistral Large",
        "Magistral Small 1.2",
        "Mistral Small",
        "Voxtral Mini 1.0",
        "Devstral",
        "xai.grok-4.6",
    ]
    for model_id, label in (
        ("global.amazon.nova-2-lite-v1:0", "Nova 2.0 Lite"),
        ("mistral.ministral-3-14b-instruct", "Ministral 14B 3.0"),
        ("google.gemma-3-12b-it", "Gemma 3 12B"),
        ("openai.gpt-oss-120b-1:0", "gpt-oss-120b"),
        ("writer.palmyra-vision-7b", "Writer Palmyra Vision 7B"),
        ("global.xai.grok-4.6", "xai.grok-4.6"),
        ("mistral.mistral-large-2402-v1:0", "Mistral Large"),
    ):
        assert suggest_model_names(model_id, names) == ([label], True), model_id
    # a release name that is not the price list's: same name words, version unknown
    assert suggest_model_names("mistral.magistral-small-2509", names) == (
        ["Magistral Small 1.2"],
        False,
    )
    assert suggest_model_names("mistral.voxtral-mini-3b-2507", names) == (
        ["Voxtral Mini 1.0"],
        False,
    )
    assert suggest_model_names("mistral.devstral-2-123b", names) == (["Devstral"], False)
    # the same number leads, and a longer name is never mistaken for a shorter one
    assert suggest_model_names("mistral.mistral-large-3-675b-instruct", names) == (
        ["Mistral Large 3", "Mistral Large"],
        False,
    )
    assert suggest_model_names("openai.gpt-oss-120b-1:0", ["GPT OSS Safeguard 120B"]) == ([], False)


def test_a_name_with_the_exact_version_is_suggested_alone_and_first() -> None:
    # real price-list names: 6, 6.1 and 6.2 Sol and 6 and 6.3 Astra are different products
    names = [
        "OpenAI GPT-6 Astra",
        "OpenAI GPT-6.3 Astra",
        "OpenAI GPT-6.2 Astra",
        "OpenAI GPT-6 Sol",
        "OpenAI GPT-6.1 Sol",
        "OpenAI GPT-6.2 Sol",
    ]
    assert suggest_model_names("us.openai.gpt-6.3-astra", names) == (
        ["OpenAI GPT-6.3 Astra"],
        True,
    )
    assert suggest_model_names("us.openai.gpt-6.2-sol", names) == (["OpenAI GPT-6.2 Sol"], True)
    assert suggest_model_names("openai.gpt-6-astra", names) == (["OpenAI GPT-6 Astra"], True)


def test_other_versions_are_offered_only_when_no_name_has_the_version() -> None:
    names = ["OpenAI GPT-6 Sol", "OpenAI GPT-6.2 Sol", "OpenAI GPT-6 Luna"]
    close, exact = suggest_model_names("us.openai.gpt-6.5-sol", names)
    assert close == ["OpenAI GPT-6 Sol", "OpenAI GPT-6.2 Sol"] and exact is False


@pytest.mark.parametrize(
    "model_id",
    [
        "anthropic.claude-sonnet-4-5-20250929-v1:0",
        "us-gov.anthropic.claude-sonnet-4-5-20250929-v1:0",
        "us.anthropic.claude-sonnet-4-5-20250929-v1:0",
        "eu.anthropic.claude-sonnet-4-5-20250929-v1:0",
        "jp.anthropic.claude-sonnet-4-5-20250929-v1:0",
        "apac.anthropic.claude-sonnet-4-5-20250929-v1:0",
        "global.anthropic.claude-sonnet-4-5-20250929-v1:0",
        "arn:aws-us-gov:bedrock:us-gov-west-1::foundation-model/anthropic.claude-sonnet-4-5-v1:0",
    ],
)
def test_bedrock_model_ids_reduce_to_the_comparable_name(model_id: str) -> None:
    assert model_key_from_id(model_id) == "claudesonnet45"


def test_streamed_file_parse_matches_the_in_memory_parse(tmp_path: Path) -> None:
    pytest.importorskip("ijson")
    path = tmp_path / "s3.json"
    write_offer(path, s3_offer())
    streamed = parse_offer_file("AmazonS3", path, wanted_regions={REGION})
    assert streamed.entries == parse_offer("AmazonS3", s3_offer()).entries
    assert parse_offer_file("AmazonS3", path, wanted_regions={"eu-west-1"}).entries == []


def test_unsupported_offers_are_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Unsupported"):
        parse_offer("AmazonKinesis", {})
    with pytest.raises(ValueError, match="Unsupported"):
        fetch_prices_api(FakeClient(), "AmazonKinesis", REGION)
    pytest.importorskip("ijson")
    with pytest.raises(ValueError, match="Unsupported"):
        parse_offer_file("AmazonKinesis", tmp_path / "missing.json")


def test_price_api_reads_every_page_with_the_region_filter() -> None:
    document = s3_offer()
    products = document["products"]
    terms = document["terms"]["OnDemand"]  # type: ignore[index]
    assert isinstance(products, dict)

    def item(sku: str) -> str:
        return json.dumps(
            {"product": {**products[sku], "sku": sku}, "terms": {"OnDemand": terms[sku]}}  # type: ignore[index]
        )

    pages = {None: {"PriceList": [item("s3tables")], "NextToken": "more"}}
    pages["more"] = {"PriceList": [item("s3std")]}
    seen: list[dict[str, object]] = []

    def get_products(**request: object) -> object:
        seen.append(request)
        return pages[request.get("NextToken")]  # type: ignore[index]

    catalog = fetch_prices_api(FakeClient(get_products=get_products), "AmazonS3", REGION)
    assert [e.key for e in catalog.entries] == ["standard"]
    assert catalog.sources[0].origin == "api"
    assert len(seen) == 2
    assert {"Type": "TERM_MATCH", "Field": "regionCode", "Value": REGION} in seen[0]["Filters"]  # type: ignore[operator]


def test_catalog_round_trip_merge_and_command_line(tmp_path: Path) -> None:
    pytest.importorskip("ijson")
    first = parse_offer("AmazonS3", s3_offer())
    save_catalog(first, tmp_path / "one.json")
    assert load_catalog(tmp_path / "one.json") == first
    other = parse_offer("AmazonS3", s3_offer()).model_copy(
        update={"entries": [first.entries[0].model_copy(update={"key": "other"})]}
    )
    merged = first.merged(other)
    assert [e.key for e in merged.entries] == ["other"]  # a refresh replaces the whole offer+region
    write_offer(tmp_path / "s3.json", s3_offer())
    out = tmp_path / "catalog.json"
    assert main(["--out", str(out), "--offer", f"AmazonS3={tmp_path / 's3.json'}"]) == 0
    extended = tmp_path / "extended.json"
    assert main(["--out", str(extended), "--merge", str(out)]) == 0
    assert load_catalog(extended).entries == first.entries
    with pytest.raises(SystemExit):
        main(["--out", str(extended)])
    with pytest.raises(SystemExit):
        main(["--out", str(extended), "--offer", "AmazonS3"])


def test_indexed_catalog_lists_models_with_both_token_prices() -> None:
    entries = []
    for service in ("bedrock_input", "bedrock_output"):
        entries.append(
            {
                "offer": "AmazonBedrock",
                "service": service,
                "key": "claudesonnet45",
                "region": REGION,
                "unit": "million_tokens",
                "tiers": [{"from_quantity": "0", "usd": "1"}],
                "label": "Claude Sonnet 4.5",
            }
        )
    entries.append({**entries[0], "key": "inputonly"})
    catalog = PriceCatalog.model_validate(
        {"retrieved_at": "2026-12-18T00:00:00Z", "entries": entries}
    )
    indexed = IndexedCatalog(catalog)
    assert indexed.models(REGION) == {"claudesonnet45": "Claude Sonnet 4.5"}
    assert indexed.models("eu-west-1") == {}
    assert indexed.get("bedrock_input", "claudesonnet45", REGION) is not None
    assert catalog.entry("bedrock_input", "inputonly", REGION) is not None
    assert catalog.entry("ec2", "x", REGION) is None


class ThrottlingError(Exception):
    def __init__(self, code: str = "ThrottlingException") -> None:
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class FlakyPricing:
    """Raises the given errors on its first calls, then returns one empty page."""

    def __init__(self, errors: list[Exception]) -> None:
        self.errors = errors
        self.calls = 0

    def get_products(self, **request: object) -> dict[str, object]:
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return {"PriceList": []}


def test_a_throttled_price_list_page_is_retried_with_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from semoss_cost import aws_prices

    waits: list[float] = []
    monkeypatch.setattr(aws_prices.time, "sleep", waits.append)
    client = FlakyPricing([ThrottlingError(), ThrottlingError("TooManyRequestsThrottling")])
    aws_prices.fetch_prices_api(client, "AmazonS3", REGION)
    assert client.calls == 3 and waits == [1.0, 2.0]


def test_backoff_gives_up_after_the_last_attempt_and_other_errors_are_not_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from semoss_cost import aws_prices

    waits: list[float] = []
    monkeypatch.setattr(aws_prices.time, "sleep", waits.append)
    stuck = FlakyPricing([ThrottlingError() for _ in range(aws_prices.THROTTLE_ATTEMPTS)])
    with pytest.raises(ThrottlingError):
        aws_prices.fetch_prices_api(stuck, "AmazonS3", REGION)
    assert stuck.calls == aws_prices.THROTTLE_ATTEMPTS
    assert len(waits) == aws_prices.THROTTLE_ATTEMPTS - 1
    assert max(waits) <= aws_prices.THROTTLE_MAX_DELAY

    denied = FlakyPricing([ThrottlingError("AccessDeniedException")])
    with pytest.raises(ThrottlingError):
        aws_prices.fetch_prices_api(denied, "AmazonS3", REGION)
    assert denied.calls == 1


def test_load_balancer_prices_keep_the_balancer_type_and_skip_reserved_and_other_products() -> None:
    def item(family: str, usage: str, group: str = "ELB:Balancing") -> dict[str, object]:
        return product(family, usagetype=usage, group=group)

    document = offer(
        {
            "alb-h": item("Load Balancer-Application", "LoadBalancerUsage"),
            "alb-l": item("Load Balancer-Application", "LCUUsage"),
            "alb-r": item("Load Balancer-Application", "ReservedLCUUsage"),
            "alb-ts": item("Load Balancer-Application", "TS-LoadBalancerUsage"),
            "nlb-h": item("Load Balancer-Network", "UGW1-LoadBalancerUsage"),
            "nlb-l": item("Load Balancer-Network", "UGW1-LCUUsage"),
            "gw-h": item("Load Balancer-Gateway", "LoadBalancerUsage"),
            "classic": item("Load Balancer", "LoadBalancerUsage"),
        },
        {
            "alb-h": term(("Hrs", "0", "Inf", "0.0225")),
            "alb-l": term(("LCU-Hrs", "0", "Inf", "0.008")),
            "alb-r": term(("ReservedLCU-Hr", "0", "Inf", "0.008")),
            "alb-ts": term(("Hrs", "0", "Inf", "0.005")),
            "nlb-h": term(("Hrs", "0", "Inf", "0.032")),
            "nlb-l": term(("LCU-Hrs", "0", "Inf", "0.0075")),
            "gw-h": term(("Hrs", "0", "Inf", "0.0125")),
            "classic": term(("Hrs", "0", "Inf", "0.025")),
        },
    )
    found = {
        (e.service, e.key): (e.unit, e.tiers[0].usd)
        for e in parse_offer("AWSELB", document).entries
    }
    assert found == {
        ("elb_hour", "application"): ("hour", Decimal("0.0225")),
        ("elb_lcu", "application"): ("lcu_hour", Decimal("0.008")),
        ("elb_hour", "network"): ("hour", Decimal("0.032")),
        ("elb_lcu", "network"): ("lcu_hour", Decimal("0.0075")),
    }


def test_nat_prices_match_the_exact_usage_type_and_skip_provisioned_and_regional() -> None:
    def item(usage: str) -> dict[str, object]:
        return product("NAT Gateway", usagetype=usage)

    document = offer(
        {
            "h": item("UGW1-NatGateway-Hours"),
            "b": item("UGW1-NatGateway-Bytes"),
            "ph": item("UGW1-NatGateway-Prvd-Bytes"),
            "pg": item("UGW1-NatGateway-Prvd-Gbps"),
            "rh": item("UGW1-RegionalNatGateway-Hours"),
        },
        {
            "h": term(("Hrs", "0", "Inf", "0.054")),
            "b": term(("GB", "0", "Inf", "0.054")),
            "ph": term(("GB", "0", "Inf", "0")),
            "pg": term(("Gbps-hrs", "0", "Inf", "1.076")),
            "rh": term(("Hrs", "0", "Inf", "0.054")),
        },
    )
    found = {(e.service, e.key, e.unit) for e in parse_offer("AmazonEC2", document).entries}
    assert found == {("nat_hour", "standard", "hour"), ("nat_gb", "standard", "gb")}


def test_efs_prices_are_kept_per_storage_class_and_skip_access_and_overhead() -> None:
    def item(usage: str, storage_class: str) -> dict[str, object]:
        return product("Storage", usagetype=usage, storageClass=storage_class)

    names = {
        "g": ("UGW1-TimedStorage-ByteHrs", "General Purpose", "0.36"),
        "gz": ("UGW1-TimedStorage-Z-ByteHrs", "One Zone-General Purpose", "0.192"),
        "ia": ("UGW1-IATimedStorage-ByteHrs", "Infrequent Access", "0.0424"),
        "iaz": ("UGW1-IATimedStorage-Z-ByteHrs", "One Zone-Infrequent Access", "0.0226"),
        "ar": ("UGW1-ArchiveTimedStorage-ByteHrs", "Archive", "0.0096"),
        "et": ("UGW1-IATimedStorage-ET-ByteHrs", "Infrequent Access-ET", "0.0256"),
        "sf": ("UGW1-IATimedStorage-SmallFiles", "Infrequent Access-SmallFiles", "0.0424"),
    }
    document = offer(
        {k: item(u, c) for k, (u, c, _) in names.items()}
        | {"da": product("Storage", usagetype="UGW1-IADataAccess-Bytes")},
        {k: term(("GB-Mo", "0", "Inf", p)) for k, (_, _, p) in names.items()}
        | {"da": term(("GB", "0", "Inf", "0.012"))},
    )
    found = {e.key: e.tiers[0].usd for e in parse_offer("AmazonEFS", document).entries}
    assert found == {
        "general": Decimal("0.36"),
        "general-one-zone": Decimal("0.192"),
        "ia": Decimal("0.0424"),
        "ia-one-zone": Decimal("0.0226"),
        "archive": Decimal("0.0096"),
    }


def test_fixed_fee_prices_match_exact_usage_types() -> None:
    secrets = offer(
        {
            "s": product("Secret", usagetype="UGW1-AWSSecretsManager-Secrets"),
            "api": product("API Request", usagetype="UGW1-AWSSecretsManager-APIRequests"),
        },
        {
            "s": term(("Secrets", "0", "Inf", "0.40")),
            "api": term(("API Requests", "0", "Inf", "0.000005")),
        },
    )
    [secret] = parse_offer("AWSSecretsManager", secrets).entries
    assert (secret.service, secret.key, secret.unit) == ("secret_month", "standard", "month")
    kms = offer(
        {
            "k": product("Encryption Key", usagetype=f"{REGION}-KMS-Keys"),
            "other": product("Encryption Key", usagetype="eu-west-1-KMS-Keys"),
            "r": product("API Request", usagetype=f"{REGION}-KMS-Requests"),
        },
        {
            "k": term(("Keys", "0", "Inf", "1.00")),
            "other": term(("Keys", "0", "Inf", "1.00")),
            "r": term(("Requests", "0", "Inf", "0.000004")),
        },
    )
    [key] = parse_offer("awskms", kms).entries
    assert (key.service, key.key, key.region, key.unit) == (
        "kms_key_month",
        "customer",
        REGION,
        "month",
    )


def test_cloudwatch_log_prices_keep_ingestion_and_storage_and_skip_look_alikes() -> None:
    document = offer(
        {
            "in": product(
                "Data Payload", usagetype="UGW1-DataProcessing-Bytes", operation="PutLogEvents"
            ),
            "in-ia": product(
                "Data Payload", usagetype="UGW1-DataProcessingIA-Bytes", operation="PutLogEvents"
            ),
            "in-other": product(
                "Data Payload", usagetype="UGW1-DataProcessing-Bytes", operation="Other"
            ),
            "st": product("Storage Snapshot", usagetype="UGW1-TimedStorage-ByteHrs"),
            "st-ia": product("Storage Snapshot", usagetype="UGW1-TimedStorage-IA-ByteHrs"),
        },
        {
            "in": term(("GB", "0", "Inf", "0.675")),
            "in-ia": term(("GB", "0", "Inf", "0.2")),
            "in-other": term(("GB", "0", "Inf", "0.9")),
            "st": term(("GB-Mo", "0", "Inf", "0.039")),
            "st-ia": term(("GB-Mo", "0", "Inf", "0.018")),
        },
    )
    found = {(e.service, e.tiers[0].usd) for e in parse_offer("AmazonCloudWatch", document).entries}
    assert found == {("logs_ingest", Decimal("0.675")), ("logs_storage", Decimal("0.039"))}


def test_a_legacy_and_a_prefixed_usage_type_with_the_same_price_are_both_read_as_one_price() -> (
    None
):
    document = offer(
        {
            "a": product("Storage Snapshot", usagetype="TimedStorage-ByteHrs"),
            "b": product("Storage Snapshot", usagetype="USE1-TimedStorage-ByteHrs"),
        },
        {"a": term(("GB-Mo", "0", "Inf", "0.03")), "b": term(("GB-Mo", "0", "Inf", "0.03"))},
    )
    [entry] = parse_offer("AmazonCloudWatch", document).entries
    assert entry.tiers[0].usd == Decimal("0.03")


def test_opensearch_prices_skip_extended_support_and_read_volume_media() -> None:
    document = offer(
        {
            "i": product(
                "Amazon OpenSearch Service Instance",
                usagetype="UGW1-ESInstance:r6g.large",
                instanceType="r6g.large.search",
            ),
            "ext": product(
                "Amazon OpenSearch Service Instance",
                usagetype="UGW1-EnhancedOSExtendedSupport:r6g.large",
                instanceType="r6g.large.search",
            ),
            "g3": product("Amazon OpenSearch Service Volume", usagetype="UGW1-ES:GP3-Storage"),
            "g3io": product("Amazon OpenSearch Service Volume", usagetype="UGW1-ES:GP3-PIOPS"),
            "mag": product(
                "Amazon OpenSearch Service Volume", usagetype="UGW1-ES:Magnetic-Storage"
            ),
        },
        {
            "i": term(("Hrs", "0", "Inf", "0.201")),
            "ext": term(("Hrs", "0", "Inf", "0.9")),
            "g3": term(("GB-Mo", "0", "Inf", "0.1464")),
            "g3io": term(("PIOPS-Mo", "0", "Inf", "0.0096")),
            "mag": term(("GB-Mo", "0", "Inf", "0.08")),
        },
    )
    found = {(e.service, e.key): e.tiers[0].usd for e in parse_offer("AmazonES", document).entries}
    assert found == {
        ("os_instance", "r6g.large.search"): Decimal("0.201"),
        ("os_volume", "gp3"): Decimal("0.1464"),
        ("os_volume", "magnetic"): Decimal("0.08"),
    }


def test_elasticache_prices_are_per_engine_and_skip_extended_support() -> None:
    def node(usage: str, engine: str) -> dict[str, Any]:
        return product(
            "Cache Instance", usagetype=usage, instanceType="cache.r6g.large", cacheEngine=engine
        )

    def serverless(usage: str) -> dict[str, Any]:
        return product("ElastiCache Serverless", usagetype=usage, cacheEngine="Valkey")

    document = offer(
        {
            "r": node("UGW1-NodeUsage:cache.r6g.large", "Redis"),
            "v": node("UGW1-NodeUsage:cache.r6g.large", "Valkey"),
            "ext": node("UGW1-ExtendedSupportYr3-NodeUsage:cache.r6g.large", "Redis"),
            "ecpu": serverless("UGW1-ElastiCacheProcessingUnits:Valkey"),
            "data": serverless("UGW1-CachedData:Valkey"),
            "backup": serverless("UGW1-BackupUsage:Valkey"),
        },
        {
            "r": term(("Hrs", "0", "Inf", "0.246")),
            "v": term(("Hrs", "0", "Inf", "0.1968")),
            "ext": term(("Hrs", "0", "Inf", "0.394")),
            "ecpu": term(("ElastiCacheProcessingUnit", "0", "Inf", "0.0000000027")),
            "data": term(("GB-Hours", "0", "Inf", "0.101")),
            "backup": term(("GB-months", "0", "Inf", "0.085")),
        },
    )
    parsed = parse_offer("AmazonElastiCache", document)
    found = {(e.service, e.key): e.tiers[0].usd for e in parsed.entries}
    assert found == {
        ("cache_node", "cache.r6g.large|redis"): Decimal("0.246"),
        ("cache_node", "cache.r6g.large|valkey"): Decimal("0.1968"),
        ("cache_ecpu", "valkey"): Decimal("0.0000000027"),
        ("cache_gb_hour", "valkey"): Decimal("0.101"),
    }


def test_redshift_node_prices_are_read_by_node_type() -> None:
    document = offer(
        {
            "n": product(
                "Compute Instance", usagetype="UGW1-Node:ra3.xlplus", instanceType="ra3.xlplus"
            ),
            "other": product("Redshift Serverless", usagetype="UGW1-Redshift:ServerlessUsage"),
        },
        {"n": term(("Hrs", "0", "Inf", "1.086")), "other": term(("RPU-hr", "0", "Inf", "0.45"))},
    )
    [node] = parse_offer("AmazonRedshift", document).entries
    assert (node.service, node.key, node.tiers[0].usd) == (
        "redshift_node",
        "ra3.xlplus",
        Decimal("1.086"),
    )


def test_aurora_prices_separate_io_optimized_and_skip_unused_capacity() -> None:
    def instance(usage: str) -> dict[str, Any]:
        return product(
            "Database Instance",
            usagetype=usage,
            instanceType="db.r6g.large",
            databaseEngine="Aurora PostgreSQL",
            deploymentOption="Single-AZ",
        )

    document = offer(
        {
            "std": instance("UGW1-InstanceUsage:db.r6g.large"),
            "io": instance("UGW1-InstanceUsageIOOptimized:db.r6g.large"),
            "unused": instance("UGW1-UnusedBox:db.r6g.large"),
            "acu": product(
                "ServerlessV2",
                usagetype="UGW1-Aurora:ServerlessV2Usage",
                databaseEngine="Aurora PostgreSQL",
            ),
            "acu-io": product(
                "ServerlessV2",
                usagetype="UGW1-Aurora:ServerlessV2IOOptimizedUsage",
                databaseEngine="Aurora PostgreSQL",
            ),
            "st": product(
                "Database Storage", usagetype="UGW1-Aurora:StorageUsage", databaseEngine="Any"
            ),
            "st-pg": product(
                "Database Storage",
                usagetype="UGW1-Aurora:StorageUsage",
                databaseEngine="Aurora PostgreSQL",
            ),
            "st-io": product(
                "Database Storage",
                usagetype="UGW1-Aurora:IO-OptimizedStorageUsage",
                databaseEngine="Aurora PostgreSQL",
            ),
        },
        {
            "std": term(("Hrs", "0", "Inf", "0.313")),
            "io": term(("Hrs", "0", "Inf", "0.407")),
            "unused": term(("Hrs", "0", "Inf", "0.313")),
            "acu": term(("ACU-Hr", "0", "Inf", "0.14")),
            "acu-io": term(("ACU-Hr", "0", "Inf", "0.19")),
            "st": term(("GB-Mo", "0", "Inf", "0.13")),
            "st-pg": term(("GB-Mo", "0", "Inf", "0.13")),
            "st-io": term(("GB-Mo", "0", "Inf", "0.293")),
        },
    )
    found = {(e.service, e.key): e.tiers[0].usd for e in parse_offer("AmazonRDS", document).entries}
    assert found == {
        ("rds", "db.r6g.large|aurora-postgresql|single-az"): Decimal("0.313"),
        ("rds", "db.r6g.large|aurora-postgresql|single-az|io-optimized"): Decimal("0.407"),
        ("aurora_acu", "aurora-postgresql|standard"): Decimal("0.14"),
        ("aurora_acu", "aurora-postgresql|io-optimized"): Decimal("0.19"),
        ("aurora_storage", "standard"): Decimal("0.13"),
        ("aurora_storage", "io-optimized"): Decimal("0.293"),
    }
