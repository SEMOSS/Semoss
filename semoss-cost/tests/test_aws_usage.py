from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from aws_fakes import REGION, FakeClient, FakeSession, hourly, utc

from semoss_cost.aws_prices import IndexedCatalog, PriceCatalog
from semoss_cost.aws_usage import (
    CONNECT_SECONDS,
    MAX_ATTEMPTS,
    READ_SECONDS,
    AwsCollection,
    AwsCollector,
    AwsDayLine,
    AwsSettings,
    _BoundedSession,
    estimate_pools,
    mask_account_ids,
    scrub_arns,
    service_notes,
    unpriced_models_note,
)
from semoss_cost.cloud import NOTE_LIMIT, cap_notes, totals_by_service
from semoss_cost.semoss_usage import SyncWindow

WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 3))  # two days; December has 31


def entry(
    service: str, key: str, unit: str, *tiers: tuple[str, str], label: str | None = None
) -> dict[str, Any]:
    return {
        "offer": "AmazonTest",
        "service": service,
        "key": key,
        "region": REGION,
        "unit": unit,
        "tiers": [{"from_quantity": begin, "usd": usd} for begin, usd in tiers],
        "label": label,
    }


def catalog(*entries: dict[str, Any]) -> IndexedCatalog:
    return IndexedCatalog(
        PriceCatalog.model_validate({"retrieved_at": "2026-12-01T00:00:00Z", "entries": entries})
    )


def collector(
    settings: AwsSettings | None, prices: IndexedCatalog | None, **clients: FakeClient
) -> AwsCollector:
    return AwsCollector(
        settings or AwsSettings(enabled=True, regions=[REGION]),
        prices,
        FakeSession(**clients),
        now=lambda: utc(2026, 12, 3),
    )


def cloudwatch(**by_dimension: list[dict[str, Any]]) -> FakeClient:
    """CloudWatch that answers per dimension value (instance, bucket or model)."""

    def statistics(**request: Any) -> dict[str, Any]:
        value = request["Dimensions"][0]["Value"]
        name = request["MetricName"]
        return {"Datapoints": by_dimension.get(f"{value}:{name}", by_dimension.get(value, []))}

    return FakeClient(get_metric_statistics=statistics)


def instance(
    identifier: str, kind: str = "m5.large", state: str = "running", **extra: Any
) -> dict[str, Any]:
    return {
        "InstanceId": identifier,
        "InstanceType": kind,
        "State": {"Name": state},
        "Tags": [{"Key": "Name", "Value": f"name-{identifier}"}],
        **extra,
    }


def test_settings_are_off_by_default_and_validate_when_enabled() -> None:
    assert AwsSettings.from_env({}).enabled is False
    assert AwsSettings.from_env({"SEMOSS_COST_AWS_ENABLED": "false"}) == AwsSettings()
    on = {"SEMOSS_COST_AWS_ENABLED": "true"}
    with pytest.raises(ValueError, match="REGIONS"):
        AwsSettings.from_env(on)
    full = AwsSettings.from_env(
        {
            **on,
            "SEMOSS_COST_AWS_REGIONS": "us-gov-west-1, us-gov-east-1",
            "SEMOSS_COST_AWS_TAG": "app=semoss",
            "SEMOSS_COST_AWS_PRICE_FILE": "/etc/prices.json",
            "SEMOSS_COST_AWS_PRICE_API": "true",
            "SEMOSS_COST_AWS_BEDROCK_MODELS": "id-one=Model One;id-two=Model Two",
        }
    )
    assert full.regions == ["us-gov-west-1", "us-gov-east-1"]
    assert full.tag == ("app", "semoss") and full.price_api is True
    assert full.bedrock_models == {"id-one": "Model One", "id-two": "Model Two"}
    assert str(full.price_file) == "/etc/prices.json"
    assert AwsSettings.from_env({**on, "AWS_REGION": "us-gov-west-1"}).regions == ["us-gov-west-1"]
    for bad in (
        {"SEMOSS_COST_AWS_ENABLED": "yes"},
        {**on, "AWS_REGION": "r", "SEMOSS_COST_AWS_TAG": "novalue"},
        {**on, "AWS_REGION": "r", "SEMOSS_COST_AWS_PRICE_API": "1"},
        {**on, "AWS_REGION": "r", "SEMOSS_COST_AWS_BEDROCK_MODELS": "missing-name"},
    ):
        with pytest.raises(ValueError):
            AwsSettings.from_env(bad)


def test_ec2_hours_come_from_cloudwatch_samples_and_price_by_platform() -> None:
    ec2 = FakeClient(
        describe_instances=[
            {
                "Reservations": [
                    {
                        "Instances": [
                            instance("i-1"),
                            instance("i-win", Platform="windows"),
                            instance("i-gone", state="terminated"),
                        ]
                    }
                ]
            }
        ],
        describe_volumes=[],
    )
    cw = cloudwatch(
        **{
            "i-1": hourly(utc(2026, 12, 1), 24) + hourly(utc(2026, 12, 2), 10),
            "i-win": hourly(utc(2026, 12, 2), 3),
        }
    )
    prices = catalog(
        entry("ec2", "m5.large|linux", "hour", ("0", "0.12")),
        entry("ec2", "m5.large|windows", "hour", ("0", "0.20")),
    )
    result = collector(None, prices, ec2=ec2, cloudwatch=cw).collect(WINDOW)
    by_key = {(line.day.isoformat(), line.resource_id): line for line in result.lines}
    assert set(by_key) == {
        ("2026-12-01", "i-1"),
        ("2026-12-02", "i-1"),
        ("2026-12-02", "i-win"),
    }
    assert by_key[("2026-12-01", "i-1")].amount_usd == Decimal("2.88")  # 24 h x $0.12
    assert by_key[("2026-12-02", "i-1")].amount_usd == Decimal("1.2")
    assert by_key[("2026-12-02", "i-win")].amount_usd == Decimal("0.6")
    assert by_key[("2026-12-01", "i-1")].resource_name == "name-i-1"
    assert "24 running hours x $0.12 = $2.880000" in by_key[("2026-12-01", "i-1")].formula
    assert result.notes == []


def test_a_missing_price_is_unavailable_not_zero_and_is_reported() -> None:
    ec2 = FakeClient(
        describe_instances=[{"Reservations": [{"Instances": [instance("i-1", "x9.huge")]}]}],
        describe_volumes=[],
    )
    cw = cloudwatch(**{"i-1": hourly(utc(2026, 12, 1), 5)})
    result = collector(None, catalog(), ec2=ec2, cloudwatch=cw).collect(WINDOW)
    [line] = result.lines
    assert line.amount_usd is None and line.unit_usd is None
    assert "No ec2 price for x9.huge|linux" in result.notes[0]
    assert totals_by_service(result.lines) == {"ec2": (Decimal(0), 1)}
    pools, warnings = estimate_pools(result.lines)
    assert pools == [] and "1 estimate lines have no price" in warnings[0]


def test_a_missing_catalog_still_collects_unpriced_lines() -> None:
    ec2 = FakeClient(
        describe_instances=[{"Reservations": [{"Instances": [instance("i-1")]}]}],
        describe_volumes=[],
    )
    cw = cloudwatch(**{"i-1": hourly(utc(2026, 12, 1), 1)})
    [line] = collector(None, None, ec2=ec2, cloudwatch=cw).collect(WINDOW).lines
    assert line.amount_usd is None


def test_tag_filter_is_sent_to_ec2_and_matched_for_other_services() -> None:
    ec2 = FakeClient(describe_instances=[{"Reservations": []}], describe_volumes=[])
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    collector(settings, catalog(), ec2=ec2, cloudwatch=cloudwatch()).collect(WINDOW)
    expected = [{"Name": "tag:app", "Values": ["semoss"]}]
    assert ec2.pagers["describe_instances"].kwargs["Filters"] == expected
    assert ec2.pagers["describe_volumes"].kwargs["Filters"] == expected
    matcher = collector(settings, catalog())
    assert matcher._tag_ok([{"Key": "app", "Value": "semoss"}])
    assert matcher._tag_ok({"app": "semoss"})
    assert matcher._tag_ok([{"key": "app", "value": "semoss"}])  # ECS spelling
    assert not matcher._tag_ok([{"Key": "app", "Value": "other"}, "junk"])
    assert not matcher._tag_ok(None)
    assert collector(None, catalog())._tag_ok(None)


def test_ebs_is_prorated_per_day_and_starts_at_creation() -> None:
    ec2 = FakeClient(
        describe_instances=[{"Reservations": []}],
        describe_volumes=[
            {
                "Volumes": [
                    {
                        "VolumeId": "vol-old",
                        "VolumeType": "gp3",
                        "Size": 310,
                        "CreateTime": utc(2026, 6, 1),
                    },
                    {
                        "VolumeId": "vol-new",
                        "VolumeType": "gp3",
                        "Size": 100,
                        "CreateTime": utc(2026, 12, 2, 8),
                    },
                ]
            }
        ],
    )
    prices = catalog(entry("ebs", "gp3", "gb_month", ("0", "0.10")))
    result = collector(None, prices, ec2=ec2, cloudwatch=cloudwatch()).collect(WINDOW)
    amounts = {(line.day.isoformat(), line.resource_id): line.amount_usd for line in result.lines}
    assert amounts == {
        ("2026-12-01", "vol-old"): Decimal("1.000000"),  # 310 GB x $0.10 / 31 days
        ("2026-12-02", "vol-old"): Decimal("1.000000"),
        ("2026-12-02", "vol-new"): Decimal("0.322581"),  # 100 GB x $0.10 / 31 days
    }


def test_rds_bills_instance_hours_and_storage_even_for_a_stopped_day() -> None:
    db = {
        "DBInstanceIdentifier": "semoss-db",
        "DBInstanceArn": "arn:aws-us-gov:rds:us-gov-west-1:111:db:semoss-db",
        "DBInstanceClass": "db.m5.large",
        "Engine": "postgres",
        "MultiAZ": True,
        "StorageType": "gp3",
        "AllocatedStorage": 310,
        "InstanceCreateTime": utc(2026, 1, 1),
    }
    rds = FakeClient(
        describe_db_instances=[{"DBInstances": [db]}],
        list_tags_for_resource={"TagList": [{"Key": "app", "Value": "semoss"}]},
    )
    cw = cloudwatch(**{"semoss-db": hourly(utc(2026, 12, 1), 12)})
    prices = catalog(
        entry("rds", "db.m5.large|postgres|multi-az", "hour", ("0", "0.30")),
        entry("rds_storage", "General Purpose-GP3|postgres|multi-az", "gb_month", ("0", "0.23")),
    )
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    result = collector(settings, prices, rds=rds, cloudwatch=cw).collect(WINDOW)
    rows = {(line.day.isoformat(), line.component): line.amount_usd for line in result.lines}
    assert rows == {
        ("2026-12-01", "db.m5.large postgres multi-az"): Decimal("3.6"),
        ("2026-12-01", "postgres storage"): Decimal("2.3"),  # 310 GB x $0.23 / 31
        ("2026-12-02", "postgres storage"): Decimal("2.3"),  # stopped all day, still stored
    }
    assert rds.calls[0][0] == "list_tags_for_resource"
    other = FakeClient(
        describe_db_instances=[{"DBInstances": [db]}],
        list_tags_for_resource={"TagList": [{"Key": "app", "Value": "different"}]},
    )
    skipped = collector(settings, prices, rds=other, cloudwatch=cw).collect(WINDOW)
    assert skipped.lines == []


def s3_client() -> FakeClient:
    buckets = {"a": REGION, "b": REGION, "elsewhere": "eu-west-1", "untagged": REGION}

    def location(Bucket: str) -> dict[str, str]:  # noqa: N803 - boto3 argument name
        return {"LocationConstraint": buckets[Bucket]}

    def tagging(Bucket: str) -> dict[str, Any]:  # noqa: N803
        if Bucket == "untagged":
            raise RuntimeError("NoSuchTagSet")
        return {"TagSet": [{"Key": "app", "Value": "semoss"}]}

    return FakeClient(
        list_buckets={"Buckets": [{"Name": name} for name in buckets]},
        get_bucket_location=location,
        get_bucket_tagging=tagging,
    )


def test_s3_standard_storage_shares_account_tiers_across_buckets() -> None:
    gib = 1024**3
    cw = cloudwatch(
        a=[{"Timestamp": utc(2026, 12, 1), "Average": 30000 * gib}],
        b=[{"Timestamp": utc(2026, 12, 1), "Average": 30000 * gib}],
        elsewhere=[{"Timestamp": utc(2026, 12, 1), "Average": 999 * gib}],
    )
    prices = catalog(
        entry("s3_standard", "standard", "gb_month", ("0", "0.039"), ("51200", "0.037"))
    )
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    result = collector(settings, prices, s3=s3_client(), cloudwatch=cw).collect(WINDOW)
    month = Decimal(51200) * Decimal("0.039") + Decimal(8800) * Decimal("0.037")
    assert {line.resource_id for line in result.lines} == {"a", "b"}
    total = sum((line.amount_usd or Decimal(0) for line in result.lines), Decimal(0))
    assert abs(total - month / 31) < Decimal("0.00001")
    assert all(line.amount_usd == result.lines[0].amount_usd for line in result.lines)
    assert "tiered" in result.lines[0].formula


def test_s3_without_a_tag_filter_includes_untagged_buckets() -> None:
    gib = 1024**3
    cw = cloudwatch(untagged=[{"Timestamp": utc(2026, 12, 2), "Average": 31 * gib}])
    prices = catalog(entry("s3_standard", "standard", "gb_month", ("0", "0.1")))
    [line] = collector(None, prices, s3=s3_client(), cloudwatch=cw).collect(WINDOW).lines
    assert (line.resource_id, line.day, line.amount_usd) == (
        "untagged",
        date(2026, 12, 2),
        Decimal("0.1"),
    )


def fargate_client(**service: Any) -> FakeClient:
    described = {
        "serviceArn": "arn:aws-us-gov:ecs:us-gov-west-1:111:service/c/web",
        "serviceName": "web",
        "launchType": "FARGATE",
        "runningCount": 2,
        "taskDefinition": "web:1",
        "createdAt": utc(2026, 12, 2),
        "tags": [{"key": "app", "value": "semoss"}],
        **service,
    }
    return FakeClient(
        list_clusters=[{"clusterArns": ["c"]}],
        list_services=[{"serviceArns": ["s1"]}],
        describe_services={"services": [described]},
        describe_task_definition={
            "taskDefinition": {
                "cpu": "512",
                "memory": "2048",
                "runtimePlatform": {"cpuArchitecture": "ARM64"},
            }
        },
    )


def test_fargate_assumes_the_current_task_count_from_creation_on() -> None:
    prices = catalog(
        entry("fargate_vcpu", "arm", "vcpu_hour", ("0", "0.04")),
        entry("fargate_gb", "arm", "gb_hour", ("0", "0.005")),
    )
    ecs = fargate_client()
    result = collector(None, prices, ecs=ecs).collect(WINDOW)
    rows = {(line.day.isoformat(), line.component): line for line in result.lines}
    assert set(rows) == {("2026-12-02", "vCPU"), ("2026-12-02", "memory")}  # created on the 2nd
    assert rows[("2026-12-02", "vCPU")].amount_usd == Decimal("0.96")  # 0.5 vCPU x 48 h x 0.04
    assert rows[("2026-12-02", "memory")].amount_usd == Decimal("0.48")  # 2 GB x 48 h x 0.005
    assert "assumed constant" in rows[("2026-12-02", "vCPU")].formula


def test_fargate_skips_other_launch_types_and_unmatched_tags() -> None:
    prices = catalog(entry("fargate_vcpu", "arm", "vcpu_hour", ("0", "0.04")))
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    assert (
        collector(settings, prices, ecs=fargate_client(launchType="EC2")).collect(WINDOW).lines
        == []
    )
    wrong = fargate_client(tags=[{"key": "app", "value": "x"}])
    assert collector(settings, prices, ecs=wrong).collect(WINDOW).lines == []
    capacity = fargate_client(
        launchType=None, capacityProviderStrategy=[{"capacityProvider": "FARGATE"}]
    )
    assert collector(settings, prices, ecs=capacity).collect(WINDOW).lines
    idle = fargate_client(runningCount=0)
    assert collector(settings, prices, ecs=idle).collect(WINDOW).lines == []


def bedrock_cloudwatch() -> FakeClient:
    def metrics(**request: Any) -> list[dict[str, Any]]:
        return [
            {
                "Metrics": [
                    {"Dimensions": [{"Name": "ModelId", "Value": model}]}
                    for model in ("anthropic.claude-sonnet-4-5-20250929-v1:0", "mystery.model-v1:0")
                ]
            }
        ]

    def statistics(**request: Any) -> dict[str, Any]:
        tokens = 2_000_000 if request["MetricName"] == "InputTokenCount" else 500_000
        return {"Datapoints": [{"Timestamp": utc(2026, 12, 1), "Sum": tokens}]}

    client = FakeClient(get_metric_statistics=statistics)
    client.responses["list_metrics"] = metrics()
    return client


def test_bedrock_tokens_are_priced_per_million_and_unmatched_models_are_flagged() -> None:
    prices = catalog(
        entry(
            "bedrock_input", "claudesonnet45", "million_tokens", ("0", "3.6"), label="Sonnet 4.5"
        ),
        entry(
            "bedrock_output", "claudesonnet45", "million_tokens", ("0", "18"), label="Sonnet 4.5"
        ),
    )
    result = collector(None, prices, cloudwatch=bedrock_cloudwatch()).collect(WINDOW)
    by = {(line.resource_id[:9], line.component): line for line in result.lines}
    assert by[("anthropic", "input tokens")].amount_usd == Decimal("7.2")
    assert by[("anthropic", "output tokens")].amount_usd == Decimal("9")
    assert by[("mystery.m", "input tokens")].amount_usd is None
    assert any("No Bedrock price matched model mystery.model" in note for note in result.notes)
    assert not any("SEMOSS_COST_AWS_BEDROCK_MODELS=" in note for note in result.notes)
    mapped = AwsSettings(
        enabled=True, regions=[REGION], bedrock_models={"mystery.model-v1:0": "Claude Sonnet 4.5"}
    )
    explicit = collector(mapped, prices, cloudwatch=bedrock_cloudwatch()).collect(WINDOW)
    assert all(line.amount_usd is not None for line in explicit.lines)


def test_one_service_failing_never_hides_the_others() -> None:
    class Denied(Exception):
        response = {"Error": {"Code": "AccessDenied"}}

    session = FakeSession(
        ec2=Denied(),
        rds=FakeClient(describe_db_instances=[{"DBInstances": []}]),
        cloudwatch=cloudwatch(),
        s3=FakeClient(list_buckets={"Buckets": []}),
        ecs=FakeClient(list_clusters=[{"clusterArns": []}]),
    )
    result = AwsCollector(
        AwsSettings(enabled=True, regions=[REGION]),
        catalog(),
        session,
        now=lambda: utc(2026, 12, 3),
    ).collect(WINDOW)
    # NAT gateways are read through the same denied EC2 client
    assert result.notes == [
        f"EC2 and EBS in {REGION} was not estimated: AccessDenied",
        f"NAT gateways in {REGION} was not estimated: AccessDenied",
    ]
    assert ("rds", REGION) in session.requested


def test_pools_group_known_amounts_by_service_and_report_unpriced_lines() -> None:
    ec2 = FakeClient(
        describe_instances=[
            {"Reservations": [{"Instances": [instance("i-1"), instance("i-2", "x9.huge")]}]}
        ],
        describe_volumes=[],
    )
    cw = cloudwatch(**{"i-1": hourly(utc(2026, 12, 1), 2), "i-2": hourly(utc(2026, 12, 1), 2)})
    prices = catalog(entry("ec2", "m5.large|linux", "hour", ("0", "0.5")))
    lines = collector(None, prices, ec2=ec2, cloudwatch=cw).collect(WINDOW).lines
    pools, warnings = estimate_pools(lines)
    [(pool, amount)] = pools
    assert (pool.id, amount) == ("aws-ec2", Decimal("1.000000"))
    assert warnings == ["aws-ec2: 1 estimate lines have no price and are excluded."]


def test_bedrock_stays_a_cross_check_and_is_never_allocated_as_a_pool() -> None:
    bedrock = catalog(
        entry("bedrock_input", "claudesonnet45", "million_tokens", ("0", "3.6"), label="S"),
        entry("bedrock_output", "claudesonnet45", "million_tokens", ("0", "18"), label="S"),
    )
    lines = collector(None, bedrock, cloudwatch=bedrock_cloudwatch()).collect(WINDOW).lines
    assert totals_by_service(lines)["bedrock"][0] > 0
    assert estimate_pools(lines) == ([], [])


def test_an_unpriced_bedrock_model_note_names_the_close_price_list_names() -> None:
    known = {
        "openaigpt6sol": "OpenAI GPT-6 Sol",
        "openaigpt62sol": "OpenAI GPT-6.2 Sol",
        "openaigpt63astra": "OpenAI GPT-6.3 Astra",
        "openaigpt6astra": "OpenAI GPT-6 Astra",
        "claudesonnet45": "Claude Sonnet 4.5",
    }
    note = AwsCollector._no_bedrock_price("us.openai.gpt-6.2-sol", known)
    assert note.startswith("No Bedrock price matched model us.openai.gpt-6.2-sol; map it")
    assert "SEMOSS_COST_AWS_BEDROCK_MODELS='us.openai.gpt-6.2-sol=OpenAI GPT-6.2 Sol'" in note
    assert "OpenAI GPT-6 Sol" not in note and "check it is the same model" in note
    astra = AwsCollector._no_bedrock_price("us.openai.gpt-6.3-astra", known)
    assert "='us.openai.gpt-6.3-astra=OpenAI GPT-6.3 Astra'" in astra
    assert "GPT-6 Astra" not in astra
    plain = AwsCollector._no_bedrock_price("amazon.titan-embed-text-v2:0", known)
    assert plain == "No Bedrock price matched model amazon.titan-embed-text-v2:0; map it explicitly"
    two = AwsCollector._no_bedrock_price(
        "openai.gpt-6.3-sol", {"a": "GPT-6 Sol", "b": "OpenAI GPT-6 Sol", "c": "OpenAI GPT-6.1 Sol"}
    )
    # no name has version 6.3: other versions are listed without a ready-made setting
    assert "no model with that exact version" in two and "SEMOSS_COST_AWS_BEDROCK_MODELS" not in two
    assert "OpenAI GPT-6 Sol" in two and "OpenAI GPT-6.1 Sol" in two


def test_service_notes_cover_only_the_services_an_estimate_has() -> None:
    assert service_notes([]) == []
    assert service_notes(["s3", "rds"]) == []
    [ec2] = service_notes(["ec2", "ec2"])
    assert "Savings Plan or reservation" in ec2
    [bedrock] = service_notes(["bedrock", "s3"])
    assert "Cost Explorer" in bedrock and "cache" in bedrock and "invoice" in bedrock
    assert len(service_notes(["bedrock", "ec2"])) == 2


def test_a_global_profile_with_no_global_price_is_not_told_to_map_again() -> None:
    known = {"openaigpt54": "OpenAI GPT-5.4"}
    # the mapping is in effect (the in-geography price is found); only the global price is missing
    note = AwsCollector._no_bedrock_price("global.openai.gpt-5.4", known, "OpenAI GPT-5.4")
    assert "in the price list as OpenAI GPT-5.4 but has no global price" in note
    assert "SEMOSS_COST_AWS_BEDROCK_MODELS" not in note and "us." in note
    # not mapped yet: the mapping is still suggested
    unmapped = AwsCollector._no_bedrock_price("global.openai.gpt-5.4", known)
    assert "SEMOSS_COST_AWS_BEDROCK_MODELS='global.openai.gpt-5.4=OpenAI GPT-5.4'" in unmapped


def _unpriced_line(model: str, *, priced: bool = False) -> AwsDayLine:
    return AwsDayLine(
        day=date(2026, 12, 1),
        service="bedrock",
        component="input tokens",
        resource_id=model,
        region="us-east-1",
        quantity=Decimal(1),
        unit="tokens",
        amount_usd=Decimal(1) if priced else None,
        formula="1",
        note=None if priced else f"No Bedrock price matched model {model}",
    )


def test_the_notes_say_how_many_bedrock_models_have_no_price_up_front() -> None:
    assert unpriced_models_note([]) is None
    assert unpriced_models_note([_unpriced_line("m1", priced=True)]) is None
    one = unpriced_models_note([_unpriced_line("m1"), _unpriced_line("m1")])
    assert one is not None and one.startswith("1 Bedrock model has no price and is left out")
    many = unpriced_models_note([_unpriced_line(f"m{i:02}") for i in range(20)])
    assert many is not None and "20 Bedrock models have no price" in many
    assert "m00" in many and "and 8 more" in many and "m19" not in many


def test_a_long_list_of_notes_says_how_many_are_left_out() -> None:
    notes = [f"note {i}" for i in range(NOTE_LIMIT)]
    assert cap_notes(notes) == notes
    capped = cap_notes([*notes, "one more", "and another"])
    assert len(capped) == NOTE_LIMIT and capped[: NOTE_LIMIT - 1] == notes[: NOTE_LIMIT - 1]
    assert capped[-1] == "3 more notes are not shown."


def test_fargate_lines_name_the_cluster_and_service_never_the_arn() -> None:
    prices = catalog(
        entry("fargate_vcpu", "arm", "vcpu_hour", ("0", "0.04")),
        entry("fargate_gb", "arm", "gb_hour", ("0", "0.005")),
    )
    ecs = fargate_client(clusterArn="arn:aws-us-gov:ecs:us-gov-west-1:123456789012:cluster/prod")
    result = collector(None, prices, ecs=ecs).collect(WINDOW)
    assert {line.resource_id for line in result.lines} == {"prod/web"}
    assert "123456789012" not in result.model_dump_json()


def test_fargate_without_a_cluster_arn_falls_back_to_the_scrubbed_service_arn() -> None:
    prices = catalog(entry("fargate_vcpu", "arm", "vcpu_hour", ("0", "0.04")))
    result = collector(None, prices, ecs=fargate_client()).collect(WINDOW)
    assert {line.resource_id for line in result.lines} == {"c/web"}


@pytest.mark.parametrize(
    ("raw", "clean"),
    [
        ("arn:aws:ecs:us-east-1:123456789012:service/prod/web", "prod/web"),
        ("arn:aws-us-gov:ecs:us-gov-west-1:123456789012:service/web", "web"),
        ("arn:aws-us-gov:bedrock:us-gov-west-1:123456789012:inference-profile/us.m", "us.m"),
        ("arn:aws:s3:::bucket", "bucket"),
        ("i-0abc and anthropic.claude-3", "i-0abc and anthropic.claude-3"),
        (
            "No price for arn:aws:rds:us-east-1:123456789012:db:main in the catalog",
            "No price for db:main in the catalog",
        ),
    ],
)
def test_scrub_arns_keeps_only_the_resource_part(raw: str, clean: str) -> None:
    assert scrub_arns(raw) == clean


def test_a_line_or_note_carrying_an_arn_is_cleaned_when_built_or_read_back() -> None:
    arn = "arn:aws:ecs:us-east-1:123456789012:service/prod/web"
    stored = AwsDayLine(
        day=date(2026, 12, 2),
        service="fargate",
        component="vCPU",
        resource_id=arn,
        resource_name="web",
        region="us-east-1",
        quantity=Decimal(1),
        unit="vCPU-hours",
        formula=f"for {arn}",
        note=f"missing for {arn}",
    )
    # a row saved before the fix holds the ARN in its JSON; reading it back cleans it
    reread = AwsDayLine.model_validate_json(stored.model_dump_json().replace("prod/web", arn))
    for line in (stored, reread):
        assert line.resource_id == "prod/web"
        assert "123456789012" not in line.model_dump_json()
    notes = AwsCollection(notes=[f"skipped {arn}"]).notes
    assert notes == ["skipped prod/web"]


def test_the_sync_budget_is_a_setting_with_bounds() -> None:
    on = {"SEMOSS_COST_AWS_ENABLED": "true", "SEMOSS_COST_AWS_REGIONS": REGION}
    assert AwsSettings.from_env(on).sync_seconds == 300
    assert AwsSettings.from_env({**on, "SEMOSS_COST_AWS_SYNC_SECONDS": "90"}).sync_seconds == 90
    for bad in ("9", "3601", "soon", "", "-5", "1.5"):
        with pytest.raises(ValueError, match="SEMOSS_COST_AWS_SYNC_SECONDS"):
            AwsSettings.from_env({**on, "SEMOSS_COST_AWS_SYNC_SECONDS": bad})


def test_every_boto_client_is_made_with_short_time_limits() -> None:
    seen: list[tuple[str, str | None, object]] = []

    class Inner:
        def client(
            self, service: str, region_name: str | None = None, config: object = None
        ) -> str:
            seen.append((service, region_name, config))
            return "client"

    config = object()
    assert _BoundedSession(Inner(), config).client("ec2", region_name=REGION) == "client"
    assert seen == [("ec2", REGION, config)]
    assert CONNECT_SECONDS <= 10 and READ_SECONDS <= 60 and MAX_ATTEMPTS <= 3


class StepClock:
    """A clock that moves ``step`` seconds each time it is read."""

    def __init__(self, step: float) -> None:
        self.step, self.value = step, -step

    def __call__(self) -> float:
        self.value += self.step
        return self.value


def test_a_sync_that_runs_out_of_time_stops_starting_services_and_says_what_it_left() -> None:
    session = FakeSession(
        ec2=FakeClient(describe_instances=[], describe_volumes=[]),
        cloudwatch=cloudwatch(),
    )
    # reads: 0 s at the start, 6 s before EC2 and EBS (runs), 12 s before RDS (over the budget)
    settings = AwsSettings(enabled=True, regions=[REGION], sync_seconds=10)
    result = AwsCollector(settings, None, session, clock=StepClock(6)).collect(WINDOW)
    assert result.complete is False
    assert result.not_reached == [
        f"{name} in {REGION}"
        for name in (
            "RDS",
            "S3",
            "Fargate",
            "Bedrock",
            "Load balancers",
            "NAT gateways",
            "EFS",
            "Secrets Manager",
            "KMS keys",
            "CloudWatch Logs",
            "OpenSearch",
            "ElastiCache",
            "Redshift",
            "Athena",
        )
    ]
    assert result.kept_services == [
        "athena",
        "bedrock",
        "efs",
        "elasticache",
        "elb",
        "fargate",
        "kms",
        "logs",
        "nat",
        "opensearch",
        "rds",
        "redshift",
        "s3",
        "secret",
    ]
    assert result.notes[0].startswith("The sync stopped after 10 seconds")
    assert all(name in result.notes[0] for name in result.not_reached)
    assert not any("EC2 and EBS" in name for name in result.not_reached)
    # every step that was not reached also has its own "timed_out" entry, so a reader of the steps
    # never has to compare them with the not-reached list to learn what was skipped
    skipped = [f"{item.step} in {item.scope}" for item in result.steps if item.state == "timed_out"]
    assert skipped == result.not_reached
    assert [item.state for item in result.steps].count("read") == 1


def test_a_sync_within_its_budget_is_complete() -> None:
    session = FakeSession(ec2=FakeClient(describe_instances=[], describe_volumes=[]))
    result = AwsCollector(
        AwsSettings(enabled=True, regions=[REGION]), None, session, clock=lambda: 0.0
    ).collect(WINDOW)
    assert (result.complete, result.not_reached, result.kept_services) == (True, [], [])


def line(day: str, service: str, resource: str, usd: str) -> AwsDayLine:
    return AwsDayLine(
        day=date.fromisoformat(day),
        service=service,  # type: ignore[arg-type]
        component="c",
        resource_id=resource,
        region=REGION,
        quantity=Decimal(1),
        unit="u",
        amount_usd=Decimal(usd),
        formula="f",
    )


def test_a_partial_sync_keeps_the_earlier_lines_of_what_it_never_read(tmp_path: Any) -> None:
    from semoss_cost.operations_ledger import OperationsLedger

    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    window = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))
    ledger.save_aws_lines(
        window,
        AwsCollection(
            lines=[line("2026-12-01", "ec2", "old", "1"), line("2026-12-01", "s3", "bucket", "2")]
        ),
    )
    ledger.save_aws_lines(
        window,
        AwsCollection(
            lines=[line("2026-12-01", "ec2", "new", "3")],
            complete=False,
            not_reached=[f"S3 in {REGION}"],
            kept_services=["s3"],
        ),
    )
    stored = {(item.service, item.resource_id) for item in ledger.aws_lines(window)}
    assert stored == {("ec2", "new"), ("s3", "bucket")}  # ec2 replaced, s3 kept
    assert ledger.aws_status()["last_result"]["complete"] is False  # type: ignore[index]
    assert ledger.aws_status()["last_result"]["not_reached"] == [f"S3 in {REGION}"]  # type: ignore[index]
    ledger.save_aws_lines(window, AwsCollection(lines=[line("2026-12-01", "ec2", "n2", "4")]))
    assert {(item.service, item.resource_id) for item in ledger.aws_lines(window)} == {
        ("ec2", "n2")
    }  # a complete sync replaces everything, as before


@pytest.mark.parametrize(
    ("raw", "clean"),
    [
        ("aws-logs-123456789012-us-east-1", "aws-logs-<account>-us-east-1"),
        ("cdk-assets-123456789012", "cdk-assets-<account>"),
        ("123456789012-athena-results", "<account>-athena-results"),
        ("tokens-1234567890123", "tokens-1234567890123"),  # 13 digits is not an id
        ("i-0123456789abcdef0", "i-0123456789abcdef0"),
        ("plain-bucket", "plain-bucket"),
    ],
)
def test_mask_account_ids_hides_only_a_twelve_digit_run(raw: str, clean: str) -> None:
    assert mask_account_ids(raw) == clean


def test_a_bucket_name_with_an_account_id_is_masked_on_build_and_on_read_back() -> None:
    kwargs: dict[str, Any] = {
        "day": date(2026, 12, 2),
        "service": "s3",
        "component": "Standard storage",
        "region": "us-east-1",
        "quantity": Decimal(1),
        "unit": "GB",
        "formula": "100000000000 GB x $1 = $100000000000",  # a quantity, not an id
    }
    line = AwsDayLine(resource_id="aws-logs-123456789012-us-east-1", **kwargs)
    again = AwsDayLine.model_validate_json(
        line.model_dump_json().replace("<account>", "123456789012")
    )
    for item in (line, again):
        assert item.resource_id == "aws-logs-<account>-us-east-1"
        assert "123456789012" not in item.model_dump_json()
        assert "100000000000" in item.formula  # the formula keeps its numbers


def test_the_stop_note_stays_first_even_with_an_unpriced_models_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = FakeSession(
        ec2=FakeClient(describe_instances=[], describe_volumes=[]), cloudwatch=cloudwatch()
    )
    settings = AwsSettings(enabled=True, regions=[REGION, "us-gov-east-1"], sync_seconds=10)
    monkeypatch.setattr(
        AwsCollector, "_bedrock", lambda self, region, window: [_unpriced_line("some.model")]
    )
    # every service of the first region runs (Bedrock too); the second region runs out of time
    result = AwsCollector(settings, None, session, clock=StepClock(1.5)).collect(WINDOW)
    assert result.complete is False
    assert result.notes[0].startswith("The sync stopped after 10 seconds")
    assert "model has no price" in result.notes[1] or "models have no price" in result.notes[1]


# --- load balancers, NAT gateways and EFS ---


def utc_day(day: int, hour: int = 0) -> Any:
    return utc(2026, 12, day, hour)


def lb(kind: str, name: str = "web", created: Any = None) -> dict[str, Any]:
    prefix = "app" if kind == "application" else "net"
    return {
        "LoadBalancerArn": f"arn:aws:elasticloadbalancing:{REGION}:123456789012:"
        f"loadbalancer/{prefix}/{name}/abc",
        "LoadBalancerName": name,
        "Type": kind,
        "CreatedTime": created or utc_day(1),
    }


def lcu_cloudwatch(per_day: dict[int, float]) -> FakeClient:
    return FakeClient(
        get_metric_statistics=lambda **request: {
            "Datapoints": [
                {"Timestamp": utc_day(day), "Sum": total} for day, total in per_day.items()
            ]
        }
    )


def test_a_load_balancer_is_billed_for_its_hours_and_its_capacity_units() -> None:
    prices = catalog(
        entry("elb_hour", "application", "hour", ("0", "0.0225")),
        entry("elb_lcu", "application", "lcu_hour", ("0", "0.008")),
    )
    cw = lcu_cloudwatch({1: 1200.0})  # 1200 per-minute samples -> 20 LCU-hours
    elbv2 = FakeClient(
        describe_load_balancers=[
            {"LoadBalancers": [lb("application"), {**lb("network", "gw"), "Type": "gateway"}]}
        ]
    )
    result = collector(None, prices, elbv2=elbv2, cloudwatch=cw).collect(WINDOW)
    rows = {(line.day.isoformat(), line.component): line for line in result.lines}
    assert set(rows) == {
        ("2026-12-01", "ALB hours"),
        ("2026-12-02", "ALB hours"),
        ("2026-12-01", "ALB capacity units"),
    }  # the gateway balancer is skipped; 12-02 has no capacity sample, so no line
    assert rows[("2026-12-01", "ALB hours")].quantity == Decimal("24.00")
    assert rows[("2026-12-01", "ALB hours")].amount_usd == Decimal("0.54")
    capacity = rows[("2026-12-01", "ALB capacity units")]
    assert (capacity.quantity, capacity.amount_usd) == (Decimal("20.0000"), Decimal("0.16"))
    assert all(line.resource_id == "web" for line in result.lines)
    assert "123456789012" not in result.model_dump_json()
    assert cw.calls[0][1]["Dimensions"] == [{"Name": "LoadBalancer", "Value": "app/web/abc"}]
    assert cw.calls[0][1]["Namespace"] == "AWS/ApplicationELB"


def test_a_balancer_created_mid_day_is_billed_from_then_and_nlb_has_its_namespace() -> None:
    prices = catalog(entry("elb_hour", "network", "hour", ("0", "0.0225")))
    elbv2 = FakeClient(
        describe_load_balancers=[{"LoadBalancers": [lb("network", "n", utc_day(2, 18))]}]
    )
    cw = lcu_cloudwatch({})
    result = collector(None, prices, elbv2=elbv2, cloudwatch=cw).collect(WINDOW)
    [line] = result.lines
    assert (line.day.isoformat(), line.quantity, line.component) == (
        "2026-12-02",
        Decimal("6.00"),
        "NLB hours",
    )
    assert cw.calls[0][1]["Namespace"] == "AWS/NetworkELB"


def test_a_load_balancer_with_no_price_is_unavailable_not_zero_and_the_tag_filter_applies() -> None:
    elbv2 = FakeClient(
        describe_load_balancers=[{"LoadBalancers": [lb("application")]}],
        describe_tags={"TagDescriptions": [{"Tags": [{"Key": "app", "Value": "other"}]}]},
    )
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    assert (
        collector(settings, catalog(), elbv2=elbv2, cloudwatch=lcu_cloudwatch({}))
        .collect(WINDOW)
        .lines
        == []
    )
    elbv2 = FakeClient(
        describe_load_balancers=[{"LoadBalancers": [lb("application")]}],
        describe_tags={"TagDescriptions": [{"Tags": [{"Key": "app", "Value": "semoss"}]}]},
    )
    result = collector(settings, catalog(), elbv2=elbv2, cloudwatch=lcu_cloudwatch({})).collect(
        WINDOW
    )
    assert result.lines and all(line.amount_usd is None for line in result.lines)
    assert any("No elb_hour price" in note for note in result.notes)


def test_a_nat_gateway_is_billed_for_hours_and_the_bytes_it_processed() -> None:
    prices = catalog(
        entry("nat_hour", "standard", "hour", ("0", "0.045")),
        entry("nat_gb", "standard", "gb", ("0", "0.045")),
    )
    gib = 1024**3

    def stats(**request: Any) -> dict[str, Any]:
        sent = {"BytesInFromSource": 3 * gib, "BytesInFromDestination": 1 * gib}
        return {"Datapoints": [{"Timestamp": utc_day(1), "Sum": sent[request["MetricName"]]}]}

    ec2 = FakeClient(
        describe_nat_gateways=[
            {
                "NatGateways": [
                    {
                        "NatGatewayId": "nat-1",
                        "State": "available",
                        "CreateTime": utc_day(1),
                        "Tags": [{"Key": "Name", "Value": "egress"}],
                    },
                    {"NatGatewayId": "nat-bad", "State": "failed", "CreateTime": utc_day(1)},
                    {
                        "NatGatewayId": "nat-old",
                        "State": "deleted",
                        "CreateTime": utc_day(1),
                        "DeleteTime": utc_day(1, 12),
                    },
                ]
            }
        ],
        describe_instances=[],
        describe_volumes=[],
    )
    result = collector(
        None, prices, ec2=ec2, cloudwatch=FakeClient(get_metric_statistics=stats)
    ).collect(WINDOW)
    nat = [line for line in result.lines if line.service == "nat"]
    rows = {(line.resource_id, line.day.isoformat(), line.component): line for line in nat}
    assert rows[("nat-1", "2026-12-01", "NAT gateway hours")].quantity == Decimal("24.00")
    assert rows[("nat-1", "2026-12-01", "NAT gateway hours")].resource_name == "egress"
    processed = rows[("nat-1", "2026-12-01", "NAT gateway data processed")]
    assert (processed.quantity, processed.amount_usd) == (Decimal("4.0000"), Decimal("0.18"))
    assert rows[("nat-old", "2026-12-01", "NAT gateway hours")].quantity == Decimal("12.00")
    assert ("nat-old", "2026-12-02", "NAT gateway hours") not in rows  # deleted: no more hours
    assert not any(line.resource_id == "nat-bad" for line in nat)  # a failed gateway is not billed


def test_efs_is_billed_by_storage_class_from_its_current_size() -> None:
    gib = 1024**3
    prices = catalog(
        entry("efs_storage", "general", "gb_month", ("0", "0.30")),
        entry("efs_storage", "ia", "gb_month", ("0", "0.025")),
        entry("efs_storage", "general-one-zone", "gb_month", ("0", "0.16")),
    )
    efs = FakeClient(
        describe_file_systems=[
            {
                "FileSystems": [
                    {
                        "FileSystemId": "fs-1",
                        "Name": "shared",
                        "CreationTime": utc_day(1),
                        "SizeInBytes": {
                            "Value": 100 * gib,
                            "ValueInStandard": 62 * gib,
                            "ValueInIA": 31 * gib,
                        },
                    },
                    {
                        "FileSystemId": "fs-z",
                        "CreationTime": utc_day(2),
                        "AvailabilityZoneName": "us-east-1a",
                        "SizeInBytes": {"Value": 31 * gib},
                    },
                ]
            }
        ]
    )
    result = collector(None, prices, efs=efs).collect(WINDOW)
    rows = {(line.resource_id, line.day.isoformat(), line.component): line for line in result.lines}
    standard = rows[("fs-1", "2026-12-01", "Standard storage")]
    assert (standard.quantity, standard.amount_usd) == (
        Decimal("62.0000"),
        Decimal("0.6"),
    )  # 62 x 0.30 / 31
    assert rows[("fs-1", "2026-12-01", "Infrequent Access storage")].amount_usd == Decimal("0.025")
    assert ("fs-z", "2026-12-01", "Standard storage") not in rows  # created on the 2nd
    one_zone = rows[("fs-z", "2026-12-02", "Standard storage")]
    assert one_zone.amount_usd == Decimal("0.16")  # the one-zone price, 31 x 0.16 / 31
    assert not any("Archive" in line.component for line in result.lines)  # none stored


def test_hours_on_a_day_follow_the_start_and_end_of_a_resource() -> None:
    from semoss_cost.aws_usage import _hours_on

    day = date(2026, 12, 2)
    assert _hours_on(day, None, None) == Decimal("24.00")
    assert _hours_on(day, utc_day(1), None) == Decimal("24.00")
    assert _hours_on(day, utc_day(2, 6), utc_day(2, 18)) == Decimal("12.00")
    assert _hours_on(day, utc_day(3), None) == Decimal(0)  # not created yet
    assert _hours_on(day, utc_day(1), utc_day(2)) == Decimal(0)  # deleted before the day
    assert _hours_on(day, "unknown", object()) == Decimal("24.00")


# --- Secrets Manager, KMS keys and CloudWatch Logs ---


def test_a_secret_is_one_line_a_day_from_its_creation_and_only_the_list_is_read() -> None:
    prices = catalog(entry("secret_month", "standard", "month", ("0", "0.40")))
    secrets = FakeClient(
        list_secrets=[
            {
                "SecretList": [
                    {"Name": "prod/db", "CreatedDate": utc_day(1)},
                    {"Name": "late", "CreatedDate": utc_day(2)},
                ]
            }
        ]
    )
    result = collector(None, prices, secretsmanager=secrets).collect(WINDOW)
    rows = {
        (line.resource_id, line.day.isoformat()): line
        for line in result.lines
        if line.service == "secret"
    }
    assert set(rows) == {
        ("prod/db", "2026-12-01"),
        ("prod/db", "2026-12-02"),
        ("late", "2026-12-02"),
    }
    assert rows[("prod/db", "2026-12-01")].amount_usd == Decimal("0.012903")  # 0.40 / 31 days
    assert [name for name, _ in secrets.calls] == []  # only the paginator is used, no value read


def test_a_secret_tag_limit_applies() -> None:
    prices = catalog(entry("secret_month", "standard", "month", ("0", "0.40")))
    secrets = FakeClient(
        list_secrets=[
            {
                "SecretList": [
                    {
                        "Name": "mine",
                        "CreatedDate": utc_day(1),
                        "Tags": [{"Key": "app", "Value": "semoss"}],
                    },
                    {"Name": "other", "CreatedDate": utc_day(1), "Tags": []},
                ]
            }
        ]
    )
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    result = collector(settings, prices, secretsmanager=secrets).collect(WINDOW)
    assert {line.resource_id for line in result.lines if line.service == "secret"} == {"mine"}


def test_kms_counts_only_customer_keys_that_are_not_waiting_for_deletion() -> None:
    prices = catalog(entry("kms_key_month", "customer", "month", ("0", "1.00")))
    metadata = {
        "k-mine": {"KeyManager": "CUSTOMER", "KeyState": "Enabled", "CreationDate": utc_day(1)},
        "k-off": {"KeyManager": "CUSTOMER", "KeyState": "Disabled", "CreationDate": utc_day(1)},
        "k-aws": {"KeyManager": "AWS", "KeyState": "Enabled", "CreationDate": utc_day(1)},
        "k-gone": {
            "KeyManager": "CUSTOMER",
            "KeyState": "PendingDeletion",
            "CreationDate": utc_day(1),
        },
    }
    kms = FakeClient(
        list_keys=[{"Keys": [{"KeyId": key} for key in metadata]}],
        describe_key=lambda KeyId: {"KeyMetadata": metadata[KeyId]},
    )
    result = collector(None, prices, kms=kms).collect(WINDOW)
    kms_lines = [line for line in result.lines if line.service == "kms"]
    assert {line.resource_id for line in kms_lines} == {"k-mine", "k-off"}
    assert {line.amount_usd for line in kms_lines} == {Decimal("0.032258")}  # 1.00 / 31 days
    assert all("arn:" not in line.model_dump_json() for line in kms_lines)


def test_kms_tag_limit_reads_each_keys_tags() -> None:
    prices = catalog(entry("kms_key_month", "customer", "month", ("0", "1.00")))
    meta = {"KeyManager": "CUSTOMER", "KeyState": "Enabled", "CreationDate": utc_day(1)}
    tags = {
        "a": [{"TagKey": "app", "TagValue": "semoss"}],
        "b": [{"TagKey": "app", "TagValue": "x"}],
    }
    kms = FakeClient(
        list_keys=[{"Keys": [{"KeyId": "a"}, {"KeyId": "b"}]}],
        describe_key={"KeyMetadata": meta},
        list_resource_tags=lambda KeyId: {"Tags": tags[KeyId]},
    )
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    result = collector(settings, prices, kms=kms).collect(WINDOW)
    assert {line.resource_id for line in result.lines if line.service == "kms"} == {"a"}


def log_group(name: str, stored_gib: int, **more: Any) -> dict[str, Any]:
    return {
        "logGroupName": name,
        "storedBytes": stored_gib * 1024**3,
        "creationTime": int(utc_day(1).timestamp() * 1000),
        **more,
    }


def test_log_groups_are_billed_for_ingestion_and_stored_size() -> None:
    gib = 1024**3
    prices = catalog(
        entry("logs_ingest", "standard", "gb", ("0", "0.50")),
        entry("logs_storage", "standard", "gb_month", ("0", "0.03")),
    )
    logs = FakeClient(
        describe_log_groups=[
            {
                "logGroups": [
                    log_group("/app/web", 31),
                    log_group("/archive", 10, logGroupClass="INFREQUENT_ACCESS"),
                ]
            }
        ]
    )
    cw = FakeClient(
        get_metric_statistics=lambda **request: {
            "Datapoints": [{"Timestamp": utc_day(1), "Sum": 4 * gib}]
        }
    )
    result = collector(None, prices, logs=logs, cloudwatch=cw).collect(WINDOW)
    rows = {
        (line.component, line.day.isoformat()): line
        for line in result.lines
        if line.service == "logs"
    }
    assert {line.resource_id for line in result.lines if line.service == "logs"} == {"/app/web"}
    ingestion = rows[("Log ingestion", "2026-12-01")]
    assert (ingestion.quantity, ingestion.amount_usd) == (Decimal("4.0000"), Decimal("2.0"))
    assert ("Log ingestion", "2026-12-02") not in rows  # no sample that day
    storage = rows[("Log storage", "2026-12-02")]
    assert (storage.quantity, storage.amount_usd) == (
        Decimal("31.0000"),
        Decimal("0.03"),
    )  # 31 x 0.03 / 31


def test_only_the_largest_log_groups_are_read_and_the_note_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import semoss_cost.aws_usage as usage

    monkeypatch.setattr(usage, "MAX_LOG_GROUPS", 2)
    logs = FakeClient(
        describe_log_groups=[
            {"logGroups": [log_group("/small", 1), log_group("/big", 50), log_group("/mid", 9)]}
        ]
    )
    prices = catalog(entry("logs_storage", "standard", "gb_month", ("0", "0.03")))
    result = collector(
        None, prices, logs=logs, cloudwatch=FakeClient(get_metric_statistics={"Datapoints": []})
    ).collect(WINDOW)
    assert {line.resource_id for line in result.lines if line.service == "logs"} == {"/big", "/mid"}
    assert any(
        "3 log groups found; only the 2 with the most stored data" in n for n in result.notes
    )


def test_a_log_group_tag_limit_applies() -> None:
    logs = FakeClient(
        describe_log_groups=[{"logGroups": [log_group("/yes", 1), log_group("/no", 1)]}],
        list_tags_log_group=lambda logGroupName: {
            "tags": {"app": "semoss"} if logGroupName == "/yes" else {}
        },
    )
    prices = catalog(entry("logs_storage", "standard", "gb_month", ("0", "0.03")))
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    result = collector(
        settings, prices, logs=logs, cloudwatch=FakeClient(get_metric_statistics={"Datapoints": []})
    ).collect(WINDOW)
    assert {line.resource_id for line in result.lines if line.service == "logs"} == {"/yes"}


# --- OpenSearch, ElastiCache and Redshift ---


def os_domain(name: str, **config: Any) -> dict[str, Any]:
    return {
        "DomainName": name,
        "ARN": f"arn:aws:es:{REGION}:123456789012:domain/{name}",
        "ClusterConfig": {"InstanceType": "r6g.large.search", "InstanceCount": 3, **config},
        "EBSOptions": {"EBSEnabled": True, "VolumeType": "gp3", "VolumeSize": 100},
    }


def test_an_opensearch_domain_is_priced_by_node_group_and_ebs_volume() -> None:
    prices = catalog(
        entry("os_instance", "r6g.large.search", "hour", ("0", "0.20")),
        entry("os_instance", "m5.large.search", "hour", ("0", "0.10")),
        entry("os_instance", "ultrawarm1.medium.search", "hour", ("0", "0.30")),
        entry("os_volume", "gp3", "gb_month", ("0", "0.31")),
    )
    domain = os_domain(
        "search",
        DedicatedMasterEnabled=True,
        DedicatedMasterType="m5.large.search",
        DedicatedMasterCount=3,
        WarmEnabled=True,
        WarmType="ultrawarm1.medium.search",
        WarmCount=2,
    )
    gone = os_domain("old")
    gone["Deleted"] = True
    client = FakeClient(
        list_domain_names={"DomainNames": [{"DomainName": "search"}, {"DomainName": "old"}]},
        describe_domains={"DomainStatusList": [domain, gone]},
    )
    result = collector(None, prices, opensearch=client).collect(WINDOW)
    lines = [line for line in result.lines if line.service == "opensearch"]
    day_one = {line.component: line for line in lines if line.day == date(2026, 12, 1)}
    assert set(day_one) == {
        "Data nodes r6g.large.search",
        "Dedicated master nodes m5.large.search",
        "UltraWarm nodes ultrawarm1.medium.search",
        "EBS storage gp3",
    }
    assert day_one["Data nodes r6g.large.search"].amount_usd == Decimal("14.4")  # 3 x 24 x 0.20
    assert day_one["Dedicated master nodes m5.large.search"].amount_usd == Decimal("7.2")
    assert day_one["UltraWarm nodes ultrawarm1.medium.search"].amount_usd == Decimal("14.4")
    storage = day_one["EBS storage gp3"]
    assert storage.quantity == Decimal(300)  # 100 GB on each of 3 data nodes
    assert storage.amount_usd == Decimal("3.0")  # 300 x 0.31 / 31
    assert {line.resource_id for line in lines} == {"search"}
    assert len(lines) == 8  # four lines on each of two days
    assert all("arn:" not in line.model_dump_json() for line in lines)


def test_opensearch_describes_domains_five_at_a_time_and_honours_the_tag() -> None:
    names = [f"d{n}" for n in range(7)]
    described: list[list[str]] = []

    def describe(DomainNames: list[str]) -> dict[str, Any]:
        described.append(DomainNames)
        return {"DomainStatusList": [os_domain(name) for name in DomainNames]}

    client = FakeClient(
        list_domain_names={"DomainNames": [{"DomainName": n} for n in names]},
        describe_domains=describe,
        list_tags=lambda ARN: {
            "TagList": [{"Key": "app", "Value": "semoss"}] if ARN.endswith("/d3") else []
        },
    )
    prices = catalog(entry("os_instance", "r6g.large.search", "hour", ("0", "0.20")))
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    result = collector(settings, prices, opensearch=client).collect(WINDOW)
    assert [len(chunk) for chunk in described] == [5, 2]
    assert {line.resource_id for line in result.lines if line.service == "opensearch"} == {"d3"}


def test_an_opensearch_node_type_without_a_price_is_left_unpriced_with_a_note() -> None:
    client = FakeClient(
        list_domain_names={"DomainNames": [{"DomainName": "search"}]},
        describe_domains={"DomainStatusList": [os_domain("search")]},
    )
    result = collector(None, catalog(), opensearch=client).collect(WINDOW)
    lines = [line for line in result.lines if line.service == "opensearch"]
    assert lines and all(line.amount_usd is None for line in lines)
    assert any("os_instance price for r6g.large.search" in note for note in result.notes)


def cache_cluster(identifier: str, nodes: int = 2, **more: Any) -> dict[str, Any]:
    return {
        "CacheClusterId": identifier,
        "ARN": f"arn:aws:elasticache:{REGION}:123456789012:cluster:{identifier}",
        "Engine": "Redis",
        "CacheNodeType": "cache.r6g.large",
        "NumCacheNodes": nodes,
        "CacheClusterCreateTime": utc_day(2, 12),
        **more,
    }


def test_elasticache_nodes_are_billed_from_the_creation_time() -> None:
    prices = catalog(entry("cache_node", "cache.r6g.large|redis", "hour", ("0", "0.10")))
    client = FakeClient(describe_cache_clusters=[{"CacheClusters": [cache_cluster("cache-1")]}])
    result = collector(None, prices, elasticache=client).collect(WINDOW)
    [line] = [line for line in result.lines if line.service == "elasticache"]
    assert line.day == date(2026, 12, 2)  # nothing before it existed
    assert line.quantity == Decimal("24.00")  # 2 nodes x 12 hours
    assert line.amount_usd == Decimal("2.4")
    assert line.resource_id == "cache-1" and "arn:" not in line.model_dump_json()


def test_serverless_cache_uses_consumed_ecpus_and_average_stored_size() -> None:
    gib = 1024**3
    prices = catalog(
        entry("cache_ecpu", "valkey", "ecpu", ("0", "0.0000000034")),
        entry("cache_gb_hour", "valkey", "gb_hour", ("0", "0.084")),
    )

    def statistics(**request: Any) -> dict[str, Any]:
        assert request["Dimensions"] == [{"Name": "clusterId", "Value": "sess"}]
        if request["MetricName"] == "ElastiCacheProcessingUnits":
            return {"Datapoints": [{"Timestamp": utc_day(1), "Sum": 2_000_000_000.0}]}
        assert request["Statistics"] == ["Average"]
        return {"Datapoints": [{"Timestamp": utc_day(2), "Average": 2.0 * gib}]}

    client = FakeClient(
        describe_serverless_caches=[
            {
                "ServerlessCaches": [
                    {
                        "ServerlessCacheName": "sess",
                        "Engine": "valkey",
                        "ARN": f"arn:aws:elasticache:{REGION}:123456789012:serverlesscache:sess",
                    }
                ]
            }
        ]
    )
    result = collector(
        None, prices, elasticache=client, cloudwatch=FakeClient(get_metric_statistics=statistics)
    ).collect(WINDOW)
    lines = {line.component: line for line in result.lines if line.service == "elasticache"}
    processing = lines["Serverless processing valkey"]
    assert (processing.day, processing.amount_usd) == (date(2026, 12, 1), Decimal("6.8"))
    data = lines["Serverless data valkey"]
    assert (data.day, data.quantity) == (date(2026, 12, 2), Decimal("48.0000"))  # 2 GiB x 24
    assert data.amount_usd == Decimal("4.032")


def test_elasticache_tag_limit_reads_each_resources_tags() -> None:
    prices = catalog(entry("cache_node", "cache.r6g.large|redis", "hour", ("0", "0.10")))
    client = FakeClient(
        describe_cache_clusters=[{"CacheClusters": [cache_cluster("yes"), cache_cluster("no")]}],
        list_tags_for_resource=lambda ResourceName: {
            "TagList": [{"Key": "app", "Value": "semoss"}] if ResourceName.endswith(":yes") else []
        },
    )
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    result = collector(settings, prices, elasticache=client).collect(WINDOW)
    assert {line.resource_id for line in result.lines if line.service == "elasticache"} == {"yes"}


def test_redshift_counts_node_hours_only_while_the_cluster_reports_running() -> None:
    prices = catalog(entry("redshift_node", "ra3.xlplus", "hour", ("0", "1.086")))
    client = FakeClient(
        describe_clusters=[
            {
                "Clusters": [
                    {
                        "ClusterIdentifier": "warehouse",
                        "NodeType": "ra3.xlplus",
                        "NumberOfNodes": 2,
                        "Tags": [{"Key": "app", "Value": "semoss"}],
                    },
                    {
                        "ClusterIdentifier": "other",
                        "NodeType": "ra3.xlplus",
                        "NumberOfNodes": 1,
                        "Tags": [],
                    },
                ]
            }
        ]
    )
    cw = cloudwatch(warehouse=hourly(utc_day(1), 10))
    result = collector(None, prices, redshift=client, cloudwatch=cw).collect(WINDOW)
    lines = [line for line in result.lines if line.service == "redshift"]
    warehouse = [line for line in lines if line.resource_id == "warehouse"]
    assert [(line.day, line.quantity) for line in warehouse] == [(date(2026, 12, 1), Decimal(20))]
    assert warehouse[0].amount_usd == Decimal("21.72")  # 2 nodes x 10 hours x 1.086
    assert {line.resource_id for line in lines} == {"warehouse"}  # "other" has no samples
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    both = cloudwatch(warehouse=hourly(utc_day(1), 1), other=hourly(utc_day(1), 1))
    tagged = collector(settings, prices, redshift=client, cloudwatch=both).collect(WINDOW)
    assert {line.resource_id for line in tagged.lines if line.service == "redshift"} == {
        "warehouse"
    }


def test_the_new_service_notes_appear_only_for_services_with_lines() -> None:
    joined = " ".join(service_notes(["opensearch", "elasticache", "redshift"]))
    assert "OpenSearch domains" in joined and "ElastiCache nodes" in joined
    assert "Redshift is priced" in joined
    assert not service_notes(["rds"])


# --- Aurora ---


def aurora_instance(identifier: str, klass: str, **more: Any) -> dict[str, Any]:
    return {
        "DBInstanceIdentifier": identifier,
        "DBInstanceArn": f"arn:aws:rds:{REGION}:123456789012:db:{identifier}",
        "DBInstanceClass": klass,
        "Engine": "aurora-postgresql",
        "MultiAZ": False,
        "StorageType": "aurora",
        "AllocatedStorage": 1,
        "InstanceCreateTime": utc(2026, 1, 1),
        **more,
    }


def acu_samples(day: int, hours: int, acus: float) -> list[dict[str, Any]]:
    return [{"Timestamp": utc(2026, 12, day, hour), "Average": acus} for hour in range(hours)]


def test_aurora_serverless_v2_is_priced_from_each_hours_average_capacity() -> None:
    rds = FakeClient(
        describe_db_instances=[{"DBInstances": [aurora_instance("sv2", "db.serverless")]}]
    )
    cw = cloudwatch(**{"sv2:ServerlessDatabaseCapacity": acu_samples(1, 24, 2.0)})
    prices = catalog(entry("aurora_acu", "aurora-postgresql|standard", "acu_hour", ("0", "0.14")))
    result = collector(None, prices, rds=rds, cloudwatch=cw).collect(WINDOW)
    lines = [line for line in result.lines if line.service == "rds"]
    [line] = lines  # December 2 has no samples; capacity is the only line (no 1 GB storage)
    assert line.component == "Aurora Serverless v2 aurora-postgresql (standard)"
    assert (line.day, line.quantity, line.unit) == (
        date(2026, 12, 1),
        Decimal("48.0000"),
        "ACU-hours",
    )
    assert line.amount_usd == Decimal("6.72")  # 48 ACU-hours x 0.14
    assert any("Aurora Serverless v2 capacity is each hour" in note for note in result.notes)


def test_an_io_optimized_aurora_cluster_uses_the_io_optimized_prices() -> None:
    rds = FakeClient(
        describe_db_instances=[
            {
                "DBInstances": [
                    aurora_instance("a-1", "db.r6g.large", StorageType="aurora-iopt1"),
                    aurora_instance("a-2", "db.serverless", StorageType="aurora-iopt1"),
                ]
            }
        ]
    )
    cw = cloudwatch(
        **{
            "a-1": hourly(utc(2026, 12, 1), 10),
            "a-2:ServerlessDatabaseCapacity": acu_samples(1, 1, 4.0),
        }
    )
    prices = catalog(
        entry(
            "rds", "db.r6g.large|aurora-postgresql|single-az|io-optimized", "hour", ("0", "0.40")
        ),
        entry("rds", "db.r6g.large|aurora-postgresql|single-az", "hour", ("0", "0.30")),
        entry("aurora_acu", "aurora-postgresql|io-optimized", "acu_hour", ("0", "0.19")),
    )
    result = collector(None, prices, rds=rds, cloudwatch=cw).collect(WINDOW)
    amounts = {line.resource_id: line.amount_usd for line in result.lines}
    assert amounts == {"a-1": Decimal("4.0"), "a-2": Decimal("0.76")}  # 10 x 0.40 and 4 x 0.19


def test_aurora_storage_is_the_cluster_volume_used_size_and_honours_the_tag() -> None:
    gib = 1024**3
    clusters = [
        {
            "DBClusterIdentifier": "mine",
            "Engine": "aurora-postgresql",
            "StorageType": "aurora",
            "TagList": [{"Key": "app", "Value": "semoss"}],
        },
        {"DBClusterIdentifier": "theirs", "Engine": "aurora-mysql", "TagList": []},
        {"DBClusterIdentifier": "plain", "Engine": "postgres", "TagList": []},
    ]
    rds = FakeClient(
        describe_db_instances=[{"DBInstances": []}], describe_db_clusters=[{"DBClusters": clusters}]
    )
    sample = [{"Timestamp": utc(2026, 12, 1), "Average": 62.0 * gib}]
    cw = cloudwatch(
        **{
            "mine:VolumeBytesUsed": sample,
            "theirs:VolumeBytesUsed": sample,
            "plain:VolumeBytesUsed": sample,
        }
    )
    prices = catalog(entry("aurora_storage", "standard", "gb_month", ("0", "0.13")))
    everything = collector(None, prices, rds=rds, cloudwatch=cw).collect(WINDOW)
    assert {line.resource_id for line in everything.lines} == {"mine", "theirs"}  # not "postgres"
    settings = AwsSettings(enabled=True, regions=[REGION], tag=("app", "semoss"))
    tagged = collector(settings, prices, rds=rds, cloudwatch=cw).collect(WINDOW)
    [line] = tagged.lines
    assert (line.resource_id, line.quantity, line.unit) == ("mine", Decimal("62.0000"), "GB")
    assert line.amount_usd == Decimal("0.26")  # 62 GB x 0.13 / 31 days


def test_an_aurora_instance_no_longer_adds_a_one_gigabyte_storage_line() -> None:
    rds = FakeClient(
        describe_db_instances=[{"DBInstances": [aurora_instance("a-1", "db.r6g.large")]}]
    )
    cw = cloudwatch(**{"a-1": hourly(utc(2026, 12, 1), 2)})
    prices = catalog(
        entry("rds", "db.r6g.large|aurora-postgresql|single-az", "hour", ("0", "0.30"))
    )
    result = collector(None, prices, rds=rds, cloudwatch=cw).collect(WINDOW)
    assert [line.component for line in result.lines] == ["db.r6g.large aurora-postgresql single-az"]
