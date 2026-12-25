from pathlib import Path
from typing import Any

import pytest
from aws_fakes import FakeClient, FakeSession
from fastapi.testclient import TestClient
from test_platform_api import ORIGIN, login
from test_platform_aws import app_with, enabled

from semoss_cost.aws_partition import (
    detect_partition,
    partition_for_region,
    partition_from_arn,
)

ACCOUNT = "123456789012"


def caller(arn: str) -> FakeSession:
    return FakeSession(
        sts=FakeClient(get_caller_identity={"Account": ACCOUNT, "Arn": arn, "UserId": "AIDA"})
    )


@pytest.mark.parametrize(
    ("region", "partition"),
    [
        ("us-east-1", "aws"),
        ("eu-west-2", "aws"),
        ("us-gov-west-1", "aws-us-gov"),
        ("us-gov-east-1", "aws-us-gov"),
        ("cn-north-1", "aws-cn"),
        ("us-iso-east-1", "aws-iso"),
        ("us-isob-east-1", "aws-iso-b"),
        ("us-isof-south-1", "aws-iso-f"),
        ("eu-isoe-west-1", "aws-iso-e"),
        ("eusc-de-east-1", "aws-eusc"),
    ],
)
def test_the_partition_follows_the_region_name(region: str, partition: str) -> None:
    assert partition_for_region(region) == partition


def test_the_partition_is_read_from_an_arn_and_nothing_else_is_kept() -> None:
    assert partition_from_arn(f"arn:aws-us-gov:iam::{ACCOUNT}:role/x") == "aws-us-gov"
    assert partition_from_arn(f"arn:aws:sts::{ACCOUNT}:assumed-role/x/y") == "aws"
    assert partition_from_arn("arn:made-up:iam::1:role/x") is None
    assert partition_from_arn("not an arn") is None
    assert partition_from_arn("arn:aws") is None


def paths(info: Any) -> dict[str, str]:
    return {path.id: path.reachable for path in info.paths}


def test_commercial_credentials_open_every_billing_path() -> None:
    info = detect_partition(["us-east-1"], caller(f"arn:aws:iam::{ACCOUNT}:role/semoss"))
    assert (info.partition, info.decided_by, info.notes) == ("aws", "credentials", [])
    assert paths(info) == {
        "estimates": "yes",
        "price_list_api": "yes",
        "cost_explorer": "yes",
        "cost_and_usage_report": "yes",
    }


def test_government_credentials_cannot_reach_prices_or_cost_explorer() -> None:
    info = detect_partition(["us-gov-west-1"], caller(f"arn:aws-us-gov:iam::{ACCOUNT}:role/semoss"))
    assert (info.partition, info.decided_by) == ("aws-us-gov", "credentials")
    assert paths(info) == {
        "estimates": "yes",
        "price_list_api": "no",
        "cost_explorer": "no",
        "cost_and_usage_report": "yes",
    }
    by_id = {path.id: path for path in info.paths}
    assert "linked commercial account" in by_id["cost_explorer"].detail
    assert "price file" in by_id["price_list_api"].detail
    assert info.label == "US government partition (aws-us-gov)"


def test_an_unconfirmed_check_falls_back_to_the_regions_and_says_so() -> None:
    failing = FakeSession(sts=RuntimeError("no network"))
    info = detect_partition(["us-gov-west-1"], failing)
    assert (info.partition, info.decided_by) == ("aws-us-gov", "regions")
    assert any("Could not confirm" in note and "the call failed" in note for note in info.notes)
    assert not any("RuntimeError" in note for note in info.notes)
    silent = detect_partition(["us-east-1"], FakeSession())
    assert silent.decided_by == "regions"
    assert any("did not name a partition" in note for note in silent.notes)
    assert detect_partition(["us-east-1"], None).notes == []


def test_a_mismatch_between_credentials_and_regions_is_reported() -> None:
    info = detect_partition(["us-gov-west-1"], caller(f"arn:aws:iam::{ACCOUNT}:role/x"))
    assert info.partition == "aws"
    assert any("aws-us-gov" in note and "refused" in note for note in info.notes)


def test_regions_from_two_partitions_are_flagged() -> None:
    info = detect_partition(["us-east-1", "us-gov-west-1"], None)
    assert any("different partitions" in note for note in info.notes)


def test_other_partitions_are_listed_as_unverified() -> None:
    info = detect_partition(["cn-north-1"], None)
    assert info.partition == "aws-cn"
    assert paths(info)["cost_explorer"] == "unknown"
    assert detect_partition([], None).partition == "aws"


def test_nothing_identifying_ever_leaves_the_detector() -> None:
    info = detect_partition(["us-gov-west-1"], caller(f"arn:aws-us-gov:iam::{ACCOUNT}:role/semoss"))
    text = info.model_dump_json()
    assert ACCOUNT not in text and "role/semoss" not in text


def test_status_reports_the_partition_without_the_account(tmp_path: Path) -> None:
    session = caller(f"arn:aws-us-gov:iam::{ACCOUNT}:role/semoss")
    app = app_with(tmp_path, aws=enabled(tmp_path), session=session)
    with TestClient(app, base_url=ORIGIN) as client:
        login(client, "alice")
        response = client.get("/platform/aws/status")
        body = response.json()
        assert body["partition"]["partition"] == "aws-us-gov"
        assert ACCOUNT not in response.text and "role/semoss" not in response.text
        client.get("/platform/aws/status")
        assert [name for name, _ in session.requested].count("sts") == 1


def test_a_failed_check_is_retried_on_the_next_status_read(tmp_path: Path) -> None:
    session = FakeSession(sts=RuntimeError("down"))
    app = app_with(tmp_path, aws=enabled(tmp_path), session=session)
    with TestClient(app, base_url=ORIGIN) as client:
        login(client, "alice")
        for _ in range(2):
            assert client.get("/platform/aws/status").json()["partition"]["decided_by"] == "regions"
        assert [name for name, _ in session.requested].count("sts") == 2


def test_a_sync_skips_the_price_api_where_it_cannot_work(tmp_path: Path) -> None:
    session = caller(f"arn:aws-us-gov:iam::{ACCOUNT}:role/semoss")
    app = app_with(tmp_path, aws=enabled(tmp_path, price_api=True), session=session)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        window = {"start": "2026-12-01", "end": "2026-12-02"}
        result = client.post("/platform/aws/sync", json={"window": window}, headers=admin).json()
        assert any(
            "Price List API skipped" in note and "aws-us-gov" in note for note in result["notes"]
        )
        # the fallback it names is the catalog that is stored, not a file that may not exist
        skipped = next(note for note in result["notes"] if "Price List API skipped" in note)
        assert skipped.endswith("Using the price catalog already stored.")
        assert "price file" not in skipped
        assert ("pricing", "us-east-1") not in session.requested
