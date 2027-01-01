import ssl
from pathlib import Path
from typing import Any

import httpx
import pytest
from aws_fakes import REGION, FakeClient, FakeSession
from fastapi.testclient import TestClient
from test_platform_api import ORIGIN, login
from test_platform_aws import WINDOW, app_with, aws_session, enabled

from semoss_cost.aws_partition import detect_partition
from semoss_cost.aws_usage import AwsSettings
from semoss_cost.failures import (
    credentials_unusable,
    plain_failure,
    unreadable,
)

ACCOUNT = "123456789012"


class AwsError(Exception):
    """What botocore raises for an error response, without the library."""

    def __init__(self, code: str) -> None:
        super().__init__(f"An error occurred ({code}) when calling X: secret detail {ACCOUNT}")
        self.response = {"Error": {"Code": code, "Message": f"secret detail {ACCOUNT}"}}


def named(name: str) -> Exception:
    return type(name, (Exception,), {})("secret detail " + ACCOUNT)


@pytest.mark.parametrize(
    ("exc", "text", "refused", "unread"),
    [
        (AwsError("InvalidClientTokenId"), "rejected the credentials", True, True),
        (AwsError("UnrecognizedClientException"), "rejected the credentials", True, True),
        (AwsError("ExpiredToken"), "rejected the credentials", True, True),
        (named("NoCredentialsError"), "no usable AWS credentials", True, True),
        (named("ProfileNotFound"), "profile named in the environment was not found", True, True),
        (named("EndpointConnectionError"), "AWS could not be reached", False, True),
        (AwsError("AccessDenied"), "not allowed to make this call", False, False),
        (AwsError("ThrottlingException"), "limiting the number of calls", False, False),
        (AwsError("ValidationError"), "AWS answered ValidationError", False, False),
        (httpx.ConnectTimeout("slow"), "timed out", False, True),
        (httpx.ConnectError("refused"), "refused or the host could not be reached", False, True),
        (ssl.SSLCertVerificationError("CERTIFICATE_VERIFY_FAILED"), "not trusted", False, True),
        (FileNotFoundError(2, "no", "/x"), "file was not found", False, True),
        (PermissionError(13, "no", "/x"), "permission denied", False, True),
        (RuntimeError("boom"), "the call failed", False, True),
    ],
)
def test_failures_are_described_in_plain_words_without_class_names_or_details(
    exc: Exception, text: str, refused: bool, unread: bool
) -> None:
    said = plain_failure(exc)
    assert text in said
    assert ACCOUNT not in said and type(exc).__name__ not in said and "secret" not in said
    assert credentials_unusable(exc) is refused
    assert unreadable(exc) is unread


class Rejected(AwsError):
    def __init__(self) -> None:
        super().__init__("InvalidClientTokenId")


class Switch:
    """A session that works until it is switched to refusing every call."""

    def __init__(self, working: FakeSession) -> None:
        self.working = working
        self.broken = False

    def client(self, service: str, region_name: str | None = None) -> Any:
        if self.broken:
            raise Rejected()
        return self.working.client(service, region_name)


def test_refused_credentials_make_the_sync_incomplete_and_keep_what_was_stored(
    tmp_path: Path,
) -> None:
    session = Switch(aws_session())
    app = app_with(tmp_path, aws=enabled(tmp_path), session=session)  # type: ignore[arg-type]
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        first = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()
        assert (first["complete"], first["lines"], first["not_reached"]) == (True, 1, [])
        before = client.post("/platform/aws/estimates", json=WINDOW, headers=admin).json()
        assert before["totals"] == {"ec2": {"known_usd": "6.000000", "unpriced_lines": 0}}

        session.broken = True
        second = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()
        assert second["complete"] is False and second["lines"] == 0
        assert f"EC2 and EBS in {REGION}" in second["not_reached"]
        lead = second["notes"][0]
        assert lead.startswith("Nothing was read for ") and "rejected the credentials" in lead
        assert "check --online" in lead
        assert not any("was not estimated" in note for note in second["notes"])
        assert ACCOUNT not in " ".join(second["notes"])
        # the earlier estimate is still there: a refused sync must not wipe it
        after = client.post("/platform/aws/estimates", json=WINDOW, headers=admin).json()
        assert after["totals"] == before["totals"]

        session.broken = False
        again = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()
        assert (again["complete"], again["lines"]) == (True, 1)


def test_an_unreachable_aws_points_at_the_network_not_the_credentials(tmp_path: Path) -> None:
    class Unreachable(Switch):
        def client(self, service: str, region_name: str | None = None) -> Any:
            if self.broken:
                raise named("EndpointConnectionError")
            return self.working.client(service, region_name)

    session = Unreachable(aws_session())
    app = app_with(tmp_path, aws=enabled(tmp_path), session=session)  # type: ignore[arg-type]
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        first = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()
        # every step that was read says how many lines it found, 0 included
        counts = [item["lines"] for item in first["steps"] if item["state"] == "read"]
        assert sum(counts) == 1 and 0 in counts and all(isinstance(n, int) for n in counts)
        session.broken = True
        second = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()
        lead = second["notes"][0]
        assert lead.startswith("Nothing was read for ") and "could not be reached" in lead
        assert "outbound HTTPS" in lead and "credentials and regions" not in lead
        assert all(
            item["state"] == "unreachable" and "lines" not in item for item in second["steps"]
        )


def test_one_service_denied_is_still_a_note_not_an_incomplete_sync(tmp_path: Path) -> None:
    session = aws_session()
    session.clients["rds"] = AwsError("AccessDenied")  # type: ignore[assignment]
    app = app_with(tmp_path, aws=enabled(tmp_path), session=session)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        done = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()
        assert done["complete"] is True and done["not_reached"] == []


def conflict(tmp_path: Path, settings: AwsSettings, session: Any) -> str:
    with TestClient(app_with(tmp_path, aws=settings, session=session), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        refused = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin)
        assert refused.status_code == 409
        return str(refused.json()["detail"])


def caller(arn: str) -> FakeSession:
    return FakeSession(sts=FakeClient(get_caller_identity={"Account": ACCOUNT, "Arn": arn}))


def test_the_missing_catalog_message_fits_the_partition_and_the_settings(tmp_path: Path) -> None:
    gov = AwsSettings(enabled=True, regions=["us-gov-west-1"], price_api=True)
    (tmp_path / "a").mkdir()
    said = conflict(tmp_path / "a", gov, caller(f"arn:aws-us-gov:iam::{ACCOUNT}:role/x"))
    assert "not served in aws-us-gov" in said and "SEMOSS_COST_AWS_PRICE_FILE" in said
    assert "enable" not in said.lower()

    (tmp_path / "b").mkdir()
    bare = AwsSettings(enabled=True, regions=[REGION])
    said = conflict(tmp_path / "b", bare, caller(f"arn:aws:iam::{ACCOUNT}:role/x"))
    assert "turn on the Price List API with SEMOSS_COST_AWS_PRICE_API=true" in said

    (tmp_path / "c").mkdir()
    api = AwsSettings(enabled=True, regions=[REGION], price_api=True)
    session = caller(f"arn:aws:iam::{ACCOUNT}:role/x")
    session.clients["pricing"] = RuntimeError("no route")  # type: ignore[assignment]
    said = conflict(tmp_path / "c", api, session)
    assert "was tried and gave no prices" in said and "the call failed" in said
    assert "RuntimeError" not in said


class TwoPartitions:
    """STS that accepts credentials from one partition only."""

    def __init__(self, accepts: str, error: Exception | None = None) -> None:
        self.accepts = accepts
        self.error = error
        self.regions: list[str | None] = []

    def client(self, service: str, region_name: str | None = None) -> Any:
        self.regions.append(region_name)
        gov = bool(region_name and region_name.startswith("us-gov"))
        accepted = self.accepts != "none" and gov == (self.accepts == "aws-us-gov")
        outer = self

        class Sts:
            def get_caller_identity(self) -> dict[str, str]:
                if outer.error is not None:
                    raise outer.error
                if not accepted:
                    raise AwsError("InvalidClientTokenId")
                return {"Arn": f"arn:{outer.accepts}:iam::{ACCOUNT}:role/x"}

        return Sts()


def test_credentials_from_the_other_partition_are_named_as_such() -> None:
    session = TwoPartitions("aws")
    info = detect_partition(["us-gov-west-1"], session)
    assert (info.partition, info.decided_by) == ("aws", "credentials")
    assert any(
        "credentials are in aws but the configured regions are in aws-us-gov" in n
        for n in info.notes
    )
    assert session.regions == ["us-gov-west-1", "us-east-1"]
    info = detect_partition(["us-east-1"], TwoPartitions("aws-us-gov"))
    assert info.partition == "aws-us-gov"
    assert any("are in aws-us-gov but the configured regions are in aws" in n for n in info.notes)
    assert ACCOUNT not in " ".join(info.notes)


def test_rejected_everywhere_or_unreachable_falls_back_without_probing_or_class_names() -> None:
    nowhere = TwoPartitions("none")
    info = detect_partition(["us-east-1"], nowhere)
    assert info.decided_by == "regions"
    [note] = info.notes
    assert "rejected the credentials" in note and "AwsError" not in note
    assert nowhere.regions == ["us-east-1", "us-gov-west-1"]
    down = TwoPartitions("aws", error=named("EndpointConnectionError"))
    info = detect_partition(["us-east-1"], down)
    assert "AWS could not be reached" in info.notes[0]
    assert down.regions == ["us-east-1"]  # not a rejection, so no second partition is tried
    assert detect_partition(["us-east-1"], TwoPartitions("aws")).notes == []


class RejectedExceptSts(TwoPartitions):
    """Credentials valid in one partition only; every other service call is refused."""

    def client(self, service: str, region_name: str | None = None) -> Any:
        if service != "sts":
            raise Rejected()
        return super().client(service, region_name)


def test_a_refused_sync_says_when_the_credentials_belong_to_the_other_partition(
    tmp_path: Path,
) -> None:
    settings = enabled(tmp_path).model_copy(update={"regions": ["us-gov-west-1"]})
    session = RejectedExceptSts("aws")
    app = app_with(tmp_path, aws=settings, session=session)  # type: ignore[arg-type]
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        body = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()
        assert body["complete"] is False
        lead, partition = body["notes"][:2]
        assert lead.startswith("Nothing was read for ")
        assert "credentials are in aws but the configured regions are in aws-us-gov" in partition
        assert ACCOUNT not in " ".join(body["notes"])
        # and the setup page says it in the fix, not only the generic "other partition" guess
        rows = client.get("/platform/setup", headers=admin).json()["rows"]
        refused = next(row for row in rows if row["id"] == "aws-ec2-and-ebs")
        assert refused["state"] == "action"
        assert "credentials are in aws but the configured regions are in aws-us-gov" in " ".join(
            refused["fix"]
        )
