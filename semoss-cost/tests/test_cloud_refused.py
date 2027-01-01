"""A sync whose credentials are refused, or whose cloud cannot be reached, is not a result.

It must say it is incomplete, say why in words, and keep what an earlier sync stored. A service
that only denies one call stays a note on an otherwise complete sync. The AWS version of this is
in test_failures.py.
"""

from pathlib import Path
from typing import Any

import httpx
import pytest
from azure_fakes import SUB, rid
from azure_fakes import estate as azure_estate
from fastapi.testclient import TestClient
from gcp_fakes import PROJECT
from gcp_fakes import project as gcp_project
from test_azure_usage import VM_KIND, cpu
from test_azure_usage import collect as azure_collect
from test_azure_usage import vm as azure_vm
from test_gcp_usage import bucket as gcp_bucket
from test_gcp_usage import collect as gcp_collect
from test_gcp_usage import disk as gcp_disk
from test_gcp_usage import instance as gcp_instance
from test_gcp_usage import up as gcp_up
from test_platform_api import ORIGIN, login
from test_platform_aws import WINDOW
from test_platform_azure import azure_app, fleet
from test_platform_gcp import estate as gcp_estate
from test_platform_gcp import gcp_app

from semoss_cost.azure_usage import ArmError
from semoss_cost.azure_usage import refused_or_unreachable as azure_refused
from semoss_cost.azure_usage import why_unread as azure_why
from semoss_cost.gcp_api import COMPUTE_HOST, GcpApiError
from semoss_cost.gcp_usage import refused_or_unreachable as gcp_refused
from semoss_cost.gcp_usage import why_unread as gcp_why


class ClientAuthenticationError(Exception):
    """Named like azure-identity's, which is matched by name because the extra is optional."""


class CredentialUnavailableError(Exception):
    pass


class ServiceRequestError(Exception):
    pass


class Switch:
    """Delegates to a fake cloud until told to fail every call."""

    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.error: Exception | None = None

    def get(self, *args: Any, **kwargs: Any) -> Any:
        if self.error is not None:
            raise self.error
        return self.inner.get(*args, **kwargs)


AZURE_CASES = [
    (ArmError(401, "InvalidAuthenticationToken"), "rejected the credentials"),
    (ClientAuthenticationError("AADSTS7000215 secret detail"), "would not give this add-on"),
    (CredentialUnavailableError("tenant 11111111 secret detail"), "no usable Azure credentials"),
    (ServiceRequestError("secret detail"), "sign-in could not be reached"),
    (httpx.ConnectError("secret detail"), "could not be reached"),
]
GCP_CASES = [
    (GcpApiError(401, "UNAUTHENTICATED"), "rejected the credentials"),
    (GcpApiError(0, "TOKEN_REFRESH_FAILED"), "would not give this add-on an access token"),
    (GcpApiError(0, "NO_TOKEN"), "would not give this add-on an access token"),
    (httpx.ConnectError("secret detail"), "could not be reached"),
]


@pytest.mark.parametrize(("error", "words"), AZURE_CASES)
def test_azure_refused_credentials_make_the_sync_incomplete_and_keep_what_was_stored(
    tmp_path: Path, error: Exception, words: str
) -> None:
    switch = Switch(fleet())
    with TestClient(azure_app(tmp_path, client=switch), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        first = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert first.json()["complete"] is True and first.json()["lines"] == 2
        before = client.post("/platform/cloud/azure/estimates", json=WINDOW, headers=admin).json()

        switch.error = error
        second = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        body = second.json()
        assert second.status_code == 200
        assert body["complete"] is False and body["lines"] == 0
        assert len(body["not_reached"]) == 6  # every step, none read
        lead = body["notes"][0]
        assert lead.startswith("Nothing was read for ") and words in lead
        assert "kept and may be out of date" in lead
        # unreachable is a network problem, not a credentials one, and the advice says so
        assert ("outbound HTTPS" if "reached" in words else "identity this add-on runs as") in lead
        assert not any("was not estimated" in note for note in body["notes"])
        text = " ".join(body["notes"])
        assert "secret detail" not in text and SUB not in text and "11111111" not in text
        assert type(error).__name__ not in text

        after = client.post("/platform/cloud/azure/estimates", json=WINDOW, headers=admin).json()
        assert after["totals"] == before["totals"] and after["lines"] == before["lines"]
        assert (
            client.get("/platform/cloud/azure/status", headers=admin).json()["last_result"][
                "not_reached"
            ]
            == body["not_reached"]
        )

        switch.error = None
        again = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert again.json()["complete"] is True and again.json()["lines"] == 2


@pytest.mark.parametrize(("error", "words"), GCP_CASES)
def test_gcp_refused_credentials_make_the_sync_incomplete_and_keep_what_was_stored(
    tmp_path: Path, error: Exception, words: str
) -> None:
    switch = Switch(gcp_estate())
    with TestClient(gcp_app(tmp_path, client=switch), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        first = client.post("/platform/cloud/gcp/sync", json={"window": WINDOW}, headers=admin)
        assert first.json()["complete"] is True and first.json()["lines"] == 3
        before = client.post("/platform/cloud/gcp/estimates", json=WINDOW, headers=admin).json()

        switch.error = error
        second = client.post("/platform/cloud/gcp/sync", json={"window": WINDOW}, headers=admin)
        body = second.json()
        assert second.status_code == 200
        assert body["complete"] is False and body["lines"] == 0
        assert len(body["not_reached"]) == 3
        lead = body["notes"][0]
        assert lead.startswith("Nothing was read for ") and words in lead
        assert "kept and may be out of date" in lead
        assert ("outbound HTTPS" if "reached" in words else "service account") in lead
        assert not any("was not estimated" in note for note in body["notes"])
        assert "secret detail" not in " ".join(body["notes"])

        after = client.post("/platform/cloud/gcp/estimates", json=WINDOW, headers=admin).json()
        assert after["totals"] == before["totals"] and after["lines"] == before["lines"]

        switch.error = None
        again = client.post("/platform/cloud/gcp/sync", json={"window": WINDOW}, headers=admin)
        assert again.json()["complete"] is True and again.json()["lines"] == 3


def test_one_service_denied_is_still_a_note_not_an_incomplete_sync(tmp_path: Path) -> None:
    arm = fleet()
    arm.routes[f"/subscriptions/{SUB}/providers/Microsoft.Compute/disks"] = ArmError(
        403, "AuthorizationFailed"
    )
    with TestClient(azure_app(tmp_path, client=arm), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        done = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert done.json()["complete"] is True and done.json()["not_reached"] == []
        assert any(
            "Managed disks" in n and "AuthorizationFailed" in n for n in done.json()["notes"]
        )


def test_azure_a_refusal_part_way_through_is_reported_for_that_step_only() -> None:
    # the identity works for the first reads and is refused for the next (a token that ran out)
    client = azure_estate(vms=[azure_vm("vm1")], metrics={rid(VM_KIND, "vm1"): cpu(2)})
    client.routes[f"/subscriptions/{SUB}/providers/Microsoft.Compute/disks"] = ArmError(
        401, "ExpiredAuthenticationToken"
    )
    result = azure_collect(client)
    assert [row.service for row in result.lines] == ["vm"]
    assert result.complete is False
    assert result.not_reached == ["Managed disks in subscription ...5555"]
    assert result.kept_services == ["disk"]
    assert result.notes[0].startswith("Nothing was read for Managed disks in subscription ...5555")


def test_gcp_a_refusal_part_way_through_is_reported_for_that_step_only() -> None:
    client = gcp_project(
        disks=[gcp_disk("data")], buckets=[gcp_bucket("b", "us-central1", "region")]
    )
    client.routes[f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}/aggregated/instances"] = (
        GcpApiError(401, "UNAUTHENTICATED")
    )
    result = gcp_collect(client)
    assert [line.service for line in result.lines] == ["disk"]
    assert result.complete is False
    assert result.not_reached == [f"Compute Engine instances in {PROJECT}"]
    assert result.kept_services == ["compute"]
    assert result.notes[0].startswith(f"Nothing was read for Compute Engine instances in {PROJECT}")


def test_gcp_a_machine_type_refused_mid_read_is_not_hidden_as_a_note() -> None:
    from gcp_fakes import project as make

    client = make(instances=[gcp_instance("web1")], uptime=[gcp_up("111")])
    client.routes[
        f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}/zones/us-central1-a/machineTypes/n2-standard-4"
    ] = GcpApiError(401, "UNAUTHENTICATED")
    result = gcp_collect(client)
    assert result.complete is False
    assert not any("Machine type" in note for note in result.notes)
    assert result.notes[0].startswith("Nothing was read for Compute Engine instances")


@pytest.mark.parametrize(
    ("error", "refused"),
    [
        (ArmError(401, "X"), True),
        (ArmError(403, "AuthorizationFailed"), False),
        (ArmError(404, "NotFound"), False),
        (ArmError(429, "TooManyRequests"), False),
        (ArmError(500, "Error"), False),
        (ClientAuthenticationError(), True),
        (httpx.ReadTimeout("x"), True),
        (RuntimeError("boom"), False),
        (KeyError("x"), False),
    ],
)
def test_azure_only_a_refused_identity_or_an_unreachable_cloud_is_unreadable(
    error: Exception, refused: bool
) -> None:
    assert azure_refused(error) is refused
    assert "boom" not in azure_why(error) and "secret" not in azure_why(error)


@pytest.mark.parametrize(
    ("error", "refused"),
    [
        (GcpApiError(401, "UNAUTHENTICATED"), True),
        (GcpApiError(0, "TOKEN_REFRESH_FAILED"), True),
        (GcpApiError(403, "PERMISSION_DENIED"), False),
        (GcpApiError(404, "NOT_FOUND"), False),
        (GcpApiError(429, "RESOURCE_EXHAUSTED"), False),
        (GcpApiError(0, "UnexpectedHost"), False),
        (httpx.ConnectTimeout("x"), True),
        (RuntimeError("boom"), False),
    ],
)
def test_gcp_only_a_refused_identity_or_an_unreachable_cloud_is_unreadable(
    error: Exception, refused: bool
) -> None:
    assert gcp_refused(error) is refused
    assert "boom" not in gcp_why(error)
