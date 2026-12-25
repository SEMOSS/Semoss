"""Every cloud sync says, step by step, what was read and what was not, and why.

The setup panel is built from these outcomes, so each state has to mean one thing: ``read``
(the answer is complete, even if it found nothing), ``denied`` (the identity was accepted but is
not allowed), ``refused`` (the identity was not accepted), ``unreachable`` and ``failed``.
"""

from pathlib import Path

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
from test_cloud_refused import ClientAuthenticationError, Switch
from test_gcp_usage import collect as gcp_collect
from test_platform_api import ORIGIN, login
from test_platform_aws import WINDOW
from test_platform_azure import azure_app, fleet

from semoss_cost.azure_usage import ArmError
from semoss_cost.azure_usage import step_outcome as azure_outcome
from semoss_cost.failures import aws_step_state
from semoss_cost.gcp_api import COMPUTE_HOST, GcpApiError
from semoss_cost.gcp_usage import step_outcome as gcp_outcome


class AwsError(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(f"secret detail {code}")
        self.response = {"Error": {"Code": code}}


@pytest.mark.parametrize(
    ("error", "state"),
    [
        (AwsError("AccessDenied"), "denied"),
        (AwsError("UnauthorizedOperation"), "denied"),
        (AwsError("ExpiredToken"), "refused"),
        (AwsError("InvalidClientTokenId"), "refused"),
        (RuntimeError("secret detail"), "unreachable"),
        (AwsError("Throttling"), "failed"),
        (AwsError("InvalidParameterValue"), "failed"),
    ],
)
def test_aws_reads_end_in_one_of_four_states(error: Exception, state: str) -> None:
    got = aws_step_state(error)
    # a failure with no AWS error code at all is "unreachable": AWS never answered
    assert got == state


@pytest.mark.parametrize(
    ("error", "state"),
    [
        (ArmError(401, "InvalidAuthenticationToken"), "refused"),
        (ClientAuthenticationError("secret detail"), "refused"),
        (httpx.ConnectError("secret detail"), "unreachable"),
        (ArmError(403, "AuthorizationFailed"), "denied"),
        (ArmError(404, "ResourceNotFound"), "failed"),
        (ArmError(500, "InternalError"), "failed"),
        (RuntimeError("secret detail"), "failed"),
    ],
)
def test_azure_reads_end_in_one_of_four_states(error: Exception, state: str) -> None:
    outcome = azure_outcome("Managed disks", "subscription ...5555", error)
    assert outcome.state == state
    assert "secret detail" not in (outcome.reason or "")
    assert outcome.step == "Managed disks" and outcome.scope == "subscription ...5555"


@pytest.mark.parametrize(
    ("error", "state"),
    [
        (GcpApiError(401, "UNAUTHENTICATED"), "refused"),
        (GcpApiError(0, "NO_TOKEN"), "refused"),
        (httpx.ConnectTimeout("secret detail"), "unreachable"),
        (GcpApiError(403, "PERMISSION_DENIED"), "denied"),
        (GcpApiError(404, "NOT_FOUND"), "failed"),
        (RuntimeError("secret detail"), "failed"),
    ],
)
def test_gcp_reads_end_in_one_of_four_states(error: Exception, state: str) -> None:
    outcome = gcp_outcome("Persistent Disk", PROJECT, error)
    assert outcome.state == state
    assert "secret detail" not in (outcome.reason or "")


def test_azure_collection_lists_every_step_with_its_outcome() -> None:
    client = azure_estate(vms=[azure_vm("vm1")], metrics={rid(VM_KIND, "vm1"): cpu(2)})
    client.routes[f"/subscriptions/{SUB}/providers/Microsoft.Compute/disks"] = ArmError(
        403, "AuthorizationFailed"
    )
    result = azure_collect(client)
    states = {item.step: item.state for item in result.steps}
    assert states["Virtual machines"] == "read"
    assert states["Managed disks"] == "denied"
    assert len(result.steps) == 6 and {item.scope for item in result.steps} == {
        "subscription ...5555"
    }
    # a denied step is a note on a complete sync, not an incomplete one
    assert result.complete is True


def test_gcp_collection_lists_every_step_with_its_outcome() -> None:
    client = gcp_project()
    client.routes[f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}/aggregated/disks"] = GcpApiError(
        403, "PERMISSION_DENIED"
    )
    result = gcp_collect(client)
    states = {item.step: item.state for item in result.steps}
    assert states["Persistent Disk"] == "denied"
    assert states["Compute Engine instances"] == "read"
    assert result.complete is True


def test_a_sync_response_and_the_stored_status_carry_the_steps(tmp_path: Path) -> None:
    switch = Switch(fleet())
    with TestClient(azure_app(tmp_path, client=switch), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        first = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        assert {item["state"] for item in first.json()["steps"]} == {"read"}

        switch.error = ArmError(401, "InvalidAuthenticationToken")
        second = client.post("/platform/cloud/azure/sync", json={"window": WINDOW}, headers=admin)
        states = {item["state"] for item in second.json()["steps"]}
        assert states == {"refused"}
        stored = client.get("/platform/cloud/azure/status", headers=admin).json()["last_result"]
        assert stored["steps"] == second.json()["steps"]
        assert "InvalidAuthenticationToken" not in str(stored["steps"])
