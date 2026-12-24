from urllib.parse import parse_qs

import httpx
import pytest
from pydantic import ValidationError

from semoss_cost.platform_access import ApplicationGrant
from semoss_cost.platform_client import PlatformClient, PlatformSettings
from semoss_cost.semoss_connector import ConnectorError
from semoss_cost.semoss_usage import SemossIdentity


def test_native_auth_csrf_rotation_identity_and_permission_revalidation() -> None:
    requests: list[httpx.Request] = []
    admin = True

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("/fetchCsrf"):
            assert request.headers["x-csrf-token"] == "Fetch"
            return httpx.Response(
                200,
                json={},
                headers={
                    "X-CSRF-Token": "csrf-" + str(len(requests)),
                    "Set-Cookie": "monolith=approved; Path=/Monolith; Secure; HttpOnly",
                },
            )
        # one session, even if SEMOSS repeats its cookie under its own path
        assert set(request.headers["cookie"].split("; ")) == {"monolith=approved"}
        assert request.headers["x-csrf-token"].startswith("csrf-")
        if request.url.path.endswith("/isAdminUser"):
            return httpx.Response(200, json=admin)
        expression = parse_qs(request.content.decode())["expression"][0]
        assert expression == "GetUserInfo();"
        return httpx.Response(
            200,
            json={
                "pixelReturn": [
                    {
                        "operationType": ["USER_INFO"],
                        "output": {
                            "NATIVE": {"id": "upstream-id", "email": "not-retained@example.invalid"}
                        },
                    }
                ]
            },
        )

    client = PlatformClient(
        PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(respond),
    )
    # the add-on is handed the browser's SEMOSS session; it is never given a password
    principal = client.adopt("approved")
    assert principal.identity.user_id == "upstream-id"
    assert principal.is_admin
    assert "not-retained" not in principal.model_dump_json()
    assert "approved" not in client.source().model_dump_json()
    assert "csrf-" not in client.source().model_dump_json()
    admin = False
    assert not client.principal().is_admin
    client.close()


@pytest.mark.parametrize(
    "base",
    [
        "http://remote.example/Monolith",
        "https://user:password@example/Monolith",
        "https://example/Monolith?key=secret",
        "https://example/Monolith#frag",
    ],
)
def test_remote_plaintext_and_credential_urls_are_rejected(base: str) -> None:
    with pytest.raises(ValidationError):
        PlatformSettings(base_url=base)


def test_a_missing_csrf_token_is_not_success() -> None:
    client = PlatformClient(
        PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})),
    )
    with pytest.raises(ConnectorError, match="CSRF"):
        client.adopt("never-logged")
    client.close()


def test_an_invalid_timezone_fails_explicitly() -> None:
    with pytest.raises(ValidationError, match="IANA"):
        PlatformSettings(base_url="https://semoss.example/Monolith", timezone="invalid/zone")


def test_the_sign_in_address_is_a_plain_https_or_loopback_link() -> None:
    base = "https://semoss.example/Monolith"
    shown = PlatformSettings(base_url=base, login_url="https://semoss.example/SemossWeb/#/login")
    assert shown.login_url == "https://semoss.example/SemossWeb/#/login"
    assert PlatformSettings(base_url=base, login_url="http://127.0.0.1:9000/in").login_url
    assert PlatformSettings(base_url=base).login_url is None
    for bad in (
        "http://semoss.example/login",
        "https://user:pw@semoss.example/login",
        "javascript:alert(1)",
        "https://semoss.example/a b",
        "//semoss.example/login",
    ):
        with pytest.raises(ValidationError, match="sign-in address"):
            PlatformSettings(base_url=base, login_url=bad)


@pytest.mark.parametrize(
    "payload",
    [
        {"error": "private upstream details"},
        [{"project_id": "id", "project_name": "App", "project_global": "false"}],
        [
            {"project_id": "id", "project_name": "App", "project_global": False},
            {"project_id": "id", "project_name": "Duplicate", "project_global": False},
        ],
    ],
)
def test_invalid_application_metadata_does_not_grant_access(payload: object) -> None:
    client = PlatformClient(
        PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=payload)),
    )
    try:
        with pytest.raises(ConnectorError, match="application"):
            client.applications(admin=False, limit=25, offset=0, search="")
    finally:
        client.close()


def test_permission_lookup_is_bounded_and_rejects_repeated_pages() -> None:
    def repeat(request: httpx.Request) -> httpx.Response:
        assert request.url.params["limit"] == "250"
        return httpx.Response(
            200,
            json=[
                {"project_id": str(index), "project_name": f"App {index}", "project_global": True}
                for index in range(250)
            ],
        )

    client = PlatformClient(
        PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(repeat),
    )
    try:
        with pytest.raises(ConnectorError, match="changed"):
            client.allowed_applications()
    finally:
        client.close()


def test_expiring_grant_is_not_silently_made_permanent() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.params["searchTerm"] == "user"
        return httpx.Response(
            200,
            json={
                "totalMembers": 1,
                "members": [
                    {
                        "id": "user",
                        "type": "NATIVE",
                        "permission": "READ_ONLY",
                        "end_date": "2026-12-20 00:00:00",
                    }
                ],
            },
        )

    client = PlatformClient(
        PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(respond),
    )
    identity = SemossIdentity(user_id="user", login_type="NATIVE")
    try:
        with pytest.raises(ConnectorError, match="expiry"):
            client.change_application_member(
                "project",
                identity,
                "edit",
                ApplicationGrant(identity=identity, permission="EDIT"),
            )
    finally:
        client.close()


def test_permission_mutation_requires_explicit_native_confirmation() -> None:
    client = PlatformClient(
        PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"success": False})),
    )
    try:
        with pytest.raises(ConnectorError, match="confirm"):
            client.change_application_member(
                "project",
                SemossIdentity(user_id="user", login_type="NATIVE"),
                "remove",
            )
    finally:
        client.close()
