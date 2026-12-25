import sys
import types
from typing import Any

import httpx
import pytest
from gcp_fakes import PROJECT, FakeGoogle

from semoss_cost import gcp_api
from semoss_cost.gcp_api import (
    COMPUTE_HOST,
    SCOPES,
    GcpApiError,
    HttpApiClient,
    default_client,
    default_token_provider,
    pages,
)


def api_client(handler: Any, sleeps: list[float] | None = None) -> HttpApiClient:
    return HttpApiClient(
        lambda: "tok",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep=(sleeps if sleeps is not None else []).append,
    )


def test_the_client_sends_a_bearer_token_to_google_hosts_only() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"items": [1]})

    client = api_client(handler)
    url = f"{COMPUTE_HOST}/compute/v1/projects/{PROJECT}/aggregated/disks"
    assert client.get(url, {"maxResults": "5"}) == {"items": [1]}
    assert str(seen[0].url) == f"{url}?maxResults=5"
    assert seen[0].headers["Authorization"] == "Bearer tok"
    client.get(url)
    for hostile in (
        "https://attacker.example/steal",
        "http://compute.googleapis.com/x",
        "https://compute.googleapis.com@attacker.example/x",
        "https://compute.googleapis.com.attacker.example/x",
    ):
        with pytest.raises(GcpApiError) as refused:
            client.get(hostile)
        assert refused.value.code == "UnexpectedHost"
    assert len(seen) == 2  # nothing hostile was ever requested


def test_busy_answers_are_retried_with_a_capped_wait_then_reported() -> None:
    answers = [
        httpx.Response(429, headers={"Retry-After": "soon"}),
        httpx.Response(503, headers={"Retry-After": "300"}),
        httpx.Response(500, headers={"Retry-After": "-5"}),
        httpx.Response(502),
    ]
    sleeps: list[float] = []
    client = api_client(lambda request: answers.pop(0), sleeps)
    with pytest.raises(GcpApiError) as failed:
        client.get(f"{COMPUTE_HOST}/x")
    assert failed.value.status == 502 and failed.value.code == "ERROR"
    assert sleeps == [2.0, 10.0, 0.0]  # a bad or huge Retry-After never stalls a sync


def test_a_busy_answer_that_clears_is_just_the_answer() -> None:
    answers = [httpx.Response(503), httpx.Response(200, json={"ok": True})]
    client = api_client(lambda request: answers.pop(0))
    assert client.get(f"{COMPUTE_HOST}/x") == {"ok": True}


def test_a_failure_is_google_status_word_and_never_the_message() -> None:
    denied = httpx.Response(
        403,
        json={"error": {"status": "PERMISSION_DENIED", "message": f"no access to {PROJECT}"}},
    )
    with pytest.raises(GcpApiError) as failed:
        api_client(lambda request: denied).get(f"{COMPUTE_HOST}/x")
    assert failed.value.status == 403 and failed.value.code == "PERMISSION_DENIED"
    assert PROJECT not in str(failed.value)


def test_a_failure_without_a_usable_status_word_is_just_an_error() -> None:
    for response in (
        httpx.Response(500, text="<html>down</html>", headers={"Retry-After": "0"}),
        httpx.Response(400, json={"error": {"status": "has spaces and ' quotes"}}),
        httpx.Response(400, json={"error": {"status": 7}}),
        httpx.Response(404, json=["unexpected"]),
    ):
        with pytest.raises(GcpApiError) as failed:
            api_client(lambda request, r=response: r).get(f"{COMPUTE_HOST}/x")
        assert failed.value.code == "ERROR"
    assert api_client(lambda request: httpx.Response(200, json=[1])).get(f"{COMPUTE_HOST}/x") == {}


def test_the_client_asks_for_no_redirects_by_default() -> None:
    client = HttpApiClient(lambda: "tok")
    assert client.client.follow_redirects is False
    client.client.close()


def test_a_list_is_followed_to_its_last_page_and_a_runaway_is_cut_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def listing(params: Any) -> dict[str, Any]:
        token = params.get("pageToken")
        if token is None:
            return {"things": [{"n": 1}, "junk"], "nextPageToken": "b"}
        return {"things": [{"n": 2}] if token == "b" else None, "nextPageToken": ""}

    client = FakeGoogle({"u": listing})
    assert [item["n"] for item in pages(client, "u", {"pageSize": "2"}, "things")] == [1, 2]
    assert client.called("u")[1] == {"pageSize": "2", "pageToken": "b"}
    forever = FakeGoogle({"u": {"things": [{"n": 1}], "nextPageToken": "again"}})
    monkeypatch.setattr(gcp_api, "MAX_PAGES", 4)
    assert len(list(pages(forever, "u", {}, "things"))) == 4


# ---------------------------------------------------------------------------------- the token


class Credentials:
    def __init__(self, *, fail: bool = False, empty: bool = False) -> None:
        self.valid = False
        self.token: str | None = None
        self.fail, self.empty, self.refreshed = fail, empty, 0

    def refresh(self, request: object) -> None:
        self.refreshed += 1
        if self.fail:
            raise OSError(f"cannot reach metadata for {PROJECT}")
        self.token = None if self.empty else f"t{self.refreshed}"
        self.valid = True


def fake_google_auth(
    monkeypatch: pytest.MonkeyPatch, credentials: Credentials | Exception
) -> list[Any]:
    asked: list[Any] = []

    def default(**options: Any) -> tuple[Any, str]:
        asked.append(options)
        if isinstance(credentials, Exception):
            raise credentials
        return credentials, PROJECT

    google = types.ModuleType("google")
    auth = types.ModuleType("google.auth")
    transport = types.ModuleType("google.auth.transport")
    requests = types.ModuleType("google.auth.transport.requests")
    auth.default = default  # type: ignore[attr-defined]
    requests.Request = object  # type: ignore[attr-defined]
    google.auth = auth  # type: ignore[attr-defined]
    for name, module in (
        ("google", google),
        ("google.auth", auth),
        ("google.auth.transport", transport),
        ("google.auth.transport.requests", requests),
    ):
        monkeypatch.setitem(sys.modules, name, module)
    return asked


def test_the_token_comes_from_application_default_credentials_with_read_only_scopes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    credentials = Credentials()
    asked = fake_google_auth(monkeypatch, credentials)
    token = default_token_provider()
    assert asked == [{"scopes": list(SCOPES)}]
    assert all(scope.endswith((".readonly", ".read", ".read_only")) for scope in SCOPES)
    assert (token(), token()) == ("t1", "t1") and credentials.refreshed == 1  # reused while valid
    credentials.valid = False
    assert token() == "t2"
    assert isinstance(default_client(), HttpApiClient)


def test_a_token_that_cannot_be_had_is_a_status_word_not_a_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_google_auth(monkeypatch, Credentials(fail=True))
    with pytest.raises(GcpApiError) as failed:
        default_token_provider()()
    assert failed.value.code == "TOKEN_REFRESH_FAILED" and PROJECT not in str(failed.value)
    fake_google_auth(monkeypatch, Credentials(empty=True))
    with pytest.raises(GcpApiError) as empty:
        default_token_provider()()
    assert empty.value.code == "NO_TOKEN"


def test_missing_credentials_say_so_without_repeating_what_google_said(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_google_auth(monkeypatch, ValueError(f"no credentials for {PROJECT}"))
    with pytest.raises(RuntimeError) as missing:
        default_token_provider()
    assert "could not find credentials" in str(missing.value)
    assert "ValueError" in str(missing.value) and PROJECT not in str(missing.value)


def test_a_missing_gcp_extra_is_a_clear_message(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "google.auth", None)
    with pytest.raises(RuntimeError, match="uv sync --extra gcp"):
        default_token_provider()
