"""Exercise OpenAI image requests against an in-memory SDK transport."""

from types import SimpleNamespace

import httpx2
import pytest
from openai import OpenAI, Timeout

from genai_client.message_builders.semoss_base.semoss_models import SEMOSSMessage
from genai_client.text_generation.model_engine_exception import ErrorDetails
from genai_client.text_generation.openai_clients.openai_image_client import (
    OpenAiImageClient,
)


def messages(edit):
    parts = [{"type": "TEXT", "text": "A bright office"}]
    if edit:
        parts.append(
            {
                "type": "MEDIA",
                "media_info": {
                    "type": "base64",
                    "mime_type": "image/png",
                    "data": "YQ==",
                },
            }
        )
    return [SEMOSSMessage(io="INPUT", type="INPUT_TEXT", parts=parts)]


@pytest.fixture
def images():
    requests = []

    def handle(request):
        requests.append(request)
        if request.url.path.endswith("/edits"):
            raise httpx2.ReadTimeout("simulated timeout", request=request)
        return httpx2.Response(200, json={"created": 1, "data": [{"b64_json": "Yg=="}]})

    with httpx2.Client(transport=httpx2.MockTransport(handle)) as transport:
        sdk = OpenAI(
            api_key="fixture-key",
            base_url="https://images.invalid/v1",
            http_client=transport,
        )
        settings = SimpleNamespace(model_name="fixture-image-model")
        client = SimpleNamespace(client=sdk, model_settings=settings)
        yield OpenAiImageClient(client), requests


@pytest.mark.parametrize("edit", [False, True])
def test_image_limits_apply_only_to_the_requested_call(images, edit):
    adapter, requests = images
    result = adapter.ask_call(messages(edit), timeout=180, max_retries=0)
    if edit:
        assert isinstance(result, ErrorDetails)
    else:
        assert result.parts[0]["media_info"]["base64Data"] == "Yg=="
    # Even the simulated read timeout on an edit gets only one attempt.
    assert len(requests) == 1
    request = requests[0]
    assert request.extensions["timeout"] == Timeout(180, connect=5).as_dict()
    assert b"max_retries" not in request.content
    assert b"timeout" not in request.content

    adapter.ask_call(messages(False))
    assert requests[1].extensions["timeout"] == Timeout(600, connect=5).as_dict()
    assert adapter.client.client.max_retries == 2


def test_image_limits_preserve_stricter_client_settings(images):
    adapter, requests = images
    adapter.client.client = adapter.client.client.with_options(
        timeout=Timeout(45, connect=2), max_retries=0
    )
    adapter.ask_call(messages(True), timeout=180, max_retries=2)
    assert len(requests) == 1
    assert requests[0].extensions["timeout"] == Timeout(45, connect=2).as_dict()


def test_model_parameters_do_not_opt_in_to_transport_overrides(images):
    adapter, requests = images
    adapter.client.model_settings.global_param_override = {
        "timeout": 60,
        "max_retries": 1,
        "quality": "medium",
    }
    adapter.ask_call(messages(False))
    assert requests[0].extensions["timeout"] == Timeout(600, connect=5).as_dict()
    assert b"medium" in requests[0].content
    adapter.ask_call(messages(True), max_retries=0)
    assert len(requests) == 2
    assert requests[1].extensions["timeout"] == Timeout(600, connect=5).as_dict()


@pytest.mark.parametrize(
    "options",
    [
        {"timeout": value}
        for value in (True, "180", 0, -1, 601, float("nan"), float("inf"))
    ]
    + [{"max_retries": value} for value in (False, "0", -1, 0.5, 3)],
)
def test_invalid_image_options_fail_before_dispatch(images, options):
    adapter, requests = images
    assert isinstance(adapter.ask_call(messages(False), **options), ErrorDetails)
    assert requests == []
