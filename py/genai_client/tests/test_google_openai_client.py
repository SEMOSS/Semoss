"""OpenAiClient against the partner models on Google Cloud, through the real SDK and
without network I/O."""

import json

import httpx2
import pytest
from google.oauth2.credentials import Credentials
from openai import OpenAIError

from genai_client.clients import mistral_vertex
from genai_client.clients.google_clients import GoogleClient
from genai_client.text_generation.openai_clients.openai_client import OpenAiClient

GROK = "xai/grok-4.7"
MISTRAL = "mistral-medium-3"
MESSAGE = json.dumps([{"type": "INPUT_TEXT", "io": "INPUT", "inputPrompt": "hi"}])

RESPONSE = {
    "id": "resp_1",
    "object": "response",
    "created_at": 1,
    "model": GROK,
    "status": "completed",
    "output": [
        {
            "type": "message",
            "id": "msg_1",
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": "hello", "annotations": []}],
        }
    ],
    "parallel_tool_calls": True,
    "tool_choice": "auto",
    "tools": [],
    "usage": {
        "input_tokens": 335,
        "input_tokens_details": {"cached_tokens": 320},
        "output_tokens": 305,
        "output_tokens_details": {"reasoning_tokens": 284},
        "total_tokens": 640,
    },
}


@pytest.fixture
def google(monkeypatch):
    """Builds a client whose requests are recorded and answered here."""
    monkeypatch.setattr(
        GoogleClient,
        "_load_credentials",
        lambda self, *args: Credentials(token="fixture-token"),
    )
    requests = []

    def handle(request):
        requests.append(request)
        return httpx2.Response(200, json=build.response)

    def build(**params):
        settings = {
            "model_name": GROK,
            "provider": "google",
            "region": "global",
            "project": "my-project",
            "service_account_credentials": {"type": "service_account"},
            "chat_type": "responses",
            "http_client": httpx2.Client(transport=httpx2.MockTransport(handle)),
            "max_retries": 0,
            **params,
        }
        return OpenAiClient(False, **settings)

    build.requests = requests
    build.response = RESPONSE
    return build


@pytest.fixture
def mistral(google):
    """Builds a client for Mistral Medium 3 the way its import card does."""

    def build(**params):
        return google(
            **{
                "model_name": MISTRAL,
                "publisher": "mistralai",
                "region": "us-central1",
                "chat_type": "chat-completion",
                "chat_reasoning_mode": "none",
                **params,
            }
        )

    google.response = completion({"role": "assistant", "content": "hello"})
    build.google = google
    return build


def completion(message):
    return {
        "id": "cmpl_1",
        "object": "chat.completion",
        "created": 1,
        "model": MISTRAL,
        "choices": [{"index": 0, "message": message, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 17, "completion_tokens": 8, "total_tokens": 25},
    }


@pytest.mark.parametrize(
    "region,host",
    [
        ("global", "aiplatform.googleapis.com"),
        ("us", "aiplatform.us.rep.googleapis.com"),
        ("us-central1", "us-central1-aiplatform.googleapis.com"),
        # as a person may type it
        (" Global ", "aiplatform.googleapis.com"),
    ],
)
def test_each_region_is_called_at_its_own_host(google, region, host):
    google(region=region).ask(message_json=MESSAGE, stream=False)

    (request,) = google.requests
    location = region.strip().lower()
    assert str(request.url) == (
        f"https://{host}/v1/projects/my-project/locations/{location}"
        "/endpoints/openapi/responses"
    )


def test_a_call_is_signed_with_the_service_account_and_asks_for_reasoning(google):
    result = google().ask(
        message_json=MESSAGE,
        stream=False,
        thinking=True,
        effort="high",
        max_tokens=2_048,
    )

    (request,) = google.requests
    assert request.headers["authorization"] == "Bearer fixture-token"
    assert json.loads(request.content) == {
        "model": GROK,
        "input": [{"role": "user", "content": "hi"}],
        "stream": False,
        "max_output_tokens": 2_048,
        "reasoning": {"effort": "high", "summary": "auto"},
    }
    assert result["response"] == "hello"
    # the reasoning is part of the output count
    assert result["numberOfTokensInResponse"] == 305


@pytest.mark.parametrize("region", ["US Central", "example.com/x?", "us/../eu"])
def test_a_region_that_is_not_one_is_refused(google, region):
    with pytest.raises(ValueError, match="not a Google Cloud region"):
        google(region=region)


@pytest.mark.parametrize(
    "missing", ["region", "project", "service_account_credentials"]
)
def test_the_credentials_google_needs_are_required(google, missing):
    with pytest.raises(ValueError, match="must be provided"):
        google(**{missing: None})


def test_a_prompt_is_not_counted_with_the_openai_tokenizer(google):
    assert google()._serves_openai_models() is False


def test_batches_are_not_supported(google):
    client = google()
    calls = (
        lambda: client.submit_batch([{"prompt": "hi"}]),
        lambda: client.get_batch_status("batch_1"),
        lambda: client.get_batch_results("batch_1"),
        lambda: client.list_batches(),
        lambda: client.cancel_batch("batch_1"),
    )
    for call in calls:
        with pytest.raises(NotImplementedError, match="Batch is not supported"):
            call()
    assert google.requests == []


def test_mistral_is_called_at_its_own_address_in_its_own_form(mistral):
    result = mistral().ask(
        message_json=MESSAGE,
        stream=False,
        max_tokens=1_000,
        temperature=0.2,
        thinking=True,
        effort="high",
    )

    (request,) = mistral.google.requests
    assert str(request.url) == (
        "https://us-central1-aiplatform.googleapis.com/v1/projects/my-project"
        "/locations/us-central1/publishers/mistralai/models/mistral-medium-3:rawPredict"
    )
    assert request.headers["authorization"] == "Bearer fixture-token"
    assert json.loads(request.content) == {
        "model": MISTRAL,
        "messages": [{"role": "user", "content": "hi"}],
        "stream": False,
        "max_tokens": 1_000,
        "temperature": 0.2,
    }
    assert result["response"] == "hello"
    assert result["numberOfTokensInPrompt"] == 17
    assert result["numberOfTokensInResponse"] == 8


def test_a_mistral_stream_has_its_own_method_and_no_stream_options(mistral):
    stream = mistral().client.chat.completions.create(
        model=MISTRAL,
        messages=[{"role": "user", "content": "hi"}],
        stream=True,
        stream_options={"include_usage": True},
    )
    stream.close()

    (request,) = mistral.google.requests
    assert request.url.path.endswith("/mistral-medium-3:streamRawPredict")
    assert json.loads(request.content) == {
        "model": MISTRAL,
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }


def test_only_the_address_names_a_version_of_a_mistral_model(mistral):
    mistral(model_name="mistral-small-2503@001").ask(message_json=MESSAGE, stream=False)

    (request,) = mistral.google.requests
    assert request.url.path.endswith("/mistral-small-2503@001:rawPredict")
    assert json.loads(request.content)["model"] == "mistral-small-2503"


def test_a_conversation_from_another_model_fits_mistral():
    def call(tool_id):
        function = {"name": "get_weather", "arguments": "{}"}
        return {"id": tool_id, "type": "function", "function": function}

    request = {
        "model": MISTRAL,
        "seed": 7,
        "messages": [
            {"role": "user", "content": "weather?"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [call("call_abc123"), call("D681PevKs")],
            },
            {"role": "tool", "tool_call_id": "call_abc123", "content": "18 C"},
            {"role": "tool", "tool_call_id": "D681PevKs", "content": "20 C"},
            {"role": "user", "content": "keep it short"},
        ],
    }
    before = json.dumps(request)

    sent = mistral_vertex.to_mistral_request(request)

    assert sent["random_seed"] == 7 and "seed" not in sent
    roles = [message["role"] for message in sent["messages"]]
    # the person's message may not come right after a tool result
    assert roles == ["user", "assistant", "tool", "tool", "assistant", "user"]
    called = [tool_call["id"] for tool_call in sent["messages"][1]["tool_calls"]]
    answered = [message["tool_call_id"] for message in sent["messages"][2:4]]
    assert called == answered
    assert len(called[0]) == 9 and called[0].isalnum()
    # an id Mistral gave is kept
    assert called[1] == "D681PevKs"
    # a retry starts from the request as it was
    assert json.dumps(request) == before


def test_a_mistral_tool_call_without_a_type_is_a_function_call(mistral):
    function = {"name": "get_weather", "arguments": '{"city": "Paris"}'}
    mistral.google.response = completion(
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [{"id": "D681PevKs", "function": function, "index": 0}],
        }
    )

    result = mistral().ask(message_json=MESSAGE, stream=False)

    assert result["messageType"] == "TOOL"
    assert result["response"][0] == {
        "id": "D681PevKs",
        "type": "function",
        "name": "get_weather",
        "arguments": {"city": "Paris"},
    }


def test_mistral_takes_chat_completions_only(mistral):
    with pytest.raises(OpenAIError, match="chat-completion"):
        mistral().client.responses.create(model=MISTRAL, input="hi")
    assert mistral.google.requests == []


def test_a_publisher_with_no_client_is_refused(google):
    with pytest.raises(ValueError, match="not a publisher"):
        google(publisher="meta")
