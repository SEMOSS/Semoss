"""Exercise the real SDK and HTTP serialization without a TypeSafe account."""

import base64
import json
from unittest.mock import patch

import httpx2
import pytest
from pydantic import ValidationError
from typesafe_sdk import (
    Choice,
    Noul,
    Score,
    TypeSafeClient,
    TypeSafeError,
)

from genai_client.typesafe import TypeSafeClientWrapper


@pytest.fixture
def response_body():
    return {
        "model": "jev-1.13.0",
        "usage": {"input_tokens": 425, "output_tokens": 73},
        "answers": {
            "department": {
                "type": "choice",
                "choice": "technical",
                "confidence": 0.71,
                "probabilities": {"billing": 0.19, "technical": 0.81},
            },
            "frustration": {
                "type": "score",
                "score": 0.75,
                "confidence": 0.8,
                "legend": {"0": "calm", "1": {"description": "angry"}},
                "probabilities": {"0": 0.25, "1": 0.75},
            },
            "is_urgent": {"type": "noul", "noul": 0.99},
        },
    }


@pytest.fixture
def questions():
    return {
        "department": {
            "type": "choice",
            "instructions": {"task": "Route this ticket"},
            "criteria": {"billing": None, "technical": ["bugs", "support"]},
        },
        "frustration": {
            "type": "score",
            "criteria": ["calm", {"description": "angry"}],
        },
        "is_urgent": {
            "type": "noul",
            "instructions": "Is this urgent?",
            "criteria": {"true": "Requires immediate action", "false": None},
        },
    }


@pytest.fixture
def make_client():
    clients = []

    def build(handler, **options):
        sdk = TypeSafeClient(
            api_key="test-key",
            model="jev-latest",
            transport=httpx2.MockTransport(handler),
        )
        with patch.object(TypeSafeClientWrapper, "_get_client", return_value=sdk):
            wrapper = TypeSafeClientWrapper(api_key="test-key", **options)
        clients.append(wrapper)
        return wrapper

    yield build
    for client in clients:
        client.close()


@pytest.mark.parametrize(
    "state",
    [
        "Quotes: \" ' ''' \\\n\t café 🚀",
        {"ticket": "charged twice", "active": False, "count": 0, "context": None},
        [{"role": "customer", "text": "help"}, None, True, 3],
    ],
)
def test_round_trip_preserves_state_questions_and_every_answer(
    make_client, response_body, questions, state
):
    requests = []

    def handle(request):
        requests.append(json.loads(request.content))
        assert request.url.path == "/v1/systemone"
        assert request.headers["authorization"] == "Bearer test-key"
        return httpx2.Response(200, json=response_body)

    result = make_client(handle).ask(state, questions)
    assert requests == [{"model": "jev-latest", "state": state, "questions": questions}]
    assert result == response_body
    assert json.loads(json.dumps(result)) == result
    assert result["answers"]["is_urgent"]["noul"] == 0.99
    assert result["answers"]["frustration"]["probabilities"]["1"] == 0.75


def test_images_are_sent_as_aliased_assets_with_the_opt_in_header(
    make_client, response_body, questions
):
    png = b"\x89PNG\r\n\x1a\nimage-bytes"
    requests = []

    def handle(request):
        requests.append(request)
        return httpx2.Response(200, json=response_body)

    state = ["<image_1>", "What is in this screenshot?"]
    result = make_client(handle).ask(
        state, questions, assets={"<image_1>": base64.b64encode(png).decode()}
    )
    [request] = requests
    assert request.headers["TypeSafe-Danger-Zone-Images"] == "true"
    assert request.headers["content-type"].startswith("multipart/form-data")
    body = request.content
    assert json.dumps(state, separators=(",", ":")).encode() in body
    assert b'"assets":{"<image_1>":{"type":"image","part":"asset-0"}}' in body
    assert b"Content-Type: image/png" in body and png in body
    assert result == response_body


def test_images_format_sends_data_urls_in_json_without_aliases(
    make_client, response_body, questions
):
    data = base64.b64encode(b"\xff\xd8\xffimage-bytes").decode()
    requests = []

    def handle(request):
        requests.append(request)
        return httpx2.Response(200, json=response_body)

    result = make_client(handle, image_format="images").ask(
        ["<image_1>", "What is in this screenshot?"],
        questions,
        assets={"<image_1>": data},
    )
    [request] = requests
    assert "TypeSafe-Danger-Zone-Images" not in request.headers
    assert json.loads(request.content) == {
        "model": "jev-latest",
        "state": "What is in this screenshot?",
        "questions": questions,
        "images": [f"data:image/jpeg;base64,{data}"],
    }
    assert result == response_body


def test_unknown_image_format_is_rejected():
    with pytest.raises(ValueError, match="image_format"):
        TypeSafeClientWrapper(api_key="test-key", image_format="multipart")


def test_usage_ceiling_never_reaches_the_request(make_client, response_body, questions):
    requests = []

    def handle(request):
        requests.append(json.loads(request.content))
        return httpx2.Response(200, json=response_body)

    result = make_client(handle).ask(
        "ticket",
        questions,
        {},
        usage_ceiling={"tokens": 1000, "min_output_tokens": 256},
    )
    assert requests == [
        {"model": "jev-latest", "state": "ticket", "questions": questions}
    ]
    assert result == response_body


def test_accepts_sdk_objects_and_preserves_future_fields(
    make_client, response_body, questions
):
    response_body["answers"]["department"]["new_metric"] = 0.5
    response_body["answers"]["future"] = {"type": "future_kind", "value": [1, 2]}
    response_body["new_metadata"] = {"value": "kept"}
    client = make_client(lambda request: httpx2.Response(200, json=response_body))
    typed = {
        "department": Choice(**questions["department"]),
        "frustration": Score(**questions["frustration"]),
        "is_urgent": Noul(**questions["is_urgent"]),
    }
    assert client.ask("ticket", typed) == response_body


@pytest.mark.parametrize(
    "questions",
    [
        {},
        [],
        {"": {"type": "noul"}},
        {1: {"type": "noul"}},
        {"q": "raw text"},
        {"q": {"type": "unknown"}},
        {"q": {"type": []}},
        {"q": {"type": "choice", "criteria": {}}},
        {"q": {"type": "score", "criteria": []}},
        {"q": {"type": "score", "criteria": {"0": "calm", "1": "angry"}}},
        {"q": {"type": "noul", "instruction": "misspelled field"}},
    ],
)
def test_invalid_questions_fail_before_http(make_client, questions):
    def unexpected(request):
        pytest.fail("Invalid questions reached the provider")

    with pytest.raises((ValueError, ValidationError)):
        make_client(unexpected).ask("ticket", questions)


@pytest.mark.parametrize("state", [None, True, 1, 1.5, object()])
def test_invalid_state_fails_before_http(make_client, questions, state):
    with pytest.raises(ValidationError):
        make_client(lambda request: pytest.fail("Invalid state reached HTTP")).ask(
            state, questions
        )


@pytest.mark.parametrize(
    "parameters",
    [
        {"model": "another-model"},
        {"temperature": 0.5},
        {"max_retries": -1},
        {"max_retries": True},
        {"timeout": 0},
        {"timeout": float("nan")},
        {"extra_body": {"questions": {}}},
    ],
)
def test_invalid_options_fail_before_http(make_client, questions, parameters):
    with pytest.raises(ValidationError):
        make_client(lambda request: pytest.fail("Invalid options reached HTTP")).ask(
            "ticket", questions, parameters
        )


def test_timeout_and_zero_retries_give_the_provider_error_response(
    make_client, questions
):
    calls = []

    def handle(request):
        calls.append(request)
        assert request.extensions["timeout"]["read"] == 1.5
        return httpx2.Response(429, json={"error": "rate limited"})

    response = make_client(handle).ask(
        "ticket", questions, {"timeout": 1.5, "max_retries": 0}
    )

    # Java logs the message and shows the user only what the status means
    assert response["messageType"] == "ERROR"
    assert response["code"] == 429
    assert len(calls) == 1


def test_invalid_known_answer_is_not_silently_returned(
    make_client, questions, response_body
):
    response_body["answers"]["is_urgent"]["noul"] = "not a probability"
    client = make_client(lambda request: httpx2.Response(200, json=response_body))

    response = client.ask("ticket", questions)

    # a reply that cannot be read is a failed call, not a success status
    assert response["messageType"] == "ERROR"
    assert response["code"] == 500


def test_null_usage_is_preserved(make_client, questions, response_body):
    response_body["usage"] = {"input_tokens": None, "output_tokens": None}
    client = make_client(lambda request: httpx2.Response(200, json=response_body))
    assert client.ask("ticket", questions)["usage"] == response_body["usage"]


def test_client_configuration_and_context_manager_close():
    with patch("genai_client.typesafe.typesafe_client.TypeSafeClient") as sdk:
        with TypeSafeClientWrapper(
            api_key="test-key",
            model="jev-1.13.0",
            base_url="https://example.test",
            timeout=5,
            max_retries=0,
        ):
            options = sdk.call_args.kwargs
            assert options["base_url"] == "https://example.test"
            assert options["model"] == "jev-1.13.0"
            assert options["http_client"].timeout.read == 5
            assert options["retry"].max_retries == 0
        sdk.return_value.close.assert_called_once()
        options["http_client"].close()


@pytest.mark.parametrize("compression, encoding", [(None, None), ("zstd", "zstd")])
def test_large_bodies_compress_only_when_the_engine_opts_in(
    compression, encoding, response_body, questions
):
    seen = []

    def handler(request):
        seen.append(request.headers.get("content-encoding"))
        return httpx2.Response(200, json=response_body)

    real_client = httpx2.Client
    options = {} if compression is None else {"compression": compression}
    with patch(
        "genai_client.typesafe.typesafe_client.httpx2.Client",
        side_effect=lambda **kw: real_client(transport=httpx2.MockTransport(handler), **kw),
    ):
        with TypeSafeClientWrapper(api_key="test-key", **options) as client:
            # well over the SDK's 1 KB compression threshold
            client.ask("x" * 4000, questions)
    assert seen == [encoding]


def test_unknown_compression_is_rejected():
    with pytest.raises(ValueError, match="compression"):
        TypeSafeClientWrapper(api_key="test-key", compression="gzip")


def test_failed_initialization_closes_http_client():
    with patch("genai_client.typesafe.typesafe_client.httpx2.Client") as http:
        with pytest.raises(TypeSafeError):
            TypeSafeClientWrapper(api_key="")
        http.return_value.close.assert_called_once()
