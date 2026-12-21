"""How an error a provider's library raised becomes the error response Java
reads; no model calls."""

from types import SimpleNamespace

import httpx
import openai
import pytest
import requests
from botocore.exceptions import ClientError
from google.genai import errors as google_errors

from genai_client.text_generation.abstract_text_generation_client import (
    AbstractTextGenerationClient,
)
from genai_client.text_generation.model_engine_exception import (
    provider_error_response,
    result_or_provider_error,
)


class StatusError(Exception):
    """An error of a library the client has no parser for, with its status on
    itself."""

    def __init__(self, status_code):
        super().__init__("rate limited")
        self.status_code = status_code


class BatchClient(AbstractTextGenerationClient):
    """A client whose provider fails every batch status read, and that offers no
    other batch call."""

    def ask_call(self, *args, **kwargs):
        raise AssertionError("not asked")

    def get_batch_status_call(self, provider_batch_id, **kwargs):
        raise StatusError(429)


@pytest.mark.parametrize(
    "error, code",
    [
        (
            requests.HTTPError(
                "no such model", response=SimpleNamespace(status_code=404)
            ),
            404,
        ),
        (
            google_errors.APIError(
                403,
                {"error": {"code": 403, "message": "denied", "status": "DENIED"}},
            ),
            403,
        ),
        (StatusError(429), 429),
        (
            ClientError(
                {
                    "Error": {"Code": "AccessDeniedException", "Message": "denied"},
                    "ResponseMetadata": {"HTTPStatusCode": 403},
                },
                "InvokeModel",
            ),
            403,
        ),
    ],
)
def test_the_status_an_error_carries_is_its_code(error, code):
    response = provider_error_response(error, "SomeEmbedder", "m")

    assert response["messageType"] == "ERROR"
    assert response["code"] == code


def test_an_error_with_no_status_is_a_failed_call():
    response = provider_error_response(
        ValueError("Unsupported model name: m"), "SomeEmbedder", "m"
    )

    assert response["code"] == 500
    assert response["message"] == "Unsupported model name: m"


@pytest.mark.parametrize("status", [7, 200])
def test_a_number_that_is_not_an_http_error_status_is_not_read_as_one(status):
    response = provider_error_response(StatusError(status), "SomeEmbedder", "m")

    assert response["code"] == 500


@pytest.mark.parametrize(
    "error", [requests.Timeout("read timed out"), TimeoutError("timed out")]
)
def test_a_call_that_timed_out_is_a_timeout(error):
    response = provider_error_response(error, "SomeEmbedder", "m")

    assert response["code"] == 504
    assert response["error_type"] == "Timeout"


def test_an_openai_call_that_timed_out_or_could_not_connect_says_so():
    request = httpx.Request("POST", "https://api.openai.com/v1/decisions")

    timed_out = provider_error_response(
        openai.APITimeoutError(request=request), "OpenAiClient", "m"
    )
    unreachable = provider_error_response(
        openai.APIConnectionError(request=request), "OpenAiClient", "m"
    )

    assert timed_out["code"] == 408
    assert unreachable["code"] == 502


def test_a_call_that_succeeds_gives_its_result():
    assert result_or_provider_error(lambda: {"id": "b1"}, "SomeClient", "m") == {
        "id": "b1"
    }


def test_a_call_the_provider_fails_gives_its_error_response():
    def fail():
        raise StatusError(429)

    response = result_or_provider_error(fail, "SomeClient", "m")

    assert response["messageType"] == "ERROR"
    assert response["code"] == 429


def test_a_call_the_client_does_not_offer_is_raised_as_it_is():
    def not_offered():
        raise NotImplementedError("Batch is not supported")

    with pytest.raises(NotImplementedError, match="Batch is not supported"):
        result_or_provider_error(not_offered, "SomeClient", "m")


def test_a_batch_call_the_provider_fails_gives_its_error_response():
    response = BatchClient(model_name="m").get_batch_status("batch_1")

    assert response["messageType"] == "ERROR"
    assert response["code"] == 429
    assert response["client"] == "BatchClient"


def test_a_batch_call_the_client_does_not_offer_is_raised_as_it_is():
    with pytest.raises(NotImplementedError, match="Batch is not supported"):
        BatchClient(model_name="m").submit_batch([{"custom_id": "r1"}])
