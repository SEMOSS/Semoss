"""The id a provider gives each call is read from its response and sent to the
Java engine, which records it in the inference log so the call can be matched
with the provider's own log or invoice."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from genai_client import constants
from genai_client.constants import AskModelEngineResponse, AskModelEngineResponse2
from genai_client.request_ids import MAX_PROVIDER_REQUEST_ID_LENGTH, clean_request_id
from genai_client.text_generation.bedrock_clients import bedrock_client
from genai_client.text_generation.bedrock_clients.bedrock_client import BedrockClient

REQUEST_ID = "3f1c9a52-0b7e-4d51-9a77-5c2d6e8b1f04"


def client_with(**methods):
    client = BedrockClient.__new__(BedrockClient)
    client.model_id = "us.anthropic.claude-sonnet-4-5-20250929-v1:0"
    client.has_schema = False
    client.client = SimpleNamespace(**methods)
    return client


def converse_reply(metadata):
    reply = {
        "output": {"message": {"content": [{"text": "hello"}]}},
        "stopReason": "end_turn",
        "usage": {"inputTokens": 4, "outputTokens": 2},
    }
    if metadata is not None:
        reply["ResponseMetadata"] = metadata
    return reply


def stream_reply(metadata):
    reply = {
        "stream": [
            {"messageStart": {"role": "assistant"}},
            {
                "contentBlockDelta": {
                    "contentBlockIndex": 0,
                    "delta": {"text": "hello"},
                }
            },
            {"contentBlockStop": {"contentBlockIndex": 0}},
            {"messageStop": {"stopReason": "end_turn"}},
            {"metadata": {"usage": {"inputTokens": 4, "outputTokens": 2}}},
        ]
    }
    if metadata is not None:
        reply["ResponseMetadata"] = metadata
    return reply


# ---------------------------------------------------------------------------
# What counts as a request id
# ---------------------------------------------------------------------------


def test_text_is_kept_without_the_space_around_it():
    assert clean_request_id(f"  {REQUEST_ID}\n") == REQUEST_ID


@pytest.mark.parametrize("value", [None, "", "   ", 12345, b"abc", Mock(), ["id"]])
def test_anything_that_is_not_text_is_no_id(value):
    assert clean_request_id(value) is None


def test_an_id_longer_than_the_log_column_is_cut_not_lost():
    kept = clean_request_id("r" * 400)
    assert kept == "r" * MAX_PROVIDER_REQUEST_ID_LENGTH


# ---------------------------------------------------------------------------
# Bedrock
# ---------------------------------------------------------------------------


def test_a_bedrock_answer_carries_the_request_id():
    client = client_with(
        converse=Mock(return_value=converse_reply({"RequestId": REQUEST_ID}))
    )

    response = client._handle_non_streaming({})

    assert response.provider_request_id == REQUEST_ID


def test_a_streamed_bedrock_answer_carries_the_request_id(monkeypatch):
    monkeypatch.setattr(bedrock_client, "get_smss_stream", Mock(return_value=Mock()))
    client = client_with(
        converse_stream=Mock(return_value=stream_reply({"RequestId": REQUEST_ID}))
    )

    response = client._handle_streaming({})

    assert response.response == "hello"
    assert response.provider_request_id == REQUEST_ID


@pytest.mark.parametrize(
    "metadata", [None, {}, {"RequestId": None}, {"RequestId": ""}, "not a mapping"]
)
def test_an_answer_without_a_request_id_is_still_returned(metadata):
    client = client_with(converse=Mock(return_value=converse_reply(metadata)))

    response = client._handle_non_streaming({})

    assert response.response == "hello"
    assert response.provider_request_id is None


# ---------------------------------------------------------------------------
# What Java is sent
# ---------------------------------------------------------------------------


def test_the_id_is_sent_to_java_under_the_name_it_reads():
    response = AskModelEngineResponse2(response="hello", provider_request_id=REQUEST_ID)

    assert response.model_dump()["providerRequestId"] == REQUEST_ID


def test_no_id_is_sent_as_null_which_java_reads_as_none():
    assert AskModelEngineResponse2(response="hello").model_dump()["providerRequestId"] is None


def test_the_older_response_object_sends_the_id_too_and_leaves_it_out_when_none():
    with_id = AskModelEngineResponse(response="hello", provider_request_id=REQUEST_ID)
    without = AskModelEngineResponse(response="hello")

    assert with_id.to_dict()["providerRequestId"] == REQUEST_ID
    assert "providerRequestId" not in without.to_dict()
    assert "provider_request_id" not in with_id.to_dict()


def test_the_name_java_reads_matches_the_python_constant():
    # the Java side reads the same key (AbstractModelEngineResponse.PROVIDER_REQUEST_ID)
    assert constants.AskModelEngineResponse2.model_fields["provider_request_id"].serialization_alias == "providerRequestId"
