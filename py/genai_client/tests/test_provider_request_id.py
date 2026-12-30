"""The id a provider gives each call is read from its response and sent to the
Java engine, which records it in the inference log so the call can be matched
with the provider's own log or invoice."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from genai_client import constants
from genai_client.constants import AskModelEngineResponse, AskModelEngineResponse2
from genai_client.request_ids import (
    MAX_PROVIDER_REQUEST_ID_LENGTH,
    clean_request_id,
    note_provider_response,
    note_request_id,
)
from genai_client.text_generation.abstract_text_generation_client import (
    AbstractTextGenerationClient,
)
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
    assert (
        AskModelEngineResponse2(response="hello").model_dump()["providerRequestId"]
        is None
    )


def test_the_older_response_object_sends_the_id_too_and_leaves_it_out_when_none():
    with_id = AskModelEngineResponse(response="hello", provider_request_id=REQUEST_ID)
    without = AskModelEngineResponse(response="hello")

    assert with_id.to_dict()["providerRequestId"] == REQUEST_ID
    assert "providerRequestId" not in without.to_dict()
    assert "provider_request_id" not in with_id.to_dict()


def test_the_name_java_reads_matches_the_python_constant():
    # the Java side reads the same key (AbstractModelEngineResponse.PROVIDER_REQUEST_ID)
    assert (
        constants.AskModelEngineResponse2.model_fields[
            "provider_request_id"
        ].serialization_alias
        == "providerRequestId"
    )


# ---------------------------------------------------------------------------
# Every other client: noted where the call is made, put on the answer by ask()
# ---------------------------------------------------------------------------


class AnsweringClient(AbstractTextGenerationClient):
    """A client whose provider call notes an id (or none) and answers."""

    def __init__(self, notes, on_response=None):
        self.model_name = "model"
        self.notes = notes
        self.on_response = on_response or (lambda response: response)

    def ask_call(self, *args, **kwargs):
        for note in self.notes:
            note()
        return self.on_response(AskModelEngineResponse2(response="hello"))


def sent_by(client):
    return client.ask(message_json="[]")


def test_the_id_a_client_noted_is_sent_with_the_answer():
    client = AnsweringClient([lambda: note_request_id(REQUEST_ID)])

    assert sent_by(client)["providerRequestId"] == REQUEST_ID


def test_an_answer_with_no_noted_id_has_none_to_send():
    assert "providerRequestId" not in sent_by(AnsweringClient([]))


def test_a_retried_call_keeps_the_id_of_the_attempt_that_answered():
    client = AnsweringClient(
        [lambda: note_request_id("req-first"), lambda: note_request_id(REQUEST_ID)]
    )

    assert sent_by(client)["providerRequestId"] == REQUEST_ID


def test_a_later_attempt_without_an_id_does_not_erase_the_earlier_one():
    client = AnsweringClient(
        [lambda: note_request_id(REQUEST_ID), lambda: note_request_id(None)]
    )

    assert sent_by(client)["providerRequestId"] == REQUEST_ID


def test_an_id_the_client_put_on_the_answer_is_not_replaced():
    def on_response(response):
        response.provider_request_id = "set-by-the-client"
        return response

    client = AnsweringClient([lambda: note_request_id(REQUEST_ID)], on_response)

    assert sent_by(client)["providerRequestId"] == "set-by-the-client"


def test_the_older_response_object_gets_the_noted_id_too():
    client = AnsweringClient(
        [lambda: note_request_id(REQUEST_ID)],
        lambda _: AskModelEngineResponse(response="hello"),
    )

    assert sent_by(client)["providerRequestId"] == REQUEST_ID


def test_one_call_never_sees_the_id_of_another():
    first = AnsweringClient([lambda: note_request_id(REQUEST_ID)])
    second = AnsweringClient([])

    sent_by(first)

    assert "providerRequestId" not in sent_by(second)


def test_an_id_noted_outside_a_call_is_ignored():
    note_request_id(REQUEST_ID)

    assert "providerRequestId" not in sent_by(AnsweringClient([]))


class FromSdk:
    """What the OpenAI and Anthropic SDKs return."""

    def __init__(self, request_id=None, headers=None):
        self._request_id = request_id
        self.response = (
            SimpleNamespace(headers=headers) if headers is not None else None
        )


def noted_from(response, *header_names):
    client = AnsweringClient([lambda: note_provider_response(response, *header_names)])
    return sent_by(client).get("providerRequestId")


def test_an_sdk_response_gives_its_own_request_id():
    assert noted_from(FromSdk(request_id=REQUEST_ID), "x-request-id") == REQUEST_ID


def test_a_stream_gives_the_id_in_its_response_headers():
    stream = FromSdk(headers={"x-request-id": REQUEST_ID})

    assert noted_from(stream, "x-request-id", "request-id") == REQUEST_ID


def test_the_first_named_header_that_holds_an_id_is_used():
    stream = FromSdk(headers={"request-id": "second", "x-request-id": "first"})

    assert noted_from(stream, "x-request-id", "request-id") == "first"


@pytest.mark.parametrize(
    "response",
    [
        FromSdk(),
        FromSdk(headers={}),
        FromSdk(headers={"x-request-id": ""}),
        FromSdk(headers="not headers"),
        Mock(),
        None,
    ],
)
def test_a_response_with_no_id_notes_nothing_and_does_not_fail(response):
    assert noted_from(response, "x-request-id") is None
