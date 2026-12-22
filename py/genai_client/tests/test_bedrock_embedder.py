"""Offline checks of the Bedrock embedding requests and replies; no model calls."""

import base64
import io
import json

import pytest
from botocore.exceptions import ClientError

from genai_client.embedders.bedrock_embedder import BedrockEmbedder
from genai_client.usage_ceiling import USAGE_LIMIT_DOES_NOT_FIT

NOVA = "amazon.nova-2-multimodal-embeddings-v1:0"
TITAN_IMAGE = "amazon.titan-embed-image-v1"
TITAN_TEXT = "amazon.titan-embed-text-v2:0"
COHERE = "us.cohere.embed-english-v3"

NOVA_REPLY = {"embeddings": [{"embeddingType": "TEXT", "embedding": [0.1, 0.2]}]}
TITAN_REPLY = {"embedding": [0.1, 0.2], "inputTextTokenCount": 4}
COHERE_REPLY = {"embeddings": [[0.1, 0.2]]}

PNG = base64.b64encode(b"\x89PNG\r\n\x1a\n" + b"0" * 20).decode()
BMP = base64.b64encode(b"BM" + b"0" * 20).decode()
MP4 = "data:video/mp4;base64," + base64.b64encode(b"a video").decode()


class FakeRuntime:
    """Answers every InvokeModel call with the same reply and keeps the requests."""

    def __init__(self, reply, headers=None):
        self.reply = reply
        self.headers = headers or {}
        self.requests = []

    def invoke_model(self, modelId, body):
        self.requests.append(json.loads(body))
        return {
            "body": io.BytesIO(json.dumps(self.reply).encode()),
            "ResponseMetadata": {"HTTPHeaders": self.headers},
        }


class DenyingRuntime:
    """Refuses every InvokeModel call the way a service control policy does, with
    AWS's example account id."""

    def invoke_model(self, modelId, body):
        raise ClientError(
            {
                "Error": {
                    "Code": "AccessDeniedException",
                    "Message": "User: arn:aws:iam::111122223333:user/ExampleUser is not "
                    "authorized to perform: bedrock:InvokeModel with an explicit deny",
                },
                "ResponseMetadata": {"HTTPStatusCode": 403},
            },
            "InvokeModel",
        )


def embedder(model, reply, headers=None, **kwargs):
    client = BedrockEmbedder(
        modelId=model, access_key="a", secret_key="b", region="us-east-1", **kwargs
    )
    client.client = FakeRuntime(reply, headers)
    return client


@pytest.mark.parametrize(
    "purpose, nova_purpose",
    [
        (None, "GENERIC_INDEX"),
        ("document", "GENERIC_INDEX"),
        ("query", "TEXT_RETRIEVAL"),
    ],
)
def test_nova_text_request(purpose, nova_purpose):
    client = embedder(NOVA, NOVA_REPLY)

    response = client.embeddings(["hi there"], embedding_purpose=purpose)

    assert response["response"] == [[0.1, 0.2]]
    assert client.client.requests == [
        {
            "schemaVersion": "nova-multimodal-embed-v1",
            "taskType": "SINGLE_EMBEDDING",
            "singleEmbeddingParams": {
                "embeddingPurpose": nova_purpose,
                "text": {"truncationMode": "END", "value": "hi there"},
            },
        }
    ]


def test_nova_embeds_text_images_and_videos():
    client = embedder(NOVA, NOVA_REPLY)

    response = client.multi_modal_embeddings(
        ["a cat"], [PNG, BMP, "@@"], [MP4], embedding_purpose="query"
    )

    params = [r["singleEmbeddingParams"] for r in client.client.requests]
    assert {p["embeddingPurpose"] for p in params} == {"GENERIC_RETRIEVAL"}
    assert [sorted(p.keys() - {"embeddingPurpose"}) for p in params] == [
        ["text"],
        ["image"],
        ["video"],
    ]
    assert params[1]["image"]["format"] == "png"
    assert params[1]["image"]["source"] == {"bytes": PNG}
    assert params[2]["video"]["format"] == "mp4"
    # an image that cannot be embedded fails on its own, in its own place
    assert response["image"][0]["embedding"] == [0.1, 0.2]
    assert "image/bmp" in response["image"][1]["error"]
    assert response["image"][2]["embedding"] is None
    assert response["image"][2]["error"]


def test_the_token_count_comes_from_the_header_when_the_reply_has_none():
    client = embedder(NOVA, NOVA_REPLY, {"x-amzn-bedrock-input-token-count": "7"})

    assert client.embeddings(["hi there"])["numberOfTokensInPrompt"] == 7


def test_the_token_count_is_estimated_when_bedrock_gives_none():
    client = embedder(COHERE, COHERE_REPLY)

    assert client.embeddings(["hi there"])["numberOfTokensInPrompt"] > 0


@pytest.mark.parametrize("model", [TITAN_TEXT, TITAN_IMAGE])
def test_titan_has_no_purpose_setting(model):
    client = embedder(model, TITAN_REPLY)

    response = client.embeddings(["hi there"], embedding_purpose="query")

    assert client.client.requests == [{"inputText": "hi there"}]
    assert response["numberOfTokensInPrompt"] == 4


def test_titan_multimodal_embeds_images():
    client = embedder(TITAN_IMAGE, TITAN_REPLY)

    response = client.multi_modal_embeddings(["a cat"], [PNG])

    assert client.client.requests == [{"inputText": "a cat"}, {"inputImage": PNG}]
    assert response["image"][0]["embedding"] == [0.1, 0.2]


def test_a_text_model_does_not_embed_images():
    client = embedder(TITAN_TEXT, TITAN_REPLY)

    assert client.multi_modal_embeddings([], [PNG])["implemented"] is False
    assert client.client.requests == []


@pytest.mark.parametrize(
    "settings, purpose, input_type",
    [
        ({}, None, "search_document"),
        ({}, "document", "search_document"),
        ({}, "query", "search_query"),
        ({"cohere_input_type": "classification"}, "query", "classification"),
    ],
)
def test_cohere_input_type(settings, purpose, input_type):
    client = embedder(COHERE, COHERE_REPLY, **settings)

    client.embeddings(["hi there"], embedding_purpose=purpose)

    assert client.client.requests == [{"texts": ["hi there"], "input_type": input_type}]


def test_bad_input_is_refused():
    with pytest.raises(ValueError, match="embedding_purpose must be one of"):
        embedder(COHERE, COHERE_REPLY).embeddings(["hi"], embedding_purpose="other")


@pytest.mark.parametrize(
    "model, reply, message",
    [
        ("amazon.unknown-model", TITAN_REPLY, "Unsupported model name"),
        (COHERE, {}, "No embedding returned"),
    ],
)
def test_a_call_that_fails_gives_an_error_response(model, reply, message):
    response = embedder(model, reply).embeddings(["hi"])

    assert response["messageType"] == "ERROR"
    assert message in response["message"]


def test_a_multi_modal_call_that_fails_gives_an_error_response():
    response = embedder("amazon.unknown-model", TITAN_REPLY).multi_modal_embeddings(
        ["a cat"]
    )

    assert response["messageType"] == "ERROR"
    assert "Unsupported model name" in response["message"]


def test_a_provider_refusal_gives_an_error_response_with_its_status():
    client = embedder(TITAN_TEXT, TITAN_REPLY)
    client.client = DenyingRuntime()

    response = client.embeddings(["hi"])

    # Java logs the message and shows the user only what the status means
    assert response["messageType"] == "ERROR"
    assert response["code"] == 403
    assert "not authorized" in response["message"]


def test_an_input_the_provider_refuses_carries_the_error_response():
    client = embedder(NOVA, NOVA_REPLY)
    client.client = DenyingRuntime()

    response = client.multi_modal_embeddings(["a cat"], [BMP])

    # Java logs the provider's error and gives the input the message a user sees
    assert response["text"][0]["embedding"] is None
    assert response["text"][0]["error"]["messageType"] == "ERROR"
    assert response["text"][0]["error"]["code"] == 403
    # an input that cannot be read keeps its reason as text
    assert "image/bmp" in response["image"][0]["error"]


def test_input_over_the_usage_ceiling_is_refused_before_the_call():
    client = embedder(COHERE, COHERE_REPLY)

    response = client.embeddings(["word " * 300], usage_ceiling={"tokens": 5})

    assert response["reason"] == USAGE_LIMIT_DOES_NOT_FIT
    assert client.client.requests == []
