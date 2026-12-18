"""Offline checks of the NVIDIA embedding requests; no model calls."""

from types import SimpleNamespace

import pytest

from genai_client.embedders.nvidia_embedder import NvidiaEmbedder
from genai_client.embedders.openai_embedder import OpenAiEmbedder


class FakeEmbeddings:
    """Embeds each text as its position in the request and keeps the requests."""

    def __init__(self):
        self.requests = []

    def create(self, **request):
        self.requests.append(request)
        return SimpleNamespace(
            data=[
                SimpleNamespace(index=index, embedding=[float(index)])
                for index in range(len(request["input"]))
            ],
            usage=SimpleNamespace(prompt_tokens=3),
        )


def with_fake_client(embedder):
    embedder.client = SimpleNamespace(embeddings=FakeEmbeddings())
    return embedder


def test_the_hosted_api_is_the_default():
    embedder = NvidiaEmbedder(model_name="nvidia/embed-qa-4", api_key="k")
    assert str(embedder.client.base_url) == "https://integrate.api.nvidia.com/v1/"

    embedder = NvidiaEmbedder(
        model_name="nvidia/embed-qa-4", api_key="EMPTY", base_url="http://nim:8000/v1"
    )
    assert str(embedder.client.base_url) == "http://nim:8000/v1/"


@pytest.mark.parametrize(
    "purpose, input_type",
    [(None, "passage"), ("document", "passage"), ("query", "query")],
)
def test_the_purpose_sets_the_input_type(purpose, input_type):
    embedder = with_fake_client(NvidiaEmbedder("nvidia/embed-qa-4", api_key="k"))

    embedder.embeddings(["hi there"], embedding_purpose=purpose)

    (request,) = embedder.client.embeddings.requests
    assert request["model"] == "nvidia/embed-qa-4"
    assert request["input"] == ["hi there"]
    assert request["extra_body"] == {"input_type": input_type, "truncate": "END"}


def test_many_texts_are_sent_in_batches():
    embedder = with_fake_client(NvidiaEmbedder("nvidia/embed-qa-4", api_key="k"))

    response = embedder.embeddings(["hi"] * 60)

    requests = embedder.client.embeddings.requests
    assert [len(request["input"]) for request in requests] == [50, 10]
    assert len(response["response"]) == 60
    assert response["response"][50] == [0.0]
    assert response["numberOfTokensInPrompt"] == 6


def test_an_openai_model_is_not_sent_a_purpose():
    embedder = with_fake_client(
        OpenAiEmbedder(model_name="text-embedding-3-small", api_key="k")
    )

    embedder.embeddings(["hi there"], embedding_purpose="query")

    assert embedder.client.embeddings.requests == [
        {"model": "text-embedding-3-small", "input": ["hi there"]}
    ]
