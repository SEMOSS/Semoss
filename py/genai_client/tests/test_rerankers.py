"""Offline checks of the reranking requests and replies; no model calls."""

from types import SimpleNamespace

import pytest
import requests
from botocore.stub import Stubber

from gaas_gpt_model import ModelEngine
from genai_client.constants import RerankResult
from genai_client.rerankers.abstract_reranker import AbstractReranker, RerankReply
from genai_client.rerankers.bedrock_reranker import BedrockReranker
from genai_client.rerankers.nvidia_reranker import NvidiaReranker
from genai_client.usage_ceiling import USAGE_LIMIT_DOES_NOT_FIT


class LengthReranker(AbstractReranker):
    """Scores each document by its length, two documents to a request."""

    MAX_DOCUMENTS_PER_CALL = 2

    def __init__(self, prompt_tokens=None):
        super().__init__(model_name="length")
        self.prompt_tokens = prompt_tokens
        self.calls = []

    def rerank_call(self, query, documents, top_n, **kwargs):
        self.calls.append((documents, top_n))
        return RerankReply(
            results=[
                RerankResult(index=index, score=len(document))
                for index, document in enumerate(documents)
            ],
            prompt_tokens=self.prompt_tokens,
        )


def indices(response):
    return [result["index"] for result in response["response"]]


def test_the_batches_make_one_ranking():
    reranker = LengthReranker(prompt_tokens=10)

    response = reranker.rerank("q", ["a", "aaaa", "aa", "aaaaa", "aaa"], top_n=3)

    assert indices(response) == [3, 1, 4]
    assert reranker.calls == [(["a", "aaaa"], 2), (["aa", "aaaaa"], 2), (["aaa"], 1)]
    assert response["numberOfTokensInPrompt"] == 30


def test_every_document_is_returned_without_a_limit():
    assert indices(LengthReranker().rerank("q", ["a", "aaa", "aa"])) == [1, 2, 0]


def test_documents_with_the_same_score_keep_their_order():
    assert indices(LengthReranker().rerank("q", ["b", "a", "c"])) == [0, 1, 2]


def test_a_blank_document_is_left_out_and_the_others_keep_their_index():
    reranker = LengthReranker()

    assert indices(reranker.rerank("q", ["", "a", " ", "aa"])) == [3, 1]
    assert reranker.calls == [(["a", "aa"], 2)]


def test_only_blank_documents_make_no_call():
    reranker = LengthReranker()

    assert reranker.rerank("q", ["", " "])["response"] == []
    assert reranker.calls == []


def test_tokens_are_estimated_when_the_provider_gives_none():
    assert LengthReranker().rerank("q", ["a", "b"])["numberOfTokensInPrompt"] > 0


def test_input_over_the_usage_ceiling_is_refused_before_the_call():
    reranker = LengthReranker()

    response = reranker.rerank("q", ["word " * 300], usage_ceiling={"tokens": 5})

    assert response["reason"] == USAGE_LIMIT_DOES_NOT_FIT
    assert reranker.calls == []


@pytest.mark.parametrize(
    "query, documents, top_n", [(" ", ["a"], 1), ("q", "a", 1), ("q", ["a"], 0)]
)
def test_bad_input_is_refused(query, documents, top_n):
    with pytest.raises(ValueError):
        LengthReranker().rerank(query, documents, top_n)


def bedrock(model="amazon.rerank-v1:0", region="us-west-2"):
    return BedrockReranker(modelId=model, access_key="a", secret_key="b", region=region)


def test_the_bedrock_model_arn_is_for_the_region():
    assert (
        bedrock().model_arn
        == "arn:aws:bedrock:us-west-2::foundation-model/amazon.rerank-v1:0"
    )
    assert (
        bedrock("cohere.rerank-v3-5:0", "us-gov-west-1").model_arn
        == "arn:aws-us-gov:bedrock:us-gov-west-1::foundation-model/cohere.rerank-v3-5:0"
    )


def test_bedrock_request_and_pages():
    reranker = bedrock()
    request = {
        "queries": [{"type": "TEXT", "textQuery": {"text": "Who wrote it?"}}],
        "sources": [
            {
                "type": "INLINE",
                "inlineDocumentSource": {
                    "type": "TEXT",
                    "textDocument": {"text": text},
                },
            }
            for text in ("The sky is blue.", "Ana wrote it.")
        ],
        "rerankingConfiguration": {
            "type": "BEDROCK_RERANKING_MODEL",
            "bedrockRerankingConfiguration": {
                "numberOfResults": 2,
                "modelConfiguration": {"modelArn": reranker.model_arn},
            },
        },
    }
    # the stub also checks each request against the service's own definition
    with Stubber(reranker.client) as stub:
        stub.add_response(
            "rerank",
            {"results": [{"index": 1, "relevanceScore": 0.75}], "nextToken": "more"},
            request,
        )
        stub.add_response(
            "rerank",
            {"results": [{"index": 0, "relevanceScore": 0.25}]},
            {**request, "nextToken": "more"},
        )
        response = reranker.rerank(
            "Who wrote it?", ["The sky is blue.", "Ana wrote it."]
        )
        stub.assert_no_pending_responses()

    assert response["response"] == [
        {"index": 1, "score": 0.75},
        {"index": 0, "score": 0.25},
    ]


def test_a_bedrock_refusal_gives_an_error_response_with_its_status():
    reranker = bedrock()
    with Stubber(reranker.client) as stub:
        stub.add_client_error(
            "rerank",
            service_error_code="AccessDeniedException",
            service_message="User: arn:aws:iam::111122223333:user/ExampleUser is not "
            "authorized to perform: bedrock:Rerank",
            http_status_code=403,
        )
        response = reranker.rerank("q", ["a"])

    # Java logs the message and shows the user only what the status means
    assert response["messageType"] == "ERROR"
    assert response["code"] == 403
    assert "not authorized" in response["message"]


def test_bedrock_ranks_a_long_document_by_its_start():
    source = bedrock()._source("a" * 40_000)

    assert len(source["inlineDocumentSource"]["textDocument"]["text"]) == 32_000


def fake_post(monkeypatch, reply, status=200):
    calls = []

    def post(url, headers, json, timeout):
        calls.append((url, headers, json))
        return SimpleNamespace(
            ok=status < 400, status_code=status, text=str(reply), json=lambda: reply
        )

    monkeypatch.setattr(requests, "post", post)
    return calls


def test_nvidia_request_and_reply(monkeypatch):
    calls = fake_post(
        monkeypatch,
        {
            "rankings": [{"index": 1, "logit": 2.5}, {"index": 0, "logit": -7}],
            "usage": {"prompt_tokens": 9, "total_tokens": 9},
        },
    )

    response = NvidiaReranker("nvidia/m", api_key="k").rerank("q", ["a", "b"], top_n=1)

    assert response["response"] == [{"index": 1, "score": 2.5}]
    assert response["numberOfTokensInPrompt"] == 9
    ((url, headers, body),) = calls
    assert url == "https://ai.api.nvidia.com/v1/retrieval/nvidia/m/reranking"
    assert headers["Authorization"] == "Bearer k"
    assert body == {
        "model": "nvidia/m",
        "query": {"text": "q"},
        "passages": [{"text": "a"}, {"text": "b"}],
        "truncate": "END",
    }


@pytest.mark.parametrize(
    "endpoint, url",
    [
        ("http://nim:8000/v1", "http://nim:8000/v1/ranking"),
        ("http://nim:8000/v1/ranking/", "http://nim:8000/v1/ranking"),
        ("https://host/retrieval/m/reranking", "https://host/retrieval/m/reranking"),
    ],
)
def test_the_nvidia_endpoint_is_a_base_url_or_the_ranking_url(endpoint, url):
    assert NvidiaReranker("m", endpoint=endpoint).url == url


def test_an_nvidia_error_gives_an_error_response_with_its_status(monkeypatch):
    fake_post(monkeypatch, "no such model", status=404)

    response = NvidiaReranker("nvidia/m").rerank("q", ["a"])

    assert response["messageType"] == "ERROR"
    assert response["code"] == 404
    assert "status 404: no such model" in response["message"]


class FakeCrossEncoder:
    """Scores a pair by its document's length, as a cross-encoder with one score."""

    num_labels = 1
    max_seq_length = 8

    def __init__(self, model_name, device=None, max_length=None):
        self.settings = (model_name, device, max_length)
        self.pairs = []

    def predict(self, pairs, show_progress_bar):
        self.pairs.extend(pairs)
        return [len(document) for _, document in pairs]

    def tokenizer(self, queries, documents, truncation, max_length):
        texts = [query + document for query, document in zip(queries, documents)]
        return {"input_ids": [list(text)[:max_length] for text in texts]}


@pytest.fixture
def local_reranker(monkeypatch):
    # sentence-transformers needs torch, which an install can leave out
    pytest.importorskip("torch")
    from genai_client.rerankers import local_reranker

    monkeypatch.setattr(local_reranker, "CrossEncoder", FakeCrossEncoder)
    return local_reranker


def test_a_local_model_scores_the_query_with_each_document(local_reranker):
    reranker = local_reranker.LocalReranker("org/small", device="cpu", max_length=8)

    response = reranker.rerank("q", ["a", "a" * 20], top_n=1)

    assert response["response"] == [{"index": 1, "score": 20}]
    assert reranker.model.settings == ("org/small", "cpu", 8)
    assert reranker.model.pairs == [("q", "a"), ("q", "a" * 20)]
    # 2 for the first pair, and the second cut to the 8 the model reads
    assert response["numberOfTokensInPrompt"] == 10


def test_a_local_model_that_classifies_is_refused(monkeypatch, local_reranker):
    monkeypatch.setattr(FakeCrossEncoder, "num_labels", 3)

    with pytest.raises(ValueError, match="org/nli is not a reranking model"):
        local_reranker.LocalReranker("org/nli")


def test_the_model_engine_wrapper_reranks():
    engine = ModelEngine(model_engine_class="LOCAL", model_engine=LengthReranker())

    (response,) = engine.rerank(query="q", documents=["a", "aaa", "aa"], top_n=2)

    assert indices(response) == [1, 2]


class FailingReranker(LengthReranker):
    """Fails every request, as a provider that is down does."""

    def rerank_call(self, query, documents, top_n, **kwargs):
        raise RuntimeError("the provider failed")


def test_the_model_engine_wrapper_raises_a_provider_error():
    engine = ModelEngine(model_engine_class="LOCAL", model_engine=FailingReranker())

    with pytest.raises(Exception, match="the provider failed"):
        engine.rerank(query="q", documents=["a"])
