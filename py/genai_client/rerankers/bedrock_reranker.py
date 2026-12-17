from typing import Any, Dict, List, Optional

import boto3.session

from .abstract_reranker import AbstractReranker, RerankReply
from ..constants import RerankResult


class BedrockReranker(AbstractReranker):
    """Reranks with the Amazon and Cohere rerank models on Bedrock.

    Request, the ``Rerank`` operation of ``bedrock-agent-runtime``::

        {
            "queries": [{"type": "TEXT", "textQuery": {"text": "Who wrote it?"}}],
            "sources": [
                {
                    "type": "INLINE",
                    "inlineDocumentSource": {
                        "type": "TEXT",
                        "textDocument": {"text": "The report was written by Ana."}
                    }
                }
            ],
            "rerankingConfiguration": {
                "type": "BEDROCK_RERANKING_MODEL",
                "bedrockRerankingConfiguration": {
                    "numberOfResults": 1,
                    "modelConfiguration": {
                        "modelArn": "arn:aws:bedrock:us-west-2::foundation-model/amazon.rerank-v1:0"
                    }
                }
            }
        }

    Reply::

        {"results": [{"index": 0, "relevanceScore": 0.94}]}

    A reply with a ``nextToken`` has more results, which the same request with that
    token returns. The reply does not say how many tokens were read.
    """

    MAX_DOCUMENTS_PER_CALL = 1000

    # the longest text Bedrock takes for a document
    MAX_DOCUMENT_CHARACTERS = 32_000

    def __init__(
        self,
        model_name: Optional[str] = None,
        modelId: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        region: Optional[str] = None,
        **kwargs: Any,
    ):
        super().__init__(model_name=model_name or modelId, **kwargs)
        session = boto3.session.Session(
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
        )
        self.client = session.client("bedrock-agent-runtime")
        self.model_arn = self._model_arn()

    def rerank_call(
        self, query: str, documents: List[str], top_n: int, **kwargs: Any
    ) -> RerankReply:
        request: Dict[str, Any] = {
            "queries": [{"type": "TEXT", "textQuery": {"text": query}}],
            "sources": [self._source(document) for document in documents],
            "rerankingConfiguration": {
                "type": "BEDROCK_RERANKING_MODEL",
                "bedrockRerankingConfiguration": {
                    "numberOfResults": top_n,
                    "modelConfiguration": {"modelArn": self.model_arn},
                },
            },
        }
        results: List[RerankResult] = []
        while True:
            reply = self.client.rerank(**request)
            results.extend(
                RerankResult(index=result["index"], score=result["relevanceScore"])
                for result in reply.get("results", [])
            )
            next_token = reply.get("nextToken")
            if not next_token or len(results) >= top_n:
                return RerankReply(results=results)
            request["nextToken"] = next_token

    def _source(self, document: str) -> Dict[str, Any]:
        """A document as Bedrock takes it. One that is too long is ranked by its
        start, so it does not fail the whole call."""
        return {
            "type": "INLINE",
            "inlineDocumentSource": {
                "type": "TEXT",
                "textDocument": {"text": document[: self.MAX_DOCUMENT_CHARACTERS]},
            },
        }

    def _model_arn(self) -> str:
        """The model's ARN, made from the model id in the engine's region."""
        if self.model_name.startswith("arn:"):
            return self.model_name
        meta = self.client.meta
        return (
            f"arn:{meta.partition}:bedrock:{meta.region_name}"
            f"::foundation-model/{self.model_name}"
        )
