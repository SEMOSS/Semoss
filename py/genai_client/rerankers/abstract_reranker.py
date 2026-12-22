from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from ..constants import RerankModelEngineResponse, RerankResult
from ..text_generation.model_engine_exception import (
    provider_error_response,
    usage_limit_error_response,
)
from ..usage_ceiling import (
    USAGE_CEILING,
    PromptCount,
    UsageCeiling,
    UsageLimitDoesNotFitError,
    count_texts_with_tokenizer,
)


@dataclass(frozen=True)
class RerankReply:
    """What a provider replied to one request: a score for each document it ranked,
    and the tokens it read, or None when it does not say."""

    results: List[RerankResult]
    prompt_tokens: Optional[int] = None


class AbstractReranker(ABC):
    """Orders documents by how well each one answers a query.

    A vector search finds documents by comparing vectors made without knowing the
    question. A reranker reads the question and each document together, so it
    orders a short list of found documents more precisely.
    """

    # the most documents a provider takes in one request
    MAX_DOCUMENTS_PER_CALL = 500

    def __init__(self, model_name: str, **kwargs: Any):
        if not model_name:
            raise ValueError("A model name must be provided")
        self.model_name = model_name

    @abstractmethod
    def rerank_call(
        self, query: str, documents: List[str], top_n: int, **kwargs: Any
    ) -> RerankReply:
        """Score one request's documents against the query.

        ``top_n`` is the most results the caller uses, and never more than there
        are documents. A provider that always scores every document ignores it.
        """

    def rerank(
        self,
        query: str,
        documents: List[str],
        top_n: Optional[int] = None,
        **kwargs: Any,
    ) -> Dict:
        """Return the ``top_n`` documents that match the query best, best first, or
        all of them without a ``top_n``.

        Each result has the document's ``index`` in ``documents`` and its ``score``.
        A blank document matches nothing, so it is never in the results. A request
        the provider fails gives its error response in place of the results.
        """
        ceiling = UsageCeiling.from_value(kwargs.pop(USAGE_CEILING, None))
        self._check_input(query, documents, top_n)
        positions = [i for i, document in enumerate(documents) if document.strip()]
        if not positions:
            return RerankModelEngineResponse().model_dump()
        ranked = [documents[position] for position in positions]
        # nothing is written, so the whole input must fit the ceiling; one that does
        # not is refused before the provider is called, so nothing is billed
        if ceiling is not None:
            try:
                ceiling.require_input_fits(self.count_rerank_tokens(query, ranked))
            except UsageLimitDoesNotFitError as e:
                return usage_limit_error_response(e, type(self).__name__, self.model_name)

        wanted = len(ranked) if top_n is None else min(top_n, len(ranked))
        results: List[RerankResult] = []
        prompt_tokens = 0
        # a document's score depends on the query and itself only, so the scores of
        # several requests make one ranking
        for start in range(0, len(ranked), self.MAX_DOCUMENTS_PER_CALL):
            batch = ranked[start : start + self.MAX_DOCUMENTS_PER_CALL]
            try:
                reply = self.rerank_call(
                    query, batch, min(wanted, len(batch)), **kwargs
                )
            except Exception as e:
                return self._provider_error(e)
            for result in reply.results:
                if not 0 <= result.index < len(batch):
                    raise ValueError(
                        f"The model ranked document {result.index} of {len(batch)}"
                    )
                results.append(
                    RerankResult(
                        index=positions[start + result.index], score=result.score
                    )
                )
            prompt_tokens += (
                reply.prompt_tokens
                if reply.prompt_tokens is not None
                else self.count_rerank_tokens(query, batch).tokens
            )

        # documents with the same score stay in the order they were sent
        results.sort(key=lambda result: (-result.score, result.index))
        return RerankModelEngineResponse(
            response=results[:wanted], prompt_tokens=prompt_tokens
        ).model_dump()

    def _provider_error(self, error: Exception) -> Dict:
        """The error response of a request the provider failed. The error is read
        by its kind, or by the HTTP status it carries."""
        return provider_error_response(error, type(self).__name__, self.model_name)

    def count_rerank_tokens(self, query: str, documents: List[str]) -> PromptCount:
        """Estimate the input. The model reads the query with each document, so the
        query counts once for each."""
        query_tokens = count_texts_with_tokenizer(None, [query]).tokens
        document_tokens = count_texts_with_tokenizer(None, documents).tokens
        return PromptCount(
            tokens=query_tokens * len(documents) + document_tokens, estimated=True
        )

    @staticmethod
    def _check_input(query: str, documents: List[str], top_n: Optional[int]) -> None:
        if not isinstance(query, str) or not query.strip():
            raise ValueError("A query is required to rerank documents")
        if not isinstance(documents, list) or not all(
            isinstance(document, str) for document in documents
        ):
            raise ValueError("The documents to rerank must be a list of strings")
        if top_n is not None and top_n < 1:
            raise ValueError("The number of documents to return must be at least 1")
