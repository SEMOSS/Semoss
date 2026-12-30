from typing import Any, List, Optional

import requests

from .abstract_reranker import AbstractReranker, RerankReply
from ..constants import RerankResult


class NvidiaReranker(AbstractReranker):
    """Reranks with a model NVIDIA hosts, or one served by a NIM container.

    Request::

        {
            "model": "nvidia/nemotron-3.5-rerank-8b",
            "query": {"text": "Who wrote it?"},
            "passages": [{"text": "The report was written by Ana."}],
            "truncate": "END"
        }

    Reply, with every passage, best first::

        {
            "rankings": [{"index": 0, "logit": 4.25}],
            "usage": {"prompt_tokens": 18, "total_tokens": 18}
        }

    Each hosted model has its own URL. ``endpoint`` is that URL, or the base URL of
    a NIM container, such as ``http://my-nim:8000/v1``, whose path is ``/ranking``.
    Without one, the URL is that of the hosted model.

    ``truncate`` is END to rank a passage that is longer than the model reads by
    its start, or NONE to refuse it.
    """

    MAX_DOCUMENTS_PER_CALL = 512

    HOSTED_URL = "https://ai.api.nvidia.com/v1/retrieval/{model}/reranking"

    def __init__(
        self,
        model_name: str,
        api_key: Optional[str] = None,
        endpoint: Optional[str] = None,
        truncate: str = "END",
        timeout: float = 120,
        **kwargs: Any,
    ):
        super().__init__(model_name=model_name, **kwargs)
        self.api_key = api_key
        self.url = self._ranking_url(endpoint)
        self.truncate = truncate
        self.timeout = timeout

    def rerank_call(
        self, query: str, documents: List[str], top_n: int, **kwargs: Any
    ) -> RerankReply:
        headers = {"Accept": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        response = requests.post(
            self.url,
            headers=headers,
            json={
                "model": self.model_name,
                "query": {"text": query},
                "passages": [{"text": document} for document in documents],
                "truncate": self.truncate,
            },
            timeout=self.timeout,
        )
        if not response.ok:
            # the response goes with the error, so its status says what went wrong
            raise requests.HTTPError(
                f"The reranking call failed with status {response.status_code}: "
                f"{response.text[:1000]}",
                response=response,
            )
        reply = response.json()
        usage = reply.get("usage") or {}
        return RerankReply(
            results=[
                RerankResult(index=ranking["index"], score=ranking["logit"])
                for ranking in reply.get("rankings", [])
            ],
            prompt_tokens=usage.get("prompt_tokens"),
        )

    def _ranking_url(self, endpoint: Optional[str]) -> str:
        if not endpoint or not endpoint.strip():
            return self.HOSTED_URL.format(model=self.model_name)
        url = endpoint.strip().rstrip("/")
        return url if url.endswith(("/reranking", "/ranking")) else f"{url}/ranking"
