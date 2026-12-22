from typing import Any, List, Optional

from sentence_transformers import CrossEncoder

from .abstract_reranker import AbstractReranker, RerankReply
from ..constants import RerankResult
from ..usage_ceiling import PromptCount


class LocalReranker(AbstractReranker):
    """Reranks with a cross-encoder that runs in this process, so it needs no
    provider and no API key.

    ``model_name`` is a Hugging Face repository, such as
    ``cross-encoder/ms-marco-MiniLM-L6-v2``, which is downloaded the first time it
    is used, or the path of a folder with the model's files.

    ``device`` is where the model runs, such as "cpu", "mps" or "cuda:0". Without
    one, the model runs on the machine's GPU when it has one.

    ``max_length`` is the most tokens the model reads of a query and a document
    together, and is the model's own maximum by default. A longer document is
    ranked by its start.
    """

    def __init__(
        self,
        model_name: str,
        device: Optional[str] = None,
        max_length: Optional[int] = None,
        **kwargs: Any,
    ):
        super().__init__(model_name=model_name, **kwargs)
        self.model = CrossEncoder(model_name, device=device, max_length=max_length)
        # a reranker gives each pair one score; a classifier gives one per label
        if self.model.num_labels != 1:
            raise ValueError(
                f"{model_name} is not a reranking model: it gives "
                f"{self.model.num_labels} scores for each document"
            )

    def rerank_call(
        self, query: str, documents: List[str], top_n: int, **kwargs: Any
    ) -> RerankReply:
        scores = self.model.predict(
            [(query, document) for document in documents], show_progress_bar=False
        )
        return RerankReply(
            results=[
                RerankResult(index=index, score=float(score))
                for index, score in enumerate(scores)
            ]
        )

    def count_rerank_tokens(self, query: str, documents: List[str]) -> PromptCount:
        """Count what the model reads: the query with each document, cut to the
        model's maximum."""
        pairs = self.model.tokenizer(
            [query] * len(documents),
            documents,
            truncation=True,
            max_length=self.model.max_seq_length,
        )
        return PromptCount(
            tokens=sum(len(ids) for ids in pairs["input_ids"]), estimated=False
        )
