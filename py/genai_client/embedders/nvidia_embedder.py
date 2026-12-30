from typing import List, Optional

from .openai_embedder import OpenAiEmbedder
from ..constants import EmbeddingPurpose, EmbeddingsModelEngineResponse


class NvidiaEmbedder(OpenAiEmbedder):
    """Embeds with a model NVIDIA hosts, or one served by a NIM container.

    The API is OpenAI's with two more fields. ``input_type`` says whether the
    inputs are the passages to search or the query that searches them, which the
    retrieval models require. ``truncate`` is END to embed the start of an input
    that is longer than the model reads, or NONE to refuse it.

    Request, to ``<base_url>/embeddings``::

        {
            "model": "nvidia/embed-qa-4",
            "input": ["What is in the report?"],
            "encoding_format": "float",
            "input_type": "query",
            "truncate": "END"
        }

    Reply::

        {
            "object": "list",
            "data": [{"object": "embedding", "index": 0, "embedding": [0.01, -0.02]}],
            "model": "nvidia/embed-qa-4",
            "usage": {"prompt_tokens": 8, "total_tokens": 8}
        }
    """

    USES_EMBEDDING_PURPOSE = True

    DEFAULT_BASE_URL = "https://integrate.api.nvidia.com/v1"

    # how many inputs are sent in one request
    BATCH_SIZE = 50

    def __init__(
        self,
        model_name: str,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        truncate: str = "END",
        **kwargs,
    ):
        self.truncate = truncate
        super().__init__(
            model_name=model_name,
            # the OpenAI client needs a key, which a NIM container may not
            api_key=api_key or "not-needed",
            base_url=base_url or self.DEFAULT_BASE_URL,
            **kwargs,
        )

    def embeddings_call(
        self,
        strings_to_embed: List[str],
        prefix: str = "",
        embedding_purpose: Optional[EmbeddingPurpose] = None,
        **kwargs,
    ) -> EmbeddingsModelEngineResponse:
        input_type = (
            "query" if embedding_purpose is EmbeddingPurpose.QUERY else "passage"
        )
        embeddings: List[List[float]] = []
        total_prompt_tokens = 0

        for start in range(0, len(strings_to_embed), self.BATCH_SIZE):
            batch = strings_to_embed[start : start + self.BATCH_SIZE]
            reply = self.client.embeddings.create(
                model=self.model_name,
                input=batch,
                encoding_format="float",
                extra_body={"input_type": input_type, "truncate": self.truncate},
            )
            vectors = sorted(reply.data, key=lambda vector: vector.index)
            embeddings.extend(vector.embedding for vector in vectors)
            total_prompt_tokens += (
                reply.usage.prompt_tokens
                if reply.usage
                else self.count_embedding_tokens(batch).tokens
            )

        return EmbeddingsModelEngineResponse(
            response=embeddings, prompt_tokens=total_prompt_tokens, response_tokens=0
        )
