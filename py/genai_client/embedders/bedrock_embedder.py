import json
from typing import Any, Dict, List, Optional

import boto3.session

from .abstract_embedder import AbstractEmbedder
from .bedrock_embedding_models import (
    BedrockEmbeddingModel,
    EmbeddingReply,
    find_embedding_model,
)
from .media_inputs import (
    normalize_modality,
    resolve_image_bytes,
    resolve_video_bytes,
)
from ..constants import (
    EMBEDDING_PURPOSE,
    EmbeddingPurpose,
    EmbeddingsModelEngineResponse,
    MultiModalEmbeddingItem,
    MultiModalEmbeddingsResponse,
)
from ..usage_ceiling import IMAGE_TOKENS_ESTIMATE, USAGE_CEILING

# the header Bedrock sends with the tokens a call read
INPUT_TOKENS_HEADER = "x-amzn-bedrock-input-token-count"


class BedrockEmbedder(AbstractEmbedder):
    """Embeds with the Amazon Titan, Amazon Nova and Cohere models on Bedrock.

    Each input is its own ``InvokeModel`` call. ``cohere_input_type`` sets the
    ``input_type`` of every Cohere call; without it, the call's
    ``embedding_purpose`` sets it.
    """

    USES_EMBEDDING_PURPOSE = True

    def __init__(
        self,
        model_name: Optional[str] = None,
        modelId: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        region: Optional[str] = None,
        cohere_input_type: Optional[str] = None,
        **kwargs,
    ) -> None:
        if model_name:
            self.model_name = model_name
        elif modelId:
            self.model_name = modelId
        else:
            raise ValueError("Either model_name or modelId must be provided")

        super().__init__(
            model_name=self.model_name,
            **kwargs,
        )

        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.service_name = "bedrock-runtime"
        self.cohere_input_type = cohere_input_type

        session = boto3.session.Session(
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
            region_name=self.region,
        )

        self.client = session.client(self.service_name)

    def embeddings_call(
        self,
        strings_to_embed: List[str],
        prefix: str = "",
        embedding_purpose: Optional[EmbeddingPurpose] = None,
    ) -> EmbeddingsModelEngineResponse:
        model = self._embedding_model()
        embeddings = []
        total_prompt_tokens = 0

        for text in strings_to_embed:
            reply = self._invoke(model, model.text_request(text, embedding_purpose))
            embeddings.append(reply.embedding)
            total_prompt_tokens += self._text_tokens(reply, text)

        return EmbeddingsModelEngineResponse(
            response=embeddings,
            prompt_tokens=total_prompt_tokens,
            response_tokens=0,
        )

    def multi_modal_embeddings(
        self,
        text: Optional[List[str]] = None,
        image: Optional[List[str]] = None,
        video: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> Dict:
        """Embed text, images and videos, each input on its own.

        An input that cannot be read or embedded has an ``error`` in its place, and
        the others are still embedded.
        """
        model = self._embedding_model()
        if not model.MULTI_MODAL:
            return super().multi_modal_embeddings(text, image, video, **kwargs)
        # an input that does not fit the ceiling is refused before AWS is called
        refused = self.multi_modal_input_error(
            kwargs.pop(USAGE_CEILING, None), text, image, video
        )
        if refused is not None:
            return refused

        purpose = EmbeddingPurpose.from_value(kwargs.pop(EMBEDDING_PURPOSE, None))
        total_prompt_tokens = 0

        def embed(inputs, request_for, tokens_for) -> List[MultiModalEmbeddingItem]:
            nonlocal total_prompt_tokens
            items, requests, pending = normalize_modality(inputs, request_for)
            for position, request in zip(pending, requests):
                try:
                    reply = self._invoke(model, request)
                except Exception as e:
                    items[position].error = str(e)
                    continue
                items[position].embedding = reply.embedding
                items[position].truncated = reply.truncated
                total_prompt_tokens += tokens_for(reply, inputs[position])
            return items

        response = MultiModalEmbeddingsResponse(
            text=embed(
                text,
                lambda value: model.text_request(value, purpose, mixed_media=True),
                self._text_tokens,
            ),
            image=embed(
                image,
                lambda value: model.image_request(*resolve_image_bytes(value), purpose),
                self._media_tokens,
            ),
            video=embed(
                video,
                lambda value: model.video_request(*resolve_video_bytes(value), purpose),
                self._media_tokens,
            ),
        )
        response.prompt_tokens = total_prompt_tokens
        return response.model_dump()

    def _embedding_model(self) -> BedrockEmbeddingModel:
        return find_embedding_model(self.model_name, self.cohere_input_type)

    def _invoke(
        self, model: BedrockEmbeddingModel, request: Dict[str, Any]
    ) -> EmbeddingReply:
        """Embed one input, with the token count of the reply, or else of its
        headers."""
        response = self.client.invoke_model(
            modelId=self.model_name, body=json.dumps(request, ensure_ascii=False)
        )
        reply = model.read_reply(json.loads(response["body"].read()))
        if reply.tokens is not None:
            return reply
        headers = response.get("ResponseMetadata", {}).get("HTTPHeaders", {})
        tokens = headers.get(INPUT_TOKENS_HEADER)
        return EmbeddingReply(
            embedding=reply.embedding,
            tokens=int(tokens) if tokens is not None else None,
            truncated=reply.truncated,
        )

    def _text_tokens(self, reply: EmbeddingReply, text: str) -> int:
        """The tokens a text used, estimated when AWS does not say."""
        if reply.tokens is not None:
            return reply.tokens
        return self.count_embedding_tokens([text]).tokens

    def _media_tokens(self, reply: EmbeddingReply, media: str) -> int:
        """The tokens an image or a video used, estimated when AWS does not say."""
        return reply.tokens if reply.tokens is not None else IMAGE_TOKENS_ESTIMATE

    def _get_tokenizer(self, init_args):
        return None
