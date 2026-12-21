"""The embedding models of Amazon Bedrock, one class per request format.

Every Bedrock embedding model is called with the same ``InvokeModel`` operation,
but each family has its own JSON body and reply. A class here writes the body for
one input and reads its reply, and ``find_embedding_model`` picks the class from
the model id.
"""

import base64
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from ..constants import EmbeddingPurpose


@dataclass(frozen=True)
class EmbeddingReply:
    """The vector of one input.

    ``tokens`` is None when the reply does not say how many tokens it used, and
    ``truncated`` is None when it does not say whether the input was cut.
    """

    embedding: List[float]
    tokens: Optional[int] = None
    truncated: Optional[bool] = None


class BedrockEmbeddingModel(ABC):
    """The request and reply format of one family of embedding models."""

    # the part of a model id that names the family, after any region prefix
    MODEL_ID_PART: str
    # whether the family embeds images as well as text
    MULTI_MODAL = False

    @abstractmethod
    def text_request(
        self,
        text: str,
        purpose: Optional[EmbeddingPurpose] = None,
        mixed_media: bool = False,
    ) -> Dict[str, Any]:
        """The body that embeds a text.

        ``mixed_media`` is True when the vectors it is compared with may come from
        images or videos as well as text.
        """

    def image_request(
        self, image: bytes, mime_type: str, purpose: Optional[EmbeddingPurpose] = None
    ) -> Dict[str, Any]:
        """The body that embeds an image."""
        raise ValueError("This model does not embed images.")

    def video_request(
        self, video: bytes, mime_type: str, purpose: Optional[EmbeddingPurpose] = None
    ) -> Dict[str, Any]:
        """The body that embeds a video."""
        raise ValueError("This model does not embed videos.")

    @abstractmethod
    def read_reply(self, reply: Dict[str, Any]) -> EmbeddingReply:
        """Read the vector, and what the reply says about the input."""


class TitanTextEmbeddingModel(BedrockEmbeddingModel):
    """Amazon Titan Text Embeddings.

    Request::

        {"inputText": "What is in the report?"}

    Reply::

        {"embedding": [0.01, -0.02], "inputTextTokenCount": 6}
    """

    MODEL_ID_PART = "amazon.titan-embed-text"

    def text_request(
        self,
        text: str,
        purpose: Optional[EmbeddingPurpose] = None,
        mixed_media: bool = False,
    ) -> Dict[str, Any]:
        return {"inputText": text}

    def read_reply(self, reply: Dict[str, Any]) -> EmbeddingReply:
        return EmbeddingReply(
            embedding=_vector(reply.get("embedding")),
            tokens=reply.get("inputTextTokenCount"),
        )


class TitanMultiModalEmbeddingModel(TitanTextEmbeddingModel):
    """Amazon Titan Multimodal Embeddings, for text and images.

    Request for an image::

        {"inputImage": "<base64>"}

    Text is sent, and the reply read, as for Amazon Titan Text Embeddings.
    """

    MODEL_ID_PART = "amazon.titan-embed-image"
    MULTI_MODAL = True

    def image_request(
        self, image: bytes, mime_type: str, purpose: Optional[EmbeddingPurpose] = None
    ) -> Dict[str, Any]:
        return {"inputImage": _base64(image)}


class NovaMultiModalEmbeddingModel(BedrockEmbeddingModel):
    """Amazon Nova Multimodal Embeddings, for text, images and short videos.

    Request for a text::

        {
            "schemaVersion": "nova-multimodal-embed-v1",
            "taskType": "SINGLE_EMBEDDING",
            "singleEmbeddingParams": {
                "embeddingPurpose": "GENERIC_INDEX",
                "text": {"truncationMode": "END", "value": "What is in the report?"}
            }
        }

    An image or a video takes the place of ``text``::

        "image": {
            "detailLevel": "STANDARD_IMAGE",
            "format": "png",
            "source": {"bytes": "<base64>"}
        }

        "video": {
            "format": "mp4",
            "embeddingMode": "AUDIO_VIDEO_COMBINED",
            "source": {"bytes": "<base64>"}
        }

    Reply::

        {"embeddings": [{"embeddingType": "TEXT", "embedding": [0.01, -0.02]}]}

    The entry also has a ``truncatedCharLength`` when the text was cut.
    """

    MODEL_ID_PART = "multimodal-embeddings"
    MULTI_MODAL = True

    _IMAGE_FORMATS = {
        "image/png": "png",
        "image/jpeg": "jpeg",
        "image/jpg": "jpeg",
        "image/gif": "gif",
        "image/webp": "webp",
    }
    _VIDEO_FORMATS = {
        "video/mp4": "mp4",
        "video/mov": "mov",
        "video/quicktime": "mov",
        "video/x-matroska": "mkv",
        "video/webm": "webm",
        "video/x-flv": "flv",
        "video/mpeg": "mpeg",
        "video/wmv": "wmv",
        "video/x-ms-wmv": "wmv",
        "video/3gpp": "3gp",
    }

    def text_request(
        self,
        text: str,
        purpose: Optional[EmbeddingPurpose] = None,
        mixed_media: bool = False,
    ) -> Dict[str, Any]:
        return self._request(
            purpose, mixed_media, text={"truncationMode": "END", "value": text}
        )

    def image_request(
        self, image: bytes, mime_type: str, purpose: Optional[EmbeddingPurpose] = None
    ) -> Dict[str, Any]:
        return self._request(
            purpose,
            True,
            image={
                "detailLevel": "STANDARD_IMAGE",
                "format": _format(mime_type, self._IMAGE_FORMATS, "an image"),
                "source": {"bytes": _base64(image)},
            },
        )

    def video_request(
        self, video: bytes, mime_type: str, purpose: Optional[EmbeddingPurpose] = None
    ) -> Dict[str, Any]:
        return self._request(
            purpose,
            True,
            video={
                "format": _format(mime_type, self._VIDEO_FORMATS, "a video"),
                "embeddingMode": "AUDIO_VIDEO_COMBINED",
                "source": {"bytes": _base64(video)},
            },
        )

    def _request(
        self, purpose: Optional[EmbeddingPurpose], mixed_media: bool, **content: Any
    ) -> Dict[str, Any]:
        # GENERIC_INDEX is for anything that will be searched, whatever its
        # modality; a query names what it searches through instead
        embedding_purpose = "GENERIC_INDEX"
        if purpose is EmbeddingPurpose.QUERY:
            embedding_purpose = "GENERIC_RETRIEVAL" if mixed_media else "TEXT_RETRIEVAL"
        return {
            "schemaVersion": "nova-multimodal-embed-v1",
            "taskType": "SINGLE_EMBEDDING",
            "singleEmbeddingParams": {
                "embeddingPurpose": embedding_purpose,
                **content,
            },
        }

    def read_reply(self, reply: Dict[str, Any]) -> EmbeddingReply:
        entries = reply.get("embeddings") or [{}]
        return EmbeddingReply(
            embedding=_vector(entries[0].get("embedding")),
            truncated=entries[0].get("truncatedCharLength") is not None,
        )


class CohereEmbeddingModel(BedrockEmbeddingModel):
    """Cohere Embed.

    Request::

        {"texts": ["What is in the report?"], "input_type": "search_query"}

    Reply::

        {"embeddings": [[0.01, -0.02]], "response_type": "embeddings_floats"}
    """

    MODEL_ID_PART = "cohere.embed"

    def __init__(self, input_type: Optional[str] = None):
        # an input type set on the engine is sent with every call
        self.input_type = input_type

    def text_request(
        self,
        text: str,
        purpose: Optional[EmbeddingPurpose] = None,
        mixed_media: bool = False,
    ) -> Dict[str, Any]:
        by_purpose = (
            "search_query" if purpose is EmbeddingPurpose.QUERY else "search_document"
        )
        return {"texts": [text], "input_type": self.input_type or by_purpose}

    def read_reply(self, reply: Dict[str, Any]) -> EmbeddingReply:
        vectors = reply.get("embeddings") or [None]
        return EmbeddingReply(embedding=_vector(vectors[0]))


def find_embedding_model(
    model_id: str, cohere_input_type: Optional[str] = None
) -> BedrockEmbeddingModel:
    """The request format of a model id, which may carry a region prefix."""
    models = (
        TitanTextEmbeddingModel(),
        TitanMultiModalEmbeddingModel(),
        NovaMultiModalEmbeddingModel(),
        CohereEmbeddingModel(cohere_input_type),
    )
    for model in models:
        if model.MODEL_ID_PART in model_id:
            return model
    raise ValueError(f"Unsupported model name: {model_id}")


def _vector(values: Any) -> List[float]:
    """The vector of a reply, which every call must return, so the vectors line up
    with the inputs."""
    if not values:
        raise ValueError("No embedding returned for input")
    return [float(value) for value in values]


def _base64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _format(mime_type: str, formats: Dict[str, str], kind: str) -> str:
    """The provider's name for a mime type."""
    name = formats.get(mime_type.lower())
    if name is None:
        allowed = ", ".join(sorted(set(formats.values())))
        raise ValueError(
            f"The model does not take {kind} of type {mime_type}. It takes: {allowed}"
        )
    return name
