from typing import List, Any, Optional, Dict, Union
from enum import Enum
import dataclasses
from pydantic import BaseModel, Field

MODEL_NAME = "model_name"
MAX_TOKENS = "max_tokens"
MAX_INPUT_TOKENS = "max_input_tokens"
CHAT_TYPE = "chat_type"

# base client template keys
TEMPLATE = "template"
TEMPLATE_NAME = "template_name"
FULL_PROMPT = "full_prompt"
IMAGE_ENCODED = "image_encoded"
IMAGE_URL = "image_url"
IMAGE_EXTENSION = "jpeg"

# the keyword argument that says what embeddings are for
EMBEDDING_PURPOSE = "embedding_purpose"


class EmbeddingPurpose(str, Enum):
    """What embeddings are for.

    Some models embed a text to be searched and the question that searches for
    it differently, and match best when told which one they are given. The
    vector databases send it with each embeddings call, as
    ``embedding_purpose="document"`` or ``embedding_purpose="query"``.
    """

    DOCUMENT = "document"
    QUERY = "query"

    @classmethod
    def from_value(cls, value: Any) -> Optional["EmbeddingPurpose"]:
        """Read the keyword argument, or return None when the call has none."""
        if value is None or isinstance(value, cls):
            return value
        try:
            return cls(str(value).strip().lower())
        except ValueError as e:
            allowed = ", ".join(purpose.value for purpose in cls)
            raise ValueError(
                f"{EMBEDDING_PURPOSE} must be one of: {allowed}. Received: {value}"
            ) from e


@dataclasses.dataclass
class AbstractModelEngineResponse:
    """
    A model engine response object
    """

    response: Any = None
    response_tokens: int = 0
    prompt_tokens: int = 0

    def to_dict(self):
        # Map attribute names to desired dictionary keys
        key_mapping = {
            "response_tokens": "numberOfTokensInResponse",
            "prompt_tokens": "numberOfTokensInPrompt",
            "provider_request_id": "providerRequestId",
        }

        # Filter out attributes with None values and use the custom keys
        non_none_attributes = {
            key_mapping.get(key, key): value
            for key, value in dataclasses.asdict(self).items()
            if value is not None
        }

        return non_none_attributes

    def __str__(self):
        return str(self.to_dict())


# I WILL CHANGE THIS NAME IN LAST COMMIT
class AskModelEngineResponse2(BaseModel):
    response: Any = ""
    prompt_tokens: int = Field(default=0, serialization_alias="numberOfTokensInPrompt")
    response_tokens: int = Field(
        default=0, serialization_alias="numberOfTokensInResponse"
    )
    cache_read_tokens: Optional[int] = Field(
        default=None, serialization_alias="numberOfCacheReadTokens"
    )
    cache_creation_tokens: Optional[int] = Field(
        default=None, serialization_alias="numberOfCacheCreationTokens"
    )
    # Observational only; already included in response_tokens. Do not add to billing math.
    thinking_tokens: Optional[int] = Field(
        default=None, serialization_alias="numberOfThinkingTokens"
    )
    # True when the response stopped at an output maximum the usage ceiling lowered.
    usage_capped: Optional[bool] = Field(
        default=None, serialization_alias="usageCapped"
    )
    # The id the provider gave the call, for matching it with the provider's log or invoice.
    provider_request_id: Optional[str] = Field(
        default=None, serialization_alias="providerRequestId"
    )
    schemaVersion: Optional[int] = None
    io: Optional[str] = None
    parts: Optional[List[Dict[str, Any]]] = None
    messageType: str = "CHAT"

    metadata: Optional[Dict[str, Any]] = None

    model_config = {"populate_by_name": True, "serialize_by_alias": True}


@dataclasses.dataclass
class AskModelEngineResponse(AbstractModelEngineResponse):
    """
    A text-generation model engine response object for text-generation

    Attributes:
        response: response from api.
        response_media: any type of media response from the api including base64 images, audio bytes, etc.
        responseTokens: response token count.
        promptTokens: prompt token count.
        messageType: response message type
        thinking: list of thoughts generated during processing based on extended thinking
        warning: warning message sent back with the response when a param was adjusted at runtime.
        tokens: the response tokens
        logprobs: logprob for a given token
    """

    response: Any = ""
    response_media: Optional[List[Any]] = None
    response_tokens: int = 0
    prompt_tokens: int = 0
    messageType: str = "CHAT"
    thinking: Optional[List[str]] = None
    # The id the provider gave the call, for matching it with the provider's log or invoice.
    provider_request_id: Optional[str] = None

    # Parts-based response payload (preferred by newer Java servers).
    schemaVersion: Optional[int] = None
    io: Optional[str] = None  # "INPUT" | "OUTPUT"
    parts: Optional[List[Dict[str, Any]]] = None

    warning: Optional[str] = None
    tokens: Optional[List[str]] = None
    logprobs: Optional[List[float]] = None

    def __post_init__(self):
        # Convert empty string to None for thinking field
        if self.thinking == "":
            self.thinking = None


class EmbeddingsModelEngineResponse(AbstractModelEngineResponse):
    """
    A embeddings engine response object

    Attributes:
        response: response from api.
        responseTokens: response token count.
        promptTokens: prompt token count.
        warning: warning message sent back with the response when a param was adjusted at runtime.
        tokens: the response tokens
        logprobs: logprob for a given token
    """

    response: List[float]
    response_tokens: int = 0
    prompt_tokens: int = 0


class EmbeddingsModelEngineResponse2(BaseModel):
    response: List[List[float]]
    response_tokens: int = Field(
        default=0, serialization_alias="numberOfTokensInResponse"
    )
    prompt_tokens: int = Field(default=0, serialization_alias="numberOfTokensInPrompt")
    metadata: Optional[Dict[str, Any]] = None

    model_config = {"populate_by_name": True, "serialize_by_alias": True}


class RerankResult(BaseModel):
    """How well one document answers the query.

    ``index`` is the document's 0-based position in the list the caller sent. A
    higher ``score`` is a better match. Each provider scores on its own scale, so
    scores compare within one call and not between models.
    """

    index: int
    score: float


class RerankModelEngineResponse(BaseModel):
    """The documents that match a query best, best first."""

    response: List[RerankResult] = Field(default_factory=list)
    prompt_tokens: int = Field(default=0, serialization_alias="numberOfTokensInPrompt")
    response_tokens: int = Field(
        default=0, serialization_alias="numberOfTokensInResponse"
    )

    model_config = {"populate_by_name": True, "serialize_by_alias": True}


class MultiModalEmbeddingItem(BaseModel):
    """A single per-input embedding result kept at its original input index.

    On success ``embedding`` is populated; when the input failed ``error`` is
    populated instead. An input that could not be read carries the reason as text.
    An input the provider failed on carries the error response, which Java logs
    and replaces with the message a user sees. ``position`` is the 0-based index
    within that modality's input list, so errors line up with the inputs the
    caller provided.
    """

    position: int
    embedding: Optional[List[float]] = None
    error: Optional[Union[str, Dict[str, Any]]] = None
    truncated: Optional[bool] = None


class MultiModalEmbeddingsResponse(BaseModel):
    """Embeddings response broken out by modality.

    Each list is aligned 1:1 (by position) with the corresponding input list, so
    a normalization error for, say, the 2nd image occupies index 1 of ``image``
    while the successfully embedded images keep their original slots.
    """

    text: List[MultiModalEmbeddingItem] = Field(default_factory=list)
    image: List[MultiModalEmbeddingItem] = Field(default_factory=list)
    video: List[MultiModalEmbeddingItem] = Field(default_factory=list)
    prompt_tokens: int = Field(default=0, serialization_alias="numberOfTokensInPrompt")
    metadata: Optional[Dict[str, Any]] = None

    model_config = {"populate_by_name": True, "serialize_by_alias": True}
