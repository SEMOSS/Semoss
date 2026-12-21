from enum import Enum
from typing import Any, Dict, List, Optional, Tuple, Type, Union

from pydantic import BaseModel, ConfigDict, Field


class OpenAIImageTaskType(str, Enum):
    """Task types for OpenAI image generation models"""

    GENERATE = "GENERATE"
    EDIT = "EDIT"


class _BaseImageConfig(BaseModel):
    """Parameters common to images.generate and images.edit."""

    model: Optional[str] = None
    prompt: str
    n: Optional[int] = None
    size: Optional[str] = None
    quality: Optional[str] = None
    background: Optional[str] = None
    moderation: Optional[str] = None
    output_format: Optional[str] = None
    output_compression: Optional[int] = None
    response_format: Optional[str] = None
    user: Optional[str] = None
    stream: Optional[bool] = None
    partial_images: Optional[int] = None

    # SDK transport options only. Bound overrides to the SDK defaults and keep
    # them out of both the generation JSON and the multipart edit request.
    timeout: Optional[float] = Field(
        default=None, strict=True, gt=0, le=600, exclude=True
    )
    max_retries: Optional[int] = Field(
        default=None, strict=True, ge=0, le=2, exclude=True
    )

    # `model` is a real OpenAI parameter; opt out of pydantic's `model_` namespace warning
    model_config = ConfigDict(protected_namespaces=(), extra="ignore")


class ImageGenerationConfig(_BaseImageConfig):
    """Parameters accepted by `client.images.generate(...)`."""


class ImageEditConfig(_BaseImageConfig):
    """Parameters accepted by `client.images.edit(...)`."""

    image: Union[Any, List[Any]]
    mask: Optional[Any] = None
    input_fidelity: Optional[str] = None


TASK_PARAMS: Dict[OpenAIImageTaskType, Tuple[str, Type[BaseModel]]] = {
    OpenAIImageTaskType.GENERATE: ("generate", ImageGenerationConfig),
    OpenAIImageTaskType.EDIT: ("edit", ImageEditConfig),
}
