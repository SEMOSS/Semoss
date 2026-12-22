"""Reading the image and video inputs of a multi modal embedding call.

An input is a data URL, raw base64 or an http(s) URL. Each function returns the
bytes with their mime type, so an embedder can build the request its provider
takes. Provider file references, such as Files API or GCS URIs, are not read.
"""

import base64
import re
from typing import Any, Callable, List, Optional, Tuple

from ..constants import MultiModalEmbeddingItem
from ..utils import (
    URLClassification,
    classify_url,
    fetch_and_encode_image,
    fetch_and_encode_media,
    is_standard_web_url,
    sniff_image_mime,
    sniff_video_mime,
)


def normalize_modality(
    inputs: Optional[List[str]], builder: Callable[[str], Any]
) -> Tuple[List[MultiModalEmbeddingItem], List[Any], List[int]]:
    """Build what is sent for each input, preserving order.

    Returns a tuple of:
      - items: one MultiModalEmbeddingItem per input, in order, pre-filled
        with an error at any position whose builder raised (embedding still
        None, to be filled after the call).
      - parts: the successfully built parts, ready to send.
      - pending: original indices aligned 1:1 with ``parts`` so results can
        be written back to the right slot.
    """
    items: List[MultiModalEmbeddingItem] = []
    parts: List[Any] = []
    pending: List[int] = []
    for i, raw in enumerate(inputs or []):
        item = MultiModalEmbeddingItem(position=i)
        try:
            parts.append(builder(raw))
            pending.append(i)
        except Exception as e:
            item.error = str(e)
        items.append(item)
    return items, parts, pending


def resolve_image_bytes(img: str) -> Tuple[bytes, str]:
    """Resolve an image input to (raw_bytes, mime_type).

    Supports three input shapes:
      1. data URL base64 (``data:image/png;base64,...``)
      2. raw base64 (no ``data:`` prefix; mime is sniffed from the bytes)
      3. remote http(s) URL (downloaded inline)

    Raises ValueError if the input can't be resolved to image bytes with a
    known mime type.
    """
    if not isinstance(img, str) or not img.strip():
        raise ValueError("Image input is empty or not a string")

    classification = classify_url(img)

    # 1) data:image/<subtype>;base64,<payload>
    if classification == URLClassification.BASE64_IMAGE:
        header, _, payload = img.partition(",")
        mime_match = re.match(r"^data:(image/[a-zA-Z0-9.+-]+);base64$", header)
        image_bytes = base64.b64decode(payload, validate=True)
        mime_type = (
            mime_match.group(1) if mime_match else sniff_image_mime(image_bytes)
        )
        if not mime_type:
            raise ValueError("Could not determine mime type from data URL")
        return image_bytes, mime_type

    # 2) remote http(s) URL -> download inline bytes (no Files API / GCS)
    if classification == URLClassification.WEB_URL:
        b64_data, media_type = fetch_and_encode_image(img)
        image_bytes = base64.b64decode(b64_data)
        mime_type = (
            media_type
            if media_type and media_type.startswith("image/")
            else sniff_image_mime(image_bytes)
        )
        if not mime_type:
            raise ValueError(f"Could not determine mime type for image URL: {img}")
        return image_bytes, mime_type

    # 3) raw base64 with no data URL header -> decode and sniff the mime
    try:
        image_bytes = base64.b64decode(img, validate=True)
    except ValueError as e:
        raise ValueError(
            "Image is not a data URL, http(s) URL, or valid base64"
        ) from e
    mime_type = sniff_image_mime(image_bytes)
    if not mime_type:
        raise ValueError("Could not determine mime type from raw base64 bytes")
    return image_bytes, mime_type


def resolve_video_bytes(vid: str) -> Tuple[bytes, str]:
    """Resolve a video input to (raw_bytes, mime_type).

    Supports the same three input shapes as resolve_image_bytes:
      1. data URL base64 (``data:video/mp4;base64,...``)
      2. raw base64 (no ``data:`` prefix; mime is sniffed from the bytes)
      3. remote http(s) URL (downloaded inline)

    Note: classify_url() only recognizes image data URLs, so the data URL
    case is detected here via the ``data:`` prefix directly.

    Raises ValueError if the input can't be resolved to video bytes with a
    known mime type.
    """
    if not isinstance(vid, str) or not vid.strip():
        raise ValueError("Video input is empty or not a string")

    # 1) data:video/<subtype>;base64,<payload>
    if vid.startswith("data:"):
        header, _, payload = vid.partition(",")
        mime_match = re.match(r"^data:(video/[a-zA-Z0-9.+-]+);base64$", header)
        try:
            video_bytes = base64.b64decode(payload, validate=True)
        except ValueError as e:
            raise ValueError("Invalid base64 payload in video data URL") from e
        mime_type = (
            mime_match.group(1) if mime_match else sniff_video_mime(video_bytes)
        )
        if not mime_type:
            raise ValueError("Could not determine mime type from video data URL")
        return video_bytes, mime_type

    # 2) remote http(s) URL -> download inline bytes (no Files API / GCS)
    if is_standard_web_url(vid):
        b64_data, content_type = fetch_and_encode_media(vid)
        video_bytes = base64.b64decode(b64_data)
        mime_type = (
            content_type
            if content_type and content_type.startswith("video/")
            else sniff_video_mime(video_bytes)
        )
        if not mime_type:
            raise ValueError(f"Could not determine mime type for video URL: {vid}")
        return video_bytes, mime_type

    # 3) raw base64 with no data URL header -> decode and sniff the mime
    try:
        video_bytes = base64.b64decode(vid, validate=True)
    except ValueError as e:
        raise ValueError(
            "Video is not a data URL, http(s) URL, or valid base64"
        ) from e
    mime_type = sniff_video_mime(video_bytes)
    if not mime_type:
        raise ValueError("Could not determine mime type from raw base64 bytes")
    return video_bytes, mime_type
