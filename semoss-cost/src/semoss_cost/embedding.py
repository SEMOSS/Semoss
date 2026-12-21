"""Letting the SEMOSS web client show the cost view inside its own page.

Only the pages under /embed/ may be framed, and only by the origins an operator names.
Everything else keeps refusing to be framed. Sign-in cookies stay SameSite=Strict, which
browsers send to a framed page when it is on the same site as the page around it (for
example SEMOSS at semoss.example.com and the cost add-on at cost.example.com). A different
site needs SameSite=None, which browsers increasingly block for framed pages; keep the two
on one site."""

import os
from typing import Literal
from urllib.parse import urlsplit

SameSite = Literal["strict", "lax", "none"]
EMBED_PREFIX = "/embed/"
LOOPBACK = {"127.0.0.1", "[::1]"}
MAX_ANCESTORS = 8


def checked_origin(value: str) -> str:
    """An HTTPS origin, or HTTP to a literal loopback address, with nothing after the port."""
    parts = urlsplit(value)
    host = f"[{parts.hostname}]" if parts.hostname and ":" in parts.hostname else parts.hostname
    loopback_http = parts.scheme == "http" and host in LOOPBACK
    if (
        (parts.scheme != "https" and not loopback_http)
        or not parts.hostname
        or parts.username
        or parts.password
        or parts.path not in ("", "/")
        or parts.query
        or parts.fragment
    ):
        raise ValueError(
            "SEMOSS_COST_FRAME_ANCESTORS entries must be HTTPS origins "
            "(or loopback HTTP), with no path, query or fragment"
        )
    return f"{parts.scheme}://{parts.netloc}"


def frame_ancestors(raw: str | None = None) -> tuple[str, ...]:
    """The origins allowed to frame the embeddable pages (SEMOSS_COST_FRAME_ANCESTORS)."""
    text = os.environ.get("SEMOSS_COST_FRAME_ANCESTORS", "") if raw is None else raw
    found = tuple(dict.fromkeys(checked_origin(item) for item in text.replace(",", " ").split()))
    if len(found) > MAX_ANCESTORS:
        raise ValueError(f"SEMOSS_COST_FRAME_ANCESTORS allows at most {MAX_ANCESTORS} origins")
    return found


def cookie_samesite(public_url: str, raw: str | None = None) -> SameSite:
    """SameSite for the sign-in cookie (SEMOSS_COST_COOKIE_SAMESITE, default strict)."""
    value = os.environ.get("SEMOSS_COST_COOKIE_SAMESITE", "strict") if raw is None else raw
    value = value.strip().lower() or "strict"
    if value not in ("strict", "lax", "none"):
        raise ValueError("SEMOSS_COST_COOKIE_SAMESITE must be strict, lax or none")
    if value == "none" and urlsplit(public_url).scheme != "https":
        raise ValueError("SEMOSS_COST_COOKIE_SAMESITE=none needs an HTTPS public URL")
    return value  # type: ignore[return-value]


def content_security_policy(path: str, ancestors: tuple[str, ...]) -> str:
    """The page policy; only /embed/ pages may be framed, and only by the named origins."""
    framing = " ".join(ancestors) if ancestors and path.startswith(EMBED_PREFIX) else "'none'"
    return (
        "default-src 'self'; script-src 'self'; style-src 'self'; "
        f"img-src 'self' data:; connect-src 'self'; frame-ancestors {framing}; "
        "base-uri 'none'; form-action 'self'"
    )
