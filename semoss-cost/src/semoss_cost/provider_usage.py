"""What OpenAI, Anthropic and Zilliz Cloud say they served and charged, from their own reports.

SEMOSS records the tokens and cost of every model call it makes. A provider also keeps account
level usage and cost reports, which count every caller of the organization's keys. This module
reads those reports, so the two can be put side by side: SEMOSS's record against the provider's.

* OpenAI: ``/v1/organization/usage/completions`` (tokens and requests per model and project) and
  ``/v1/organization/costs`` (dollars per line item and project; the costs report names no model,
  so OpenAI dollars are never split by model here).
* Anthropic: ``/v1/organizations/usage_report/messages`` (tokens per model and workspace) and
  ``/v1/organizations/cost_report`` grouped by description (dollars per model and token type, in
  cents as a decimal string).

* Zilliz Cloud (a managed vector database, usually behind a SEMOSS Milvus engine):
  ``POST /v2/usage/query`` (dollars per day, cost type and cluster). It reports no tokens or
  models, so it is never compared per model; its dollars are for the whole organization.

All need an organization-level key, which an ordinary API key cannot replace. The key is a
header only to the provider's own host, never follows a redirect, and never appears in a
response, log or error. Prompts and user names are never requested.

The dollars are the provider's own report, which is closer to billing than a list-price estimate
but is still not the invoice. A figure the provider did not report is missing, never zero.
"""

import os
import re
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Annotated, Any, Literal

import httpx
from pydantic import Field, SecretStr

from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

Provider = Literal["openai", "anthropic", "zilliz"]
PROVIDERS: tuple[Provider, ...] = ("openai", "anthropic", "zilliz")
HOSTS: dict[Provider, str] = {
    "openai": "https://api.openai.com",
    "anthropic": "https://api.anthropic.com",
    "zilliz": "https://api.cloud.zilliz.com",
}
LABELS: dict[Provider, str] = {
    "openai": "OpenAI",
    "anthropic": "Anthropic",
    "zilliz": "Zilliz Cloud",
}
# The providers that report tokens per model, which SEMOSS's own record can be compared with.
MODEL_PROVIDERS: tuple[Provider, ...] = ("openai", "anthropic")
SCOPE_SETTINGS: dict[Provider, str] = {
    "openai": "PROJECT_IDS",
    "anthropic": "WORKSPACE_IDS",
    "zilliz": "CLUSTER_IDS",
}
ANTHROPIC_VERSION = "2023-06-01"
USER_AGENT = "semoss-cost"
REQUEST_TIMEOUT_SECONDS = 60.0
BUCKETS_PER_PAGE = 31
MAX_PAGES = 100
MAX_RESULTS = 50_000
USD_FRACTION = Decimal("0.000001")
_SCOPE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_MODEL = re.compile(r"^[A-Za-z0-9_.:/-]{1,128}$")
_ENGINE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
_PAGE = re.compile(r"^[A-Za-z0-9_=+/.-]{1,4096}$")

COST_NOTES: dict[Provider, str] = {
    "openai": (
        "OpenAI's cost report names a line item and a project but not a model, so its dollars are "
        "shown per line item and in total, never split by model."
    ),
    "anthropic": (
        "Anthropic's cost report leaves out Priority Tier, which is billed differently; see the "
        "tokens for it. Amounts are cents in the report and are converted to dollars here."
    ),
    "zilliz": (
        "Zilliz Cloud reports dollars per cost type and cluster, with no model or collection "
        "breakdown, so nothing here is split by SEMOSS engine. Costs not tied to a cluster have "
        "no cluster id."
    ),
}


class ProviderError(Exception):
    """A failure that is safe to show: it never carries the key or a response body."""


class ProviderSettings(Model):
    provider: Provider = "openai"
    enabled: bool = False
    admin_key: SecretStr | None = Field(default=None, repr=False, exclude=True)
    # Read again on every sync, so a rotated key file keeps working.
    key_file: Path | None = Field(default=None, exclude=True)
    # Only these projects (OpenAI), workspaces (Anthropic) or clusters (Zilliz Cloud); empty
    # means all the key can see.
    scope_ids: list[Annotated[str, Field(pattern=_SCOPE.pattern)]] = Field(
        default_factory=list, max_length=100
    )
    # SEMOSS model engine id -> the provider's model name, where the names differ.
    models: dict[
        Annotated[str, Field(pattern=_ENGINE.pattern)],
        Annotated[str, Field(pattern=_MODEL.pattern)],
    ] = Field(default_factory=dict, max_length=500)
    ca_file: Path | None = Field(default=None, exclude=True)

    @classmethod
    def from_env(
        cls, provider: Provider, env: Mapping[str, str] | None = None
    ) -> "ProviderSettings":
        values = os.environ if env is None else env
        prefix = f"SEMOSS_COST_{provider.upper()}"
        flag = values.get(f"{prefix}_ENABLED", "false")
        if flag not in ("true", "false"):
            raise ValueError(f"{prefix}_ENABLED must be true or false")
        if flag == "false":
            return cls(provider=provider)
        key = values.get(f"{prefix}_ADMIN_KEY", "").strip()
        key_file = values.get(f"{prefix}_ADMIN_KEY_FILE")
        if bool(key) == bool(key_file):
            raise ValueError(f"Set exactly one of {prefix}_ADMIN_KEY and {prefix}_ADMIN_KEY_FILE")
        if key_file and not Path(key_file).read_text(encoding="utf-8").strip():
            raise ValueError(f"{prefix}_ADMIN_KEY_FILE is empty")
        mapping: dict[str, str] = {}
        for item in values.get(f"{prefix}_MODELS", "").split(","):
            if item.strip():
                engine, _, name = item.partition("=")
                if not name:
                    raise ValueError(f"{prefix}_MODELS entries look like engine_id=model_name")
                mapping[engine.strip()] = name.strip()
        scope = SCOPE_SETTINGS[provider]
        if provider == "zilliz" and values.get(f"{prefix}_MODELS", "").strip():
            raise ValueError(f"{prefix}_MODELS does not apply: Zilliz Cloud reports no models")
        return cls(
            provider=provider,
            enabled=True,
            admin_key=SecretStr(key) if key else None,
            key_file=Path(key_file) if key_file else None,
            scope_ids=[
                item.strip()
                for item in values.get(f"{prefix}_{scope}", "").split(",")
                if item.strip()
            ],
            models=mapping,
            ca_file=Path(values[f"{prefix}_CA"]) if values.get(f"{prefix}_CA") else None,
        )

    def model_post_init(self, __context: object) -> None:
        if self.enabled and (self.admin_key is None) == (self.key_file is None):
            raise ValueError("A provider needs exactly one admin key source")


def resolve_key(settings: ProviderSettings) -> str:
    if settings.key_file is not None:
        try:
            key = settings.key_file.read_text(encoding="utf-8").strip()
        except OSError:
            raise ProviderError("The admin key file could not be read.") from None
    else:
        assert settings.admin_key is not None
        key = settings.admin_key.get_secret_value()
    if not key:
        raise ProviderError("The admin key is empty.")
    return key


class ProviderLine(Model):
    provider: Provider
    day: date
    kind: Literal["tokens", "cost"]
    # None on a cost line the provider does not attribute to a model.
    model: str | None = Field(default=None, max_length=128)
    # The provider's own label for a cost line (line item or description).
    item: str = Field(default="", max_length=200)
    scope: str = Field(default="", max_length=128)
    requests: Annotated[int, Field(ge=0)] | None = None
    input_tokens: Annotated[int, Field(ge=0)] | None = None
    output_tokens: Annotated[int, Field(ge=0)] | None = None
    cached_input_tokens: Annotated[int, Field(ge=0)] | None = None
    cache_write_tokens: Annotated[int, Field(ge=0)] | None = None
    amount_usd: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    formula: str = Field(max_length=512)

    @property
    def key(self) -> tuple[str, str, str, str, str, str]:
        return (
            self.provider,
            self.day.isoformat(),
            self.kind,
            self.model or "",
            self.item,
            self.scope,
        )


class ProviderCollection(Model):
    provider: Provider
    lines: list[ProviderLine] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


def _verify(ca_file: Path | None) -> Any:
    from semoss_cost.semoss_connector import tls_verification

    return tls_verification(ca_file)


def _whole(value: object) -> int | None:
    """A non-negative whole number the provider reported, else None."""
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    if not number.is_finite() or number < 0 or number >= 2**63 or number != number.to_integral():
        return None
    return int(number)


def _decimal(value: object) -> Decimal | None:
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    return number if number.is_finite() and abs(number) < Decimal(10) ** 12 else None


def _name(value: object, pattern: re.Pattern[str]) -> str | None:
    return value if isinstance(value, str) and pattern.match(value) else None


class ProviderClient:
    """Read a provider's organization reports, page by page, and return their buckets."""

    def __init__(
        self,
        settings: ProviderSettings,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.settings = settings
        key = resolve_key(settings)
        headers = {"Accept": "application/json", "User-Agent": USER_AGENT}
        if settings.provider in ("openai", "zilliz"):
            headers["Authorization"] = f"Bearer {key}"
        else:
            headers["x-api-key"] = key
            headers["anthropic-version"] = ANTHROPIC_VERSION
        self.client = httpx.Client(
            base_url=HOSTS[settings.provider],
            headers=headers,
            timeout=REQUEST_TIMEOUT_SECONDS,
            follow_redirects=False,  # never forward the key to wherever a redirect points
            transport=transport,
            verify=_verify(settings.ca_file) if transport is None else True,
        )

    def close(self) -> None:
        self.client.close()

    def _get(self, path: str, params: list[tuple[str, str]]) -> dict[str, Any]:
        return self._send("GET", path, params=_grouped(params))

    def _send(
        self,
        method: str,
        path: str,
        params: dict[str, list[str]] | None = None,
        body: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        label = LABELS[self.settings.provider]
        try:
            response = self.client.request(method, path, params=params, json=body)
        except httpx.HTTPError as exc:
            raise ProviderError(
                f"Could not reach {label} ({type(exc).__name__}). Check the network."
            ) from None
        if response.is_redirect:
            raise ProviderError(f"{label} answered with a redirect, which is not followed.")
        if response.status_code >= 400:
            hint = (
                f" Check that the key is a valid {label} organization {self._key_kind()}; an "
                "ordinary API key cannot read these reports."
                if response.status_code in (401, 403)
                else ""
            )
            raise ProviderError(f"{label} refused the request: HTTP {response.status_code}.{hint}")
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if not isinstance(payload, dict):
            raise ProviderError(f"{label} sent an answer this add-on cannot read.")
        return payload

    def _key_kind(self) -> str:
        return "owner or billing admin key" if self.settings.provider == "zilliz" else "admin key"

    def daily_usage(self, first: date, last: date) -> Iterator[tuple[date, str, list[Any]]]:
        """Zilliz Cloud's daily usage from ``first`` to ``last``, both included.

        Each answer is one response for the whole range; the day is the UTC day each result
        starts on, with the report's currency and its items.
        """
        label = LABELS[self.settings.provider]
        body = {
            "start": _midnight(first).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "end": _midnight(last).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        answer = self._send("POST", "/v2/usage/query", body=body)
        data = answer.get("data")
        found = data.get("results") if isinstance(data, dict) else None
        if not isinstance(found, list):
            raise ProviderError(f"{label} sent a result this add-on cannot read.")
        if len(found) > MAX_RESULTS:
            raise ProviderError(
                f"{label} returned more than {MAX_RESULTS} results; nothing was kept. "
                "Use a shorter window."
            )
        for result in found:
            day = _bucket_day(result)
            items = result.get("items") if isinstance(result, dict) else None
            currency = result.get("currency") if isinstance(result, dict) else None
            if day is None or not isinstance(items, list):
                raise ProviderError(f"{label} sent a result this add-on cannot read.")
            yield day, currency if isinstance(currency, str) else "", items

    def buckets(self, path: str, params: list[tuple[str, str]]) -> Iterator[tuple[date, Any]]:
        """Each result of every bucket, with the UTC day the bucket starts on."""
        label = LABELS[self.settings.provider]
        page: str | None = None
        results = 0
        for _ in range(MAX_PAGES):
            answer = self._get(path, params if page is None else [*params, ("page", page)])
            data = answer.get("data")
            if not isinstance(data, list):
                raise ProviderError(f"{label} sent a result this add-on cannot read.")
            for bucket in data:
                day = _bucket_day(bucket)
                found = bucket.get("results") if isinstance(bucket, dict) else None
                if day is None or not isinstance(found, list):
                    raise ProviderError(f"{label} sent a result this add-on cannot read.")
                for result in found:
                    results += 1
                    if results > MAX_RESULTS:
                        raise ProviderError(
                            f"{label} returned more than {MAX_RESULTS} results; nothing was "
                            "kept. Use a shorter window."
                        )
                    yield day, result
            if answer.get("has_more") is not True:
                return
            page = answer.get("next_page")
            if not isinstance(page, str) or not _PAGE.match(page):
                raise ProviderError(f"{label} sent a result this add-on cannot read.")
        raise ProviderError(f"{label} sent more pages than expected.")


def _grouped(params: list[tuple[str, str]]) -> dict[str, list[str]]:
    """Repeated keys (``group_by``) as a mapping of lists, which is how httpx repeats them."""
    grouped: dict[str, list[str]] = {}
    for key, value in params:
        grouped.setdefault(key, []).append(value)
    return grouped


def _bucket_day(bucket: object) -> date | None:
    if not isinstance(bucket, dict):
        return None
    start = bucket.get("start_time", bucket.get("starting_at", bucket.get("intervalStart")))
    try:
        if isinstance(start, bool):
            return None
        if isinstance(start, int | float):
            return datetime.fromtimestamp(start, UTC).date()
        if isinstance(start, str):
            parsed = datetime.fromisoformat(start.replace("Z", "+00:00"))
            return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC).date()
    except (ValueError, OverflowError, OSError):
        return None
    return None


def _midnight(day: date) -> datetime:
    return datetime.combine(day, time.min, tzinfo=UTC)


class _Sums(Model):
    requests: int | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    cached: int | None = None
    cache_write: int | None = None


def _add(total: int | None, value: int | None) -> int | None:
    if value is None:
        return total
    return value if total is None else total + value


class ProviderCollector:
    def __init__(self, settings: ProviderSettings, client: ProviderClient) -> None:
        self.settings = settings
        self.client = client

    def collect(self, window: SyncWindow) -> ProviderCollection:
        provider = self.settings.provider
        read = {"openai": self._openai, "anthropic": self._anthropic, "zilliz": self._zilliz}[
            provider
        ]
        lines, unreadable = read(window)
        notes = [COST_NOTES[provider]]
        if unreadable:
            notes.insert(0, f"{unreadable} result rows could not be read and were left out.")
        if provider == "zilliz":
            if not lines:
                notes.append(
                    "Zilliz Cloud reported no usage for these dates. Check that the key can see "
                    "the organization's clusters."
                )
        elif not any(line.kind == "tokens" for line in lines):
            notes.append(
                f"{LABELS[provider]} reported no model usage for these dates. Check that the "
                "key can see the projects or workspaces SEMOSS uses."
            )
        notes.append(
            f"{LABELS[provider]}'s report counts every caller of the organization's keys, not "
            "only SEMOSS, and the most recent day can be incomplete."
        )
        return ProviderCollection(provider=provider, lines=lines, notes=notes)

    def _zilliz(self, window: SyncWindow) -> tuple[list[ProviderLine], int]:
        spent: dict[tuple[date, str, str], Decimal] = {}
        unreadable = 0
        # One request: a sync window is at most 31 days, and the report's end is inclusive.
        last = window.end - timedelta(days=1)
        for day, currency, items in self.client.daily_usage(window.start, last):
            if not _in(day, window):
                continue
            for item in items:
                value = _decimal(item.get("amount")) if isinstance(item, dict) else None
                if value is None or value < 0 or currency != "USD":
                    unreadable += 1
                    continue
                assert isinstance(item, dict)
                properties = item.get("properties")
                cluster = (
                    _name(properties.get("clusterId"), _SCOPE)
                    if isinstance(properties, dict)
                    else None
                ) or ""
                if self.settings.scope_ids and cluster not in self.settings.scope_ids:
                    continue
                kind = item.get("costType")
                key = (day, kind[:200] if isinstance(kind, str) else "", cluster)
                spent[key] = spent.get(key, Decimal(0)) + value
        lines = [
            _cost_line("zilliz", day, None, item, cluster, amount)
            for (day, item, cluster), amount in spent.items()
        ]
        return _ordered(lines), unreadable

    def _openai(self, window: SyncWindow) -> tuple[list[ProviderLine], int]:
        base: list[tuple[str, str]] = [
            ("start_time", str(int(_midnight(window.start).timestamp()))),
            ("end_time", str(int(_midnight(window.end).timestamp()))),
            ("bucket_width", "1d"),
            ("limit", str(BUCKETS_PER_PAGE)),
        ]
        scope = [("project_ids", item) for item in self.settings.scope_ids]
        usage = self.client.buckets(
            "/v1/organization/usage/completions",
            [*base, ("group_by", "model"), ("group_by", "project_id"), *scope],
        )
        tokens: dict[tuple[date, str, str], _Sums] = {}
        unreadable = 0
        for day, result in usage:
            if not _in(day, window):
                continue
            if not isinstance(result, dict):
                unreadable += 1
                continue
            input_tokens, output_tokens = (
                _whole(result.get("input_tokens")),
                _whole(result.get("output_tokens")),
            )
            if input_tokens is None or output_tokens is None:
                unreadable += 1
                continue
            key = (
                day,
                _name(result.get("model"), _MODEL) or "",
                _name(result.get("project_id"), _SCOPE) or "",
            )
            sums = tokens.setdefault(key, _Sums())
            sums.requests = _add(sums.requests, _whole(result.get("num_model_requests")))
            sums.input_tokens = _add(sums.input_tokens, input_tokens)
            sums.output_tokens = _add(sums.output_tokens, output_tokens)
            sums.cached = _add(sums.cached, _whole(result.get("input_cached_tokens")))
            sums.cache_write = _add(
                sums.cache_write, _whole(result.get("input_cache_write_tokens"))
            )
        lines = [
            _tokens_line("openai", day, model, scope_id, sums)
            for (day, model, scope_id), sums in tokens.items()
        ]
        costs = self.client.buckets(
            "/v1/organization/costs",
            [*base, ("group_by", "line_item"), ("group_by", "project_id"), *scope],
        )
        spent: dict[tuple[date, str, str], Decimal] = {}
        for day, result in costs:
            amount = result.get("amount") if isinstance(result, dict) else None
            value = _decimal(amount.get("value")) if isinstance(amount, dict) else None
            currency = amount.get("currency") if isinstance(amount, dict) else None
            if not _in(day, window):
                continue
            if (
                value is None
                or value < 0
                or not isinstance(currency, str)
                or currency.lower() != "usd"
            ):
                unreadable += 1
                continue
            assert isinstance(result, dict)
            item = result.get("line_item")
            key = (
                day,
                item[:200] if isinstance(item, str) else "",
                _name(result.get("project_id"), _SCOPE) or "",
            )
            spent[key] = spent.get(key, Decimal(0)) + value
        lines += [
            _cost_line("openai", day, None, item, scope_id, amount)
            for (day, item, scope_id), amount in spent.items()
        ]
        return _ordered(lines), unreadable

    def _anthropic(self, window: SyncWindow) -> tuple[list[ProviderLine], int]:
        base: list[tuple[str, str]] = [
            ("starting_at", _midnight(window.start).strftime("%Y-%m-%dT%H:%M:%SZ")),
            ("ending_at", _midnight(window.end).strftime("%Y-%m-%dT%H:%M:%SZ")),
            ("bucket_width", "1d"),
            ("limit", str(BUCKETS_PER_PAGE)),
        ]
        scope = [("workspace_ids[]", item) for item in self.settings.scope_ids]
        usage = self.client.buckets(
            "/v1/organizations/usage_report/messages",
            [*base, ("group_by[]", "model"), ("group_by[]", "workspace_id"), *scope],
        )
        tokens: dict[tuple[date, str, str], _Sums] = {}
        unreadable = 0
        for day, result in usage:
            if not _in(day, window):
                continue
            if not isinstance(result, dict):
                unreadable += 1
                continue
            uncached = _whole(result.get("uncached_input_tokens"))
            output = _whole(result.get("output_tokens"))
            if uncached is None or output is None:
                unreadable += 1
                continue
            creation = result.get("cache_creation")
            written = (
                _add(
                    _whole(creation.get("ephemeral_1h_input_tokens")),
                    _whole(creation.get("ephemeral_5m_input_tokens")),
                )
                if isinstance(creation, dict)
                else None
            )
            workspace = _name(result.get("workspace_id"), _SCOPE) or ""
            key = (day, _name(result.get("model"), _MODEL) or "", workspace)
            sums = tokens.setdefault(key, _Sums())
            sums.input_tokens = _add(sums.input_tokens, uncached)
            sums.output_tokens = _add(sums.output_tokens, output)
            sums.cached = _add(sums.cached, _whole(result.get("cache_read_input_tokens")))
            sums.cache_write = _add(sums.cache_write, written)
        lines = [
            _tokens_line("anthropic", day, model, workspace, sums)
            for (day, model, workspace), sums in tokens.items()
        ]
        costs = self.client.buckets(
            "/v1/organizations/cost_report",
            [*base, ("group_by[]", "description"), ("group_by[]", "workspace_id")],
        )
        spent: dict[tuple[date, str, str, str], Decimal] = {}
        for day, result in costs:
            cents = _decimal(result.get("amount")) if isinstance(result, dict) else None
            if not _in(day, window):
                continue
            if (
                not isinstance(result, dict)
                or cents is None
                or cents < 0
                or result.get("currency") != "USD"
            ):
                unreadable += 1
                continue
            workspace = _name(result.get("workspace_id"), _SCOPE) or ""
            if self.settings.scope_ids and workspace not in self.settings.scope_ids:
                continue
            description = result.get("description")
            spend_key = (
                day,
                _name(result.get("model"), _MODEL) or "",
                description[:200] if isinstance(description, str) else "",
                workspace,
            )
            spent[spend_key] = spent.get(spend_key, Decimal(0)) + cents / 100
        lines += [
            _cost_line("anthropic", day, model or None, item, workspace, amount)
            for (day, model, item, workspace), amount in spent.items()
        ]
        return _ordered(lines), unreadable


def _in(day: date, window: SyncWindow) -> bool:
    return window.start <= day < window.end


def _ordered(lines: list[ProviderLine]) -> list[ProviderLine]:
    return sorted(lines, key=lambda line: line.key)


def _tokens_line(
    provider: Provider, day: date, model: str, scope: str, sums: _Sums
) -> ProviderLine:
    parts = []
    if sums.requests is not None:
        parts.append(f"{sums.requests:,} requests")
    parts.append(f"{sums.input_tokens or 0:,} input and {sums.output_tokens or 0:,} output tokens")
    if sums.cached:
        parts.append(f"{sums.cached:,} cached input")
    return ProviderLine(
        provider=provider,
        day=day,
        kind="tokens",
        model=model or None,
        scope=scope,
        requests=sums.requests,
        input_tokens=sums.input_tokens,
        output_tokens=sums.output_tokens,
        cached_input_tokens=sums.cached,
        cache_write_tokens=sums.cache_write,
        formula=f"Reported by {LABELS[provider]}: " + ", ".join(parts),
    )


def _cost_line(
    provider: Provider, day: date, model: str | None, item: str, scope: str, amount: Decimal
) -> ProviderLine:
    dollars = amount.quantize(USD_FRACTION)
    return ProviderLine(
        provider=provider,
        day=day,
        kind="cost",
        model=model,
        item=item,
        scope=scope,
        amount_usd=dollars,
        formula=f"Reported by {LABELS[provider]}: ${dollars:f}",
    )
