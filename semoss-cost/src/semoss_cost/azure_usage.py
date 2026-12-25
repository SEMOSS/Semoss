"""Estimate Azure cost from observed usage, without Cost Management or billing access.

Reads resource inventory from Azure Resource Manager and platform metrics from Azure Monitor
with the process's own Azure identity (a managed identity in Azure, a developer sign-in
elsewhere), prices the observed quantities with the Retail Prices catalog, and returns one
line per day and resource. Only read calls are made, and nothing here reads an invoice. Every
amount is a list-price usage estimate; a missing price is unavailable, not zero.
"""

import calendar
import os
import re
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, Literal, Protocol

import httpx
from pydantic import Field, field_validator

from semoss_cost.athena_usage import OutOfTime
from semoss_cost.aws_prices import tiered_cost
from semoss_cost.azure_prices import (
    AzurePrice,
    Group,
    PriceBook,
    PriceService,
    blob_key,
    db_compute_key,
    db_storage_key,
    disk_key,
    vm_key,
)
from semoss_cost.cloud import CloudCollection, CloudDayLine, StepOutcome, StepState, days_in, money
from semoss_cost.failures import plain_failure
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

AzureService = Literal["vm", "disk", "blob", "postgresql", "mysql"]
# Nothing is excluded from the shared pools yet: no Azure service here is model spend.
AZURE_POOL_EXCLUDED: frozenset[str] = frozenset()
GIB = Decimal(1024**3)
DEFAULT_ARM_URL = "https://management.azure.com"
GUID = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
LOCATION = re.compile(r"^[a-z0-9]{3,40}$")
MAX_SERIES = 500
MAX_PAGES = 1000


def mask_ids(text: str) -> str:
    """Subscription and tenant ids are not shown: they identify the account."""
    return GUID.sub("<id>", text)


class AzureSettings(Model):
    enabled: bool = False
    subscriptions: list[Annotated[str, Field(pattern=GUID.pattern)]] = Field(
        default_factory=list, max_length=50
    )
    # Count only resources in these locations (for example ``eastus``); empty means every one.
    locations: list[Annotated[str, Field(pattern=LOCATION.pattern)]] = Field(
        default_factory=list, max_length=100
    )
    tag: tuple[str, str] | None = None
    price_file: Path | None = None
    price_api: bool = False
    arm_url: Annotated[str, Field(pattern=r"^https://[A-Za-z0-9.-]+$")] = DEFAULT_ARM_URL
    # A sync stops starting new reads once it has run this long, and says what it left out.
    sync_seconds: Annotated[int, Field(ge=10, le=3600)] = 300

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "AzureSettings":
        values = os.environ if env is None else env
        flag = values.get("SEMOSS_COST_AZURE_ENABLED", "false")
        if flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_AZURE_ENABLED must be true or false")
        if flag == "false":
            return cls()
        subscriptions = [
            item.strip().lower()
            for item in values.get("SEMOSS_COST_AZURE_SUBSCRIPTIONS", "").split(",")
            if item.strip()
        ]
        if not subscriptions:
            raise ValueError("Set SEMOSS_COST_AZURE_SUBSCRIPTIONS to use Azure estimates")
        if any(not GUID.fullmatch(item) for item in subscriptions):
            raise ValueError("SEMOSS_COST_AZURE_SUBSCRIPTIONS must be subscription ids")
        locations = [
            item.strip().lower()
            for item in values.get("SEMOSS_COST_AZURE_LOCATIONS", "").split(",")
            if item.strip()
        ]
        if any(not LOCATION.match(item) for item in locations):
            raise ValueError("SEMOSS_COST_AZURE_LOCATIONS must be names like eastus,westeurope")
        tag: tuple[str, str] | None = None
        if values.get("SEMOSS_COST_AZURE_TAG"):
            key, separator, value = values["SEMOSS_COST_AZURE_TAG"].partition("=")
            if not key or not separator:
                raise ValueError("SEMOSS_COST_AZURE_TAG must look like Key=Value")
            tag = (key, value)
        price_flag = values.get("SEMOSS_COST_AZURE_PRICE_API", "false")
        if price_flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_AZURE_PRICE_API must be true or false")
        seconds = values.get("SEMOSS_COST_AZURE_SYNC_SECONDS", "300")
        if not seconds.isdecimal() or not 10 <= int(seconds) <= 3600:
            raise ValueError(
                "SEMOSS_COST_AZURE_SYNC_SECONDS must be a whole number from 10 to 3600"
            )
        return cls(
            enabled=True,
            subscriptions=subscriptions,
            locations=locations,
            tag=tag,
            price_file=Path(values["SEMOSS_COST_AZURE_PRICE_FILE"])
            if values.get("SEMOSS_COST_AZURE_PRICE_FILE")
            else None,
            price_api=price_flag == "true",
            arm_url=values.get("SEMOSS_COST_AZURE_ARM_URL", DEFAULT_ARM_URL).rstrip("/"),
            sync_seconds=int(seconds),
        )


class AzureDayLine(CloudDayLine):
    cloud: Literal["azure"] = "azure"
    service: AzureService

    @field_validator("resource_id", "resource_name", "formula", "note", mode="before")
    @classmethod
    def _without_ids(cls, value: object) -> object:
        return mask_ids(value) if isinstance(value, str) else value


class AzureCollection(CloudCollection):
    lines: list[AzureDayLine] = Field(default_factory=list)  # type: ignore[assignment]

    @field_validator("notes", mode="before")
    @classmethod
    def _notes_without_ids(cls, value: object) -> object:
        if isinstance(value, list):
            return [mask_ids(item) if isinstance(item, str) else item for item in value]
        return value


# ---------------------------------------------------------------------------------- ARM access


class ArmError(Exception):
    """A failed Azure call. Only the status and Azure's error code are kept, never its text."""

    def __init__(self, status: int, code: str) -> None:
        super().__init__(f"{status} {code}")
        self.status = status
        self.code = code


# azure-identity and azure-core raise these when no token can be had (matched by name, because
# the packages are an optional extra and may not be installed)
_NO_IDENTITY = frozenset({"CredentialUnavailableError"})
_IDENTITY_REFUSED = frozenset({"ClientAuthenticationError"})
_IDENTITY_UNREACHABLE = frozenset({"ServiceRequestError", "ServiceResponseError"})


def _error_names(exc: BaseException) -> set[str]:
    return {cls.__name__ for cls in type(exc).__mro__}


def refused_or_unreachable(exc: BaseException) -> bool:
    """True when a read says nothing about one service: Azure refused the identity (a 401, or
    no token could be had), or Azure could not be reached at all. An answer that names another
    problem (not allowed, not found, throttled) is not this."""
    if isinstance(exc, ArmError):
        return exc.status == 401
    return bool(
        _error_names(exc) & (_NO_IDENTITY | _IDENTITY_REFUSED | _IDENTITY_UNREACHABLE)
        or isinstance(exc, httpx.TransportError)
    )


def why_unread(exc: BaseException) -> str:
    """The reason in words; never the library's own text, which can name tenants and accounts."""
    if isinstance(exc, ArmError):
        return "Azure rejected the credentials (invalid, expired, or for another tenant)"
    names = _error_names(exc)
    if names & _NO_IDENTITY:
        return "no usable Azure credentials were found for the identity this add-on runs as"
    if names & _IDENTITY_REFUSED:
        return "Azure would not give this add-on an access token for its identity"
    if names & _IDENTITY_UNREACHABLE:
        return "Azure sign-in could not be reached"
    reason = plain_failure(exc)
    return "Azure could not be reached" if reason == "the call failed" else reason


# what Azure says when the identity is known but is not allowed to read something
_DENIED_CODES = frozenset({"AuthorizationFailed", "AuthorizationPermissionMismatch", "Forbidden"})


_UNREAD = ("refused", "unreachable")  # states that mean nothing could be read


def step_outcome(step: str, scope: str, exc: BaseException) -> StepOutcome:
    """How one Azure read ended, in words an administrator can act on."""
    state: StepState
    if refused_or_unreachable(exc):
        unreachable = isinstance(exc, httpx.TransportError) or bool(
            _error_names(exc) & _IDENTITY_UNREACHABLE
        )
        state = "unreachable" if unreachable else "refused"
        reason = why_unread(exc)
    elif isinstance(exc, ArmError) and (exc.status == 403 or exc.code in _DENIED_CODES):
        state = "denied"
        reason = "this identity is not allowed to read it"
    else:
        state = "failed"
        reason = exc.code if isinstance(exc, ArmError) else plain_failure(exc)
    return StepOutcome(step=step, scope=scope, state=state, reason=reason)


class ArmClient(Protocol):
    def get(self, target: str, params: Mapping[str, str] | None = None) -> Mapping[str, Any]: ...


class HttpArmClient:
    """GET-only access to Azure Resource Manager with a bearer token from the process identity.

    A next-page link is followed only when it stays on the same address as the base URL, so the
    token can never be sent anywhere else, and redirects are not followed."""

    def __init__(
        self,
        token: Callable[[], str],
        base_url: str = DEFAULT_ARM_URL,
        *,
        client: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.token = token
        self.base_url = base_url.rstrip("/")
        self.client = client or httpx.Client(follow_redirects=False, timeout=60)
        self.sleep = sleep

    def _url(self, target: str) -> str:
        if target.startswith("/"):
            return self.base_url + target
        if target.startswith(self.base_url + "/"):
            return target
        raise ArmError(0, "UnexpectedLink")

    def get(self, target: str, params: Mapping[str, str] | None = None) -> Mapping[str, Any]:
        url = self._url(target)
        for attempt in range(4):
            response = self.client.get(
                url,
                params=dict(params) if params else None,
                headers={"Authorization": f"Bearer {self.token()}"},
            )
            if response.status_code in (429, 500, 502, 503, 504) and attempt < 3:
                try:
                    wait = float(response.headers.get("Retry-After", "2"))
                except ValueError:
                    wait = 2.0
                self.sleep(min(max(wait, 0.0), 10.0))
                continue
            break
        if response.status_code >= 400:
            code = "Error"
            try:
                body = response.json()
                found = body.get("error", {}).get("code") if isinstance(body, dict) else None
                if isinstance(found, str) and re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", found):
                    code = found
            except ValueError:
                pass
            raise ArmError(response.status_code, code)
        body = response.json()
        return body if isinstance(body, dict) else {}


def default_token_provider(arm_url: str = DEFAULT_ARM_URL) -> Callable[[], str]:
    """A token source from the Azure SDK's default credential chain (``azure`` extra)."""
    try:
        from azure.identity import DefaultAzureCredential
    except ImportError as exc:
        raise RuntimeError("Azure estimates need the azure extra: uv sync --extra azure") from exc
    credential = DefaultAzureCredential(exclude_interactive_browser_credential=True)
    scope = f"{arm_url.rstrip('/')}/.default"
    cached: list[Any] = []

    def token() -> str:
        if not cached or cached[0].expires_on - time.time() < 120:
            cached[:] = [credential.get_token(scope)]
        return str(cached[0].token)

    return token


def default_client(settings: AzureSettings) -> ArmClient:
    return HttpArmClient(default_token_provider(settings.arm_url), settings.arm_url)


# ----------------------------------------------------------------------------------- helpers


def _month_days(day: date) -> int:
    return calendar.monthrange(day.year, day.month)[1]


def _as_date(value: object) -> date | None:
    if isinstance(value, datetime):
        return value.astimezone(UTC).date()
    if isinstance(value, str) and value:
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC).date()
        except ValueError:
            return None
    return None


def _stamp(value: object) -> datetime | None:
    if isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return None


def _bounds(window: SyncWindow) -> tuple[datetime, datetime]:
    start = datetime(window.start.year, window.start.month, window.start.day, tzinfo=UTC)
    end = datetime(window.end.year, window.end.month, window.end.day, tzinfo=UTC)
    return start, end


def _short(resource_id: str) -> str:
    """``group/name`` for an Azure resource id; the subscription is never part of a line."""
    parts = resource_id.strip("/").split("/")
    lowered = [part.lower() for part in parts]
    group = parts[lowered.index("resourcegroups") + 1] if "resourcegroups" in lowered else ""
    name = parts[-1] if parts else resource_id
    return f"{group}/{name}" if group else name


def _pages(client: ArmClient, path: str, params: Mapping[str, str]) -> Iterator[Mapping[str, Any]]:
    page = client.get(path, params)
    for _ in range(MAX_PAGES):
        for item in page.get("value", []):
            if isinstance(item, Mapping):
                yield item
        link = page.get("nextLink")
        if not isinstance(link, str) or not link:
            return
        page = client.get(link)


def _dig(item: Mapping[str, Any], *path: str) -> Any:
    found: Any = item
    for step in path:
        if not isinstance(found, Mapping):
            return None
        found = found.get(step)
    return found


class Series(Model):
    dimensions: dict[str, str]
    points: list[tuple[datetime, float | None]]


class AzureCollector:
    def __init__(
        self,
        settings: AzureSettings,
        prices: PriceBook,
        client: ArmClient,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.prices = prices
        self.client = client
        self.clock = clock
        self._step_notes: list[str] = []
        self._deadline: float | None = None

    # ------------------------------------------------------------------ plumbing

    def _tick(self) -> None:
        if self._deadline is not None and self.clock() >= self._deadline:
            raise OutOfTime

    def _note(self, text: str) -> None:
        if text not in self._step_notes:
            self._step_notes.append(text)

    def _keep(self, resource: Mapping[str, Any]) -> bool:
        location = str(resource.get("location", "")).lower()
        if self.settings.locations and location not in self.settings.locations:
            return False
        if self.settings.tag is None:
            return True
        tags = resource.get("tags")
        key, value = self.settings.tag
        return isinstance(tags, Mapping) and tags.get(key) == value

    def _price(
        self, service: PriceService, group: Group, key: str | None, region: str, what: str
    ) -> tuple[AzurePrice | None, str | None]:
        if key is None:
            return None, f"{what} is not priced by this estimate"
        self.prices.ensure(group, region)
        entry = self.prices.get(service, key, region)
        if entry is None:
            return None, f"No {service} price for {key} in {region} in the price catalog"
        return entry, None

    def _line(
        self,
        day: date,
        service: AzureService,
        component: str,
        resource_id: str,
        name: str | None,
        region: str,
        quantity: Decimal,
        unit: str,
        entry: AzurePrice | None,
        missing: str | None,
        formula: str,
        *,
        daily_fraction: Decimal = Decimal(1),
        per: Decimal = Decimal(1),
        multiplier: Decimal = Decimal(1),
    ) -> AzureDayLine:
        """Price ``quantity`` (in the entry's unit) and keep the arithmetic readable."""
        unit_usd = amount = None
        if entry is not None:
            unit_usd = entry.tiers[0].usd
            amount = money(tiered_cost(quantity / per, entry.tiers) * daily_fraction * multiplier)
            formula = f"{formula} x ${unit_usd.normalize():f} = ${amount:f}"
        return AzureDayLine(
            day=day,
            service=service,
            component=component,
            resource_id=resource_id[:1024],
            resource_name=name,
            region=region,
            quantity=quantity,
            unit=unit,
            unit_usd=unit_usd,
            amount_usd=amount,
            formula=formula,
            note=missing,
        )

    def _metric(
        self,
        resource_id: str,
        metric: str,
        aggregation: str,
        window: SyncWindow,
        *,
        dimension_filter: str | None = None,
    ) -> list[Series]:
        """One metric, hourly, as one series per value of the split dimension (if any)."""
        self._tick()
        start, end = _bounds(window)
        params = {
            "api-version": "2018-01-01",
            "metricnames": metric,
            "aggregation": aggregation,
            "interval": "PT1H",
            "timespan": f"{start:%Y-%m-%dT%H:%M:%SZ}/{end:%Y-%m-%dT%H:%M:%SZ}",
        }
        if dimension_filter:
            params["$filter"] = dimension_filter
            params["top"] = str(MAX_SERIES)
        response = self.client.get(f"{resource_id}/providers/microsoft.insights/metrics", params)
        found: list[Series] = []
        for metric_value in response.get("value", []):
            for series in _dig(metric_value, "timeseries") or []:
                dimensions = {
                    str(_dig(meta, "name", "value")).lower(): str(meta.get("value"))
                    for meta in series.get("metadatavalues", [])
                    if isinstance(meta, Mapping)
                }
                points: list[tuple[datetime, float | None]] = []
                for datum in series.get("data", []):
                    stamp = _stamp(datum.get("timeStamp")) if isinstance(datum, Mapping) else None
                    raw = datum.get(aggregation) if isinstance(datum, Mapping) else None
                    if stamp is not None:
                        points.append((stamp, float(raw) if isinstance(raw, int | float) else None))
                found.append(Series(dimensions=dimensions, points=points))
        if dimension_filter and len(found) >= MAX_SERIES:
            self._note(
                f"A metric for {_short(resource_id)} returned {MAX_SERIES} series, so it may be "
                "missing some."
            )
        return found

    @staticmethod
    def _running_hours(series: list[Series]) -> dict[date, int]:
        """Hours with at least one sample, summed over every series: the resource was running."""
        hours: dict[date, int] = defaultdict(int)
        for one in series:
            for stamp, value in one.points:
                if value:
                    hours[stamp.date()] += 1
        return hours

    # ------------------------------------------------------------------ collect

    def collect(self, window: SyncWindow) -> AzureCollection:
        result = AzureCollection()
        steps: list[tuple[str, tuple[AzureService, ...], Callable[[str, SyncWindow], Any]]] = [
            ("Virtual machines", ("vm",), self._vms),
            ("Virtual machine scale sets", ("vm",), self._scale_sets),
            ("Managed disks", ("disk",), self._disks),
            ("Blob storage", ("blob",), self._blobs),
            ("PostgreSQL flexible servers", ("postgresql",), self._flexible("postgresql")),
            ("MySQL flexible servers", ("mysql",), self._flexible("mysql")),
        ]
        self._step_notes = []
        started = self.clock()
        budget = self.settings.sync_seconds
        self._deadline = started + budget
        timed_out: list[str] = []
        refused: list[str] = []
        reasons: list[str] = []
        for subscription in self.settings.subscriptions:
            label = f"subscription ...{subscription[-4:]}"
            for step_label, services, step in steps:
                if self.clock() - started >= budget:
                    result.complete = False
                    result.not_reached.append(f"{step_label} in {label}")
                    timed_out.append(f"{step_label} in {label}")
                    result.kept_services.extend(services)
                    result.steps.append(
                        StepOutcome(step=step_label, scope=label, state="timed_out")
                    )
                    continue
                try:
                    found = step(subscription, window)
                    result.lines.extend(found)
                    result.steps.append(
                        StepOutcome(step=step_label, scope=label, state="read", lines=len(found))
                    )
                except OutOfTime:
                    # a step that reads many resources stops itself: what it had is not a total
                    result.complete = False
                    result.not_reached.append(f"{step_label} in {label}")
                    timed_out.append(f"{step_label} in {label}")
                    result.kept_services.extend(services)
                    result.steps.append(
                        StepOutcome(step=step_label, scope=label, state="timed_out")
                    )
                except Exception as exc:  # one service's failure must not hide the others
                    result.steps.append(step_outcome(step_label, label, exc))
                    if refused_or_unreachable(exc):
                        # the identity was refused or Azure was not reachable: nothing was read,
                        # so this is not a result and what was stored must not be wiped
                        result.complete = False
                        result.not_reached.append(f"{step_label} in {label}")
                        refused.append(f"{step_label} in {label}")
                        result.kept_services.extend(services)
                        if (why := why_unread(exc)) not in reasons:
                            reasons.append(why)
                        continue
                    code = exc.code if isinstance(exc, ArmError) else plain_failure(exc)
                    result.notes.append(f"{step_label} in {label} was not estimated: {code}")
        result.notes.extend(self.prices.notes)
        result.notes.extend(self._step_notes)
        for line in result.lines:
            if line.note and line.note not in result.notes:
                result.notes.append(line.note)
        if not result.complete:
            result.kept_services = sorted(set(result.kept_services))
            if refused:
                result.notes.insert(
                    0,
                    f"Nothing was read for {', '.join(refused)}: {'; '.join(reasons)}. "
                    "What was stored earlier for those services is kept and may be out of "
                    "date. "
                    + (
                        "Check outbound HTTPS from this host to Azure."
                        if {item.state for item in result.steps if item.state in _UNREAD}
                        == {"unreachable"}
                        else "Check the identity this add-on runs as and its access to the "
                        "subscription."
                    ),
                )
            if timed_out:
                result.notes.insert(
                    0,
                    f"The sync stopped after {budget} seconds, so this was not read: "
                    f"{', '.join(timed_out)}. What was stored earlier for those services is "
                    "kept and may be out of date. Sync a shorter window, or raise "
                    "SEMOSS_COST_AZURE_SYNC_SECONDS.",
                )
        return result

    def _list(self, subscription: str, provider: str, kind: str, version: str) -> Iterator[Any]:
        path = f"/subscriptions/{subscription}/providers/{provider}/{kind}"
        yield from (
            item for item in _pages(self.client, path, {"api-version": version}) if self._keep(item)
        )

    # ------------------------------------------------------------------ virtual machines

    def _vm_line_facts(
        self, size: str, windows: bool, spot: bool, hybrid: bool, region: str
    ) -> tuple[AzurePrice | None, str | None, str]:
        # with Azure Hybrid Benefit the Windows licence is already paid for: price it as Linux
        priced_windows = windows and not hybrid
        entry, missing = self._price(
            "vm",
            "vm",
            vm_key(size, windows=priced_windows, spot=spot),
            region,
            "This virtual machine size",
        )
        parts = [
            size,
            "Windows (Hybrid Benefit)" if windows and hybrid else "Windows" if windows else "Linux",
        ]
        if spot:
            parts.append("Spot")
        return entry, missing, " ".join(parts)

    def _vms(self, subscription: str, window: SyncWindow) -> list[AzureDayLine]:
        lines: list[AzureDayLine] = []
        for machine in self._list(
            subscription, "Microsoft.Compute", "virtualMachines", "2024-07-01"
        ):
            props = machine.get("properties") or {}
            size = str(_dig(props, "hardwareProfile", "vmSize") or "unknown")
            region = str(machine.get("location", "")).lower()
            resource_id = str(machine.get("id", ""))
            entry, missing, component = self._vm_line_facts(
                size,
                _dig(props, "storageProfile", "osDisk", "osType") == "Windows",
                str(props.get("priority", "")).lower() == "spot",
                str(props.get("licenseType", "")) == "Windows_Server",
                region,
            )
            hours = self._running_hours(
                self._metric(resource_id, "Percentage CPU", "count", window)
            )
            for day in days_in(window):
                count = Decimal(hours.get(day, 0))
                if count:
                    lines.append(
                        self._line(
                            day,
                            "vm",
                            component,
                            _short(resource_id),
                            str(machine.get("name") or "") or None,
                            region,
                            count,
                            "hours",
                            entry,
                            missing,
                            f"{count} running hours",
                        )
                    )
        return lines

    def _scale_sets(self, subscription: str, window: SyncWindow) -> list[AzureDayLine]:
        lines: list[AzureDayLine] = []
        for scale_set in self._list(
            subscription, "Microsoft.Compute", "virtualMachineScaleSets", "2024-07-01"
        ):
            props = scale_set.get("properties") or {}
            resource_id = str(scale_set.get("id", ""))
            if str(props.get("orchestrationMode", "Uniform")).lower() == "flexible":
                # instances of a flexible scale set are ordinary virtual machines, already read
                continue
            profile = props.get("virtualMachineProfile") or {}
            size = str(_dig(scale_set, "sku", "name") or "unknown")
            region = str(scale_set.get("location", "")).lower()
            windows = (
                _dig(profile, "storageProfile", "osDisk", "osType") == "Windows"
                or _dig(profile, "osProfile", "windowsConfiguration") is not None
            )
            entry, missing, component = self._vm_line_facts(
                size,
                windows,
                str(profile.get("priority", "")).lower() == "spot",
                str(profile.get("licenseType", "")) == "Windows_Server",
                region,
            )
            hours = self._running_hours(
                self._metric(
                    resource_id,
                    "Percentage CPU",
                    "count",
                    window,
                    dimension_filter="VMName eq '*'",
                )
            )
            for day in days_in(window):
                count = Decimal(hours.get(day, 0))
                if count:
                    lines.append(
                        self._line(
                            day,
                            "vm",
                            f"{component} (scale set)",
                            _short(resource_id),
                            str(scale_set.get("name") or "") or None,
                            region,
                            count,
                            "instance hours",
                            entry,
                            missing,
                            f"{count} running instance hours",
                        )
                    )
        return lines

    # ------------------------------------------------------------------ managed disks

    def _disks(self, subscription: str, window: SyncWindow) -> list[AzureDayLine]:
        lines: list[AzureDayLine] = []
        for disk in self._list(subscription, "Microsoft.Compute", "disks", "2023-10-02"):
            props = disk.get("properties") or {}
            size = props.get("diskSizeGB")
            if not isinstance(size, int) or size <= 0:
                continue
            sku = str(_dig(disk, "sku", "name") or "unknown")
            region = str(disk.get("location", "")).lower()
            key = disk_key(sku, size)
            entry, missing = self._price("disk", "disk", key, region, f"A {sku} disk")
            tier = (key or "").split("|")[0].upper()
            created = _as_date(props.get("timeCreated"))
            resource_id = str(disk.get("id", ""))
            for day in days_in(window):
                if created is not None and created > day:
                    continue
                lines.append(
                    self._line(
                        day,
                        "disk",
                        f"{sku} {tier}".strip(),
                        _short(resource_id),
                        str(disk.get("name") or "") or None,
                        region,
                        Decimal(size),
                        "GB",
                        entry,
                        missing,
                        f"{size} GB disk billed as {tier or 'an unpriced tier'}"
                        f" / {_month_days(day)} days of a month",
                        daily_fraction=Decimal(1) / _month_days(day),
                        per=Decimal(size),
                    )
                )
        return lines

    # ------------------------------------------------------------------ blob storage

    def _blobs(self, subscription: str, window: SyncWindow) -> list[AzureDayLine]:
        lines: list[AzureDayLine] = []
        for account in self._list(
            subscription, "Microsoft.Storage", "storageAccounts", "2023-05-01"
        ):
            props = account.get("properties") or {}
            name = str(account.get("name") or "")
            sku = str(_dig(account, "sku", "name") or "")
            kind = str(account.get("kind") or "")
            reason = None
            if props.get("isHnsEnabled"):
                reason = "it uses Data Lake Storage (hierarchical namespace)"
            elif kind != "StorageV2":
                reason = f"its kind is {kind or 'unknown'}, not general purpose v2"
            elif not sku.startswith("Standard_"):
                reason = "it is a premium account"
            if reason is not None:
                self._note(f"Storage account {name} is not estimated: {reason}.")
                continue
            region = str(account.get("location", "")).lower()
            default_tier = str(props.get("accessTier") or "Hot")
            resource_id = str(account.get("id", ""))
            series = self._metric(
                f"{resource_id}/blobServices/default",
                "BlobCapacity",
                "average",
                window,
                dimension_filter="BlobType eq 'BlockBlob' and Tier eq '*'",
            )
            # capacity held in separate series (a tier, and "untiered" blobs that bill at the
            # account's default tier) adds up within an hour; the day is the mean of its hours
            hourly: dict[tuple[datetime, str], float] = defaultdict(float)
            for one in series:
                tier = one.dimensions.get("tier", default_tier)
                tier = default_tier if tier.lower() in ("untiered", "") else tier
                for stamp, value in one.points:
                    if value is not None:
                        hourly[(stamp, tier)] += value
            samples: dict[tuple[date, str], list[float]] = defaultdict(list)
            for (stamp, tier), total in hourly.items():
                samples[(stamp.date(), tier)].append(total)
            for (day, tier), values in sorted(samples.items()):
                gib = Decimal(str(sum(values) / len(values))) / GIB
                if gib <= 0:
                    continue
                key = blob_key(tier, sku)
                entry, missing = self._price(
                    "blob", "blob", key, region, f"{tier} blob capacity in a {sku} account"
                )
                lines.append(
                    self._line(
                        day,
                        "blob",
                        f"{tier} {sku.removeprefix('Standard_')} capacity",
                        _short(resource_id),
                        name or None,
                        region,
                        gib.quantize(Decimal("0.000001")),
                        "GB",
                        entry,
                        missing,
                        f"{gib:.4f} GB average / {_month_days(day)} days of a month",
                        daily_fraction=Decimal(1) / _month_days(day),
                    )
                )
        return lines

    # ------------------------------------------------------------------ flexible servers

    def _flexible(self, engine: Literal["postgresql", "mysql"]) -> Callable[[str, SyncWindow], Any]:
        provider, version = (
            ("Microsoft.DBforPostgreSQL", "2024-08-01")
            if engine == "postgresql"
            else ("Microsoft.DBforMySQL", "2023-12-30")
        )

        def read(subscription: str, window: SyncWindow) -> list[AzureDayLine]:
            lines: list[AzureDayLine] = []
            for server in self._list(subscription, provider, "flexibleServers", version):
                lines.extend(self._flexible_server(engine, server, window))
            return lines

        return read

    def _flexible_server(
        self, engine: Literal["postgresql", "mysql"], server: Mapping[str, Any], window: SyncWindow
    ) -> list[AzureDayLine]:
        props = server.get("properties") or {}
        size = str(_dig(server, "sku", "name") or "unknown")
        tier = str(_dig(server, "sku", "tier") or "")
        region = str(server.get("location", "")).lower()
        resource_id = str(server.get("id", ""))
        name = str(server.get("name") or "") or None
        # a standby in another zone is billed like the primary
        standby = str(_dig(props, "highAvailability", "mode") or "").lower() == "zoneredundant"
        multiplier = Decimal(2 if standby else 1)
        extra = " x 2 (zone-redundant high availability bills the standby)" if standby else ""
        lines: list[AzureDayLine] = []
        found = db_compute_key(engine, tier, size)
        entry, missing = self._price(
            "db_compute",
            engine,
            found[0] if found else None,
            region,
            f"The server size {size} ({tier or 'unknown tier'})",
        )
        vcores = found[1] if found else 1
        per_vcore = found is not None and found[0].split("|")[1] != "b"
        hours = self._running_hours(self._metric(resource_id, "cpu_percent", "count", window))
        for day in days_in(window):
            count = Decimal(hours.get(day, 0))
            if count:
                billed = count * vcores if per_vcore else count
                unit = "vCore hours" if per_vcore else "hours"
                shown = (
                    f"{vcores} vCores x {count} running hours"
                    if per_vcore
                    else f"{count} running hours"
                )
                lines.append(
                    self._line(
                        day,
                        engine,
                        f"compute {size}",
                        _short(resource_id),
                        name,
                        region,
                        billed,
                        unit,
                        entry,
                        missing,
                        shown + extra,
                        multiplier=multiplier,
                    )
                )
        gigabytes = _dig(props, "storage", "storageSizeGB")
        if isinstance(gigabytes, int) and gigabytes > 0:
            storage, absent = self._price(
                "db_storage", engine, db_storage_key(engine), region, "Server storage"
            )
            created = _as_date(_dig(server, "systemData", "createdAt"))
            for day in days_in(window):
                if created is not None and created > day:
                    continue
                lines.append(
                    self._line(
                        day,
                        engine,
                        "storage",
                        _short(resource_id),
                        name,
                        region,
                        Decimal(gigabytes),
                        "GB",
                        storage,
                        absent,
                        f"{gigabytes} GB provisioned / {_month_days(day)} days of a month" + extra,
                        daily_fraction=Decimal(1) / _month_days(day),
                        multiplier=multiplier,
                    )
                )
        return lines


def service_notes(services: Iterable[str]) -> list[str]:
    """Caveats for the services an estimate holds lines for, one sentence each."""
    notes = {
        "vm": (
            "Virtual machines count each hour with a CPU sample in Azure Monitor, so a machine "
            "that is stopped but not deallocated (still billed) is not counted. Windows is "
            "priced as Linux when Azure Hybrid Benefit is set. Spot machines use the Spot list "
            "rate, which moves. Reservations, savings plans and software licences are excluded."
        ),
        "disk": (
            "Managed disks are priced at the tier their provisioned size falls in, attached or "
            "not. Premium SSD v2 and Ultra disks, bursting, snapshots and transactions are "
            "excluded."
        ),
        "blob": (
            "Blob capacity is the daily average of Azure Monitor's hourly BlobCapacity, priced "
            "by access tier and redundancy. Operations, data transfer, early-deletion fees, Data "
            "Lake Storage, premium accounts and file shares are excluded."
        ),
        "postgresql": (
            "PostgreSQL flexible server compute counts hours with a CPU sample and storage is "
            "the provisioned size; high availability bills the standby too. Backup storage over "
            "the included amount, extra IOPS and throughput, and reserved capacity are excluded."
        ),
        "mysql": (
            "MySQL flexible server compute counts hours with a CPU sample and storage is the "
            "provisioned size; high availability bills the standby too. Backup storage over the "
            "included amount, extra IOPS and throughput, and reserved capacity are excluded."
        ),
    }
    present = set(services)
    return [text for name, text in notes.items() if name in present]
