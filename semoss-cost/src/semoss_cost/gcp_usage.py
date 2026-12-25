"""Estimate Google Cloud cost from observed usage, without Cloud Billing export access.

Reads resource inventory from the Compute Engine and Cloud Storage APIs and usage from Cloud
Monitoring with the process's own Google identity, prices the observed quantities with the
Cloud Billing Catalog, and returns one line per day and resource. Only read calls are made, and
nothing here reads an invoice or a billing export. Every amount is a list-price usage estimate;
a missing price is unavailable, not zero.
"""

import calendar
import os
import re
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, Literal

import httpx
from pydantic import Field, field_validator

from semoss_cost.athena_usage import OutOfTime
from semoss_cost.aws_prices import tiered_cost
from semoss_cost.cloud import CloudCollection, CloudDayLine, StepOutcome, StepState, days_in, money
from semoss_cost.failures import plain_failure
from semoss_cost.gcp_api import (
    COMPUTE_HOST,
    MAX_PAGES,
    MONITORING_HOST,
    STORAGE_HOST,
    ApiClient,
    GcpApiError,
    pages,
)
from semoss_cost.gcp_prices import (
    GcpPrice,
    PriceBook,
    PriceService,
    family_of,
    storage_key,
    vm_key,
)
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

GcpService = Literal["compute", "disk", "storage"]
# Nothing is excluded from the shared pools yet: no GCP service here is model spend.
GCP_POOL_EXCLUDED: frozenset[str] = frozenset()
GIB = Decimal(1024**3)
HOUR = Decimal(3600)
PROJECT = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
LOCATION = re.compile(r"^[a-z0-9-]{2,40}$")
_CUSTOM = re.compile(r"(?:^|-)custom-(\d+)-(\d+)(-ext)?$")
_PRIVATE = re.compile(
    r"[A-Za-z0-9._-]+@[A-Za-z0-9.-]+\.gserviceaccount\.com|projects/\d{6,}",
)
_STORAGE_CLASSES = {
    "STANDARD": ("standard", None),
    "NEARLINE": ("nearline", None),
    "COLDLINE": ("coldline", None),
    "ARCHIVE": ("archive", None),
    "REGIONAL": ("standard", "region"),
    "MULTI_REGIONAL": ("standard", "multi"),
}
_LOCATION_TYPES = {"region": "region", "multi-region": "multi", "dual-region": "dual"}


def mask_ids(text: str) -> str:
    """Service-account addresses and project numbers identify the account, so they are hidden."""
    return _PRIVATE.sub("<id>", text)


class GcpSettings(Model):
    enabled: bool = False
    projects: list[Annotated[str, Field(pattern=PROJECT.pattern)]] = Field(
        default_factory=list, max_length=100
    )
    # Count only resources in these regions or bucket locations; empty means every one.
    locations: list[Annotated[str, Field(pattern=LOCATION.pattern)]] = Field(
        default_factory=list, max_length=100
    )
    label: tuple[str, str] | None = None
    price_file: Path | None = None
    price_api: bool = False
    # A sync stops starting new reads once it has run this long, and says what it left out.
    sync_seconds: Annotated[int, Field(ge=10, le=3600)] = 300

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "GcpSettings":
        values = os.environ if env is None else env
        flag = values.get("SEMOSS_COST_GCP_ENABLED", "false")
        if flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_GCP_ENABLED must be true or false")
        if flag == "false":
            return cls()
        projects = [
            item.strip()
            for item in values.get("SEMOSS_COST_GCP_PROJECTS", "").split(",")
            if item.strip()
        ]
        if not projects:
            raise ValueError("Set SEMOSS_COST_GCP_PROJECTS to use GCP estimates")
        if any(not PROJECT.match(item) for item in projects):
            raise ValueError("SEMOSS_COST_GCP_PROJECTS must be project ids, not names or numbers")
        locations = [
            item.strip().lower()
            for item in values.get("SEMOSS_COST_GCP_LOCATIONS", "").split(",")
            if item.strip()
        ]
        if any(not LOCATION.match(item) for item in locations):
            raise ValueError("SEMOSS_COST_GCP_LOCATIONS must be names like us-central1,eu")
        label: tuple[str, str] | None = None
        if values.get("SEMOSS_COST_GCP_LABEL"):
            key, separator, value = values["SEMOSS_COST_GCP_LABEL"].partition("=")
            if not key or not separator:
                raise ValueError("SEMOSS_COST_GCP_LABEL must look like key=value")
            label = (key, value)
        price_flag = values.get("SEMOSS_COST_GCP_PRICE_API", "false")
        if price_flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_GCP_PRICE_API must be true or false")
        seconds = values.get("SEMOSS_COST_GCP_SYNC_SECONDS", "300")
        if not seconds.isdecimal() or not 10 <= int(seconds) <= 3600:
            raise ValueError("SEMOSS_COST_GCP_SYNC_SECONDS must be a whole number from 10 to 3600")
        return cls(
            enabled=True,
            projects=projects,
            locations=locations,
            label=label,
            price_file=Path(values["SEMOSS_COST_GCP_PRICE_FILE"])
            if values.get("SEMOSS_COST_GCP_PRICE_FILE")
            else None,
            price_api=price_flag == "true",
            sync_seconds=int(seconds),
        )


class GcpDayLine(CloudDayLine):
    cloud: Literal["gcp"] = "gcp"
    service: GcpService

    @field_validator("resource_id", "resource_name", "formula", "note", mode="before")
    @classmethod
    def _without_ids(cls, value: object) -> object:
        return mask_ids(value) if isinstance(value, str) else value


class GcpCollection(CloudCollection):
    lines: list[GcpDayLine] = Field(default_factory=list)  # type: ignore[assignment]

    @field_validator("notes", mode="before")
    @classmethod
    def _notes_without_ids(cls, value: object) -> object:
        if isinstance(value, list):
            return [mask_ids(item) if isinstance(item, str) else item for item in value]
        return value


# ----------------------------------------------------------------------------------- helpers


def _month_days(day: date) -> int:
    return calendar.monthrange(day.year, day.month)[1]


def _stamp(value: object) -> datetime | None:
    if isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return None


def _created(value: object) -> date | None:
    stamp = _stamp(value)
    return None if stamp is None else stamp.astimezone(UTC).date()


def _bounds(window: SyncWindow) -> tuple[datetime, datetime]:
    start = datetime(window.start.year, window.start.month, window.start.day, tzinfo=UTC)
    end = datetime(window.end.year, window.end.month, window.end.day, tzinfo=UTC)
    return start, end


def _leaf(url: object) -> str:
    """The last part of a Google resource URL (``.../zones/us-central1-a`` is ``us-central1-a``)."""
    return str(url or "").rstrip("/").rsplit("/", 1)[-1]


def _region_of_zone(zone: str) -> str:
    return zone.rsplit("-", 1)[0] if re.search(r"-[a-z]$", zone) else zone


def _number(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


# what GcpApiError codes mean "the identity was not accepted" (as opposed to "not allowed")
_REFUSED_CODES = frozenset({"UNAUTHENTICATED", "TOKEN_REFRESH_FAILED", "NO_TOKEN"})


def refused_or_unreachable(exc: BaseException) -> bool:
    """True when a read says nothing about one service: Google refused the identity (a 401, or
    no access token could be had), or Google could not be reached at all. An answer that names
    another problem (permission denied, not found, throttled) is not this."""
    if isinstance(exc, GcpApiError):
        return exc.status == 401 or exc.code in _REFUSED_CODES
    return isinstance(exc, httpx.TransportError)


def why_unread(exc: BaseException) -> str:
    """The reason in words; never the library's own text, which can name projects and accounts."""
    if isinstance(exc, GcpApiError):
        if exc.code in ("TOKEN_REFRESH_FAILED", "NO_TOKEN"):
            return "Google would not give this add-on an access token for its identity"
        return "Google rejected the credentials (invalid or expired)"
    reason = plain_failure(exc)
    return "Google could not be reached" if reason == "the call failed" else reason


_UNREAD = ("refused", "unreachable")  # states that mean nothing could be read


def step_outcome(step: str, scope: str, exc: BaseException) -> StepOutcome:
    """How one Google read ended, in words an administrator can act on."""
    state: StepState
    if refused_or_unreachable(exc):
        state = "unreachable" if isinstance(exc, httpx.TransportError) else "refused"
        reason = why_unread(exc)
    elif isinstance(exc, GcpApiError) and (exc.status == 403 or exc.code == "PERMISSION_DENIED"):
        state = "denied"
        reason = "this service account is not allowed to read it"
    else:
        state = "failed"
        reason = exc.code if isinstance(exc, GcpApiError) else plain_failure(exc)
    return StepOutcome(step=step, scope=scope, state=state, reason=reason)


class Series(Model):
    labels: dict[str, str]
    points: list[tuple[datetime, float]]


class GcpCollector:
    def __init__(
        self,
        settings: GcpSettings,
        prices: PriceBook,
        client: ApiClient,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.prices = prices
        self.client = client
        self.clock = clock
        self._step_notes: list[str] = []
        self._deadline: float | None = None
        self._machines: dict[tuple[str, str, str], tuple[int, int] | None] = {}

    # ------------------------------------------------------------------ plumbing

    def _tick(self) -> None:
        if self._deadline is not None and self.clock() >= self._deadline:
            raise OutOfTime

    def _note(self, text: str) -> None:
        if text not in self._step_notes:
            self._step_notes.append(text)

    def _keep(self, labels: object, *places: str) -> bool:
        if self.settings.locations and not any(
            place.lower() in self.settings.locations for place in places if place
        ):
            return False
        if self.settings.label is None:
            return True
        key, value = self.settings.label
        return isinstance(labels, Mapping) and labels.get(key) == value

    def _line(
        self,
        day: date,
        service: GcpService,
        component: str,
        resource_id: str,
        name: str | None,
        region: str,
        quantity: Decimal,
        unit: str,
        missing: str | None,
        formula: str,
        *,
        amount: Decimal | None = None,
        unit_usd: Decimal | None = None,
        detail: str = "",
    ) -> GcpDayLine:
        if amount is not None:
            formula = f"{formula}{detail} = ${amount:f}"
        return GcpDayLine(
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

    def _price(
        self, service: PriceService, key: str | None, region: str, what: str
    ) -> tuple[GcpPrice | None, str | None]:
        if key is None:
            return None, f"{what} is not priced by this estimate"
        entry = self.prices.get(service, key, region)
        if entry is None:
            return None, f"No {service} price for {key} in {region} in the price catalog"
        return entry, None

    def _series(self, project: str, metric: str, aligner: str, window: SyncWindow) -> list[Series]:
        """One Cloud Monitoring metric, aligned to hours, one series per resource."""
        self._tick()
        start, end = _bounds(window)
        params = {
            "filter": f'metric.type = "{metric}"',
            "interval.startTime": f"{start:%Y-%m-%dT%H:%M:%SZ}",
            "interval.endTime": f"{end:%Y-%m-%dT%H:%M:%SZ}",
            "aggregation.alignmentPeriod": "3600s",
            "aggregation.perSeriesAligner": aligner,
            "view": "FULL",
            "pageSize": "1000",
        }
        found: list[Series] = []
        for item in pages(
            self.client,
            f"{MONITORING_HOST}/v3/projects/{project}/timeSeries",
            params,
            "timeSeries",
        ):
            self._tick()
            labels: dict[str, str] = {}
            for part in ("metric", "resource"):
                block = item.get(part)
                inner = block.get("labels") if isinstance(block, Mapping) else None
                if isinstance(inner, Mapping):
                    labels.update({str(k): str(v) for k, v in inner.items()})
            points: list[tuple[datetime, float]] = []
            for point in item.get("points", []) or []:
                if not isinstance(point, Mapping):
                    continue
                interval = point.get("interval")
                value = point.get("value")
                stamp = _stamp(interval.get("endTime")) if isinstance(interval, Mapping) else None
                number = None
                if isinstance(value, Mapping):
                    number = _number(value.get("int64Value"))
                    if number is None:
                        number = _number(value.get("doubleValue"))
                if stamp is not None and number is not None:
                    points.append((stamp, number))
            found.append(Series(labels=labels, points=points))
        return found

    @staticmethod
    def _day_of(stamp: datetime) -> date:
        # a point is stamped with the end of its hour, so the hour belongs to the instant before
        return (stamp - timedelta(seconds=1)).astimezone(UTC).date()

    def _aggregated(self, project: str, kind: str) -> Iterator[tuple[str, Mapping[str, Any]]]:
        url = f"{COMPUTE_HOST}/compute/v1/projects/{project}/aggregated/{kind}"
        query = {"maxResults": "500", "returnPartialSuccess": "true"}
        for _ in range(MAX_PAGES):
            page = self.client.get(url, query)
            items = page.get("items")
            if isinstance(items, Mapping):
                for scope, body in items.items():
                    for item in (body.get(kind) if isinstance(body, Mapping) else None) or []:
                        if isinstance(item, Mapping):
                            yield str(scope), item
            token = page.get("nextPageToken")
            if not isinstance(token, str) or not token:
                return
            query["pageToken"] = token

    # ------------------------------------------------------------------ collect

    def collect(self, window: SyncWindow) -> GcpCollection:
        result = GcpCollection()
        steps: list[tuple[str, tuple[GcpService, ...], Callable[[str, SyncWindow], Any]]] = [
            ("Compute Engine instances", ("compute",), self._instances),
            ("Persistent Disk", ("disk",), self._disks),
            ("Cloud Storage", ("storage",), self._buckets),
        ]
        self._step_notes = []
        started = self.clock()
        budget = self.settings.sync_seconds
        self._deadline = started + budget
        timed_out: list[str] = []
        refused: list[str] = []
        reasons: list[str] = []
        for project in self.settings.projects:
            for label, services, step in steps:
                if self.clock() - started >= budget:
                    result.complete = False
                    result.not_reached.append(f"{label} in {project}")
                    timed_out.append(f"{label} in {project}")
                    result.kept_services.extend(services)
                    result.steps.append(StepOutcome(step=label, scope=project, state="timed_out"))
                    continue
                try:
                    found = step(project, window)
                    result.lines.extend(found)
                    result.steps.append(
                        StepOutcome(step=label, scope=project, state="read", lines=len(found))
                    )
                except OutOfTime:
                    result.complete = False
                    result.not_reached.append(f"{label} in {project}")
                    timed_out.append(f"{label} in {project}")
                    result.kept_services.extend(services)
                    result.steps.append(StepOutcome(step=label, scope=project, state="timed_out"))
                except Exception as exc:  # one service's failure must not hide the others
                    result.steps.append(step_outcome(label, project, exc))
                    if refused_or_unreachable(exc):
                        # the identity was refused or Google was not reachable: nothing was
                        # read, so this is not a result and what was stored must not be wiped
                        result.complete = False
                        result.not_reached.append(f"{label} in {project}")
                        refused.append(f"{label} in {project}")
                        result.kept_services.extend(services)
                        if (why := why_unread(exc)) not in reasons:
                            reasons.append(why)
                        continue
                    code = exc.code if isinstance(exc, GcpApiError) else plain_failure(exc)
                    result.notes.append(f"{label} in {project} was not estimated: {code}")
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
                        "Check outbound HTTPS from this host to Google Cloud."
                        if {item.state for item in result.steps if item.state in _UNREAD}
                        == {"unreachable"}
                        else "Check the service account this add-on runs as and its access to "
                        "the project."
                    ),
                )
            if timed_out:
                result.notes.insert(
                    0,
                    f"The sync stopped after {budget} seconds, so this was not read: "
                    f"{', '.join(timed_out)}. What was stored earlier for those services is "
                    "kept and may be out of date. Sync a shorter window, or raise "
                    "SEMOSS_COST_GCP_SYNC_SECONDS.",
                )
        return result

    # ------------------------------------------------------------------ compute engine

    def _machine(self, project: str, zone: str, machine_type: str) -> tuple[int, int] | None:
        """(vCPUs, memory in MiB) of a machine type, from its name when custom, else from Google."""
        custom = _CUSTOM.search(machine_type)
        if custom:
            if custom.group(3):
                return None  # extended memory is a separate SKU this estimate does not read
            return int(custom.group(1)), int(custom.group(2))
        slot = (project, zone, machine_type)
        if slot not in self._machines:
            try:
                body = self.client.get(
                    f"{COMPUTE_HOST}/compute/v1/projects/{project}/zones/{zone}"
                    f"/machineTypes/{machine_type}"
                )
            except GcpApiError as exc:
                if refused_or_unreachable(exc):
                    raise  # the identity was refused part-way: collect() reports it, not a note
                # one machine type Google will not describe must not hide the other instances
                self._note(f"Machine type {machine_type} in {zone} could not be read: {exc.code}")
                self._machines[slot] = None
                return None
            cpus, memory = body.get("guestCpus"), body.get("memoryMb")
            self._machines[slot] = (
                (int(cpus), int(memory))
                if isinstance(cpus, int) and isinstance(memory, int) and cpus > 0 and memory > 0
                else None
            )
        return self._machines[slot]

    def _instances(self, project: str, window: SyncWindow) -> list[GcpDayLine]:
        uptime: dict[str, dict[date, Decimal]] = defaultdict(lambda: defaultdict(Decimal))
        for series in self._series(
            project, "compute.googleapis.com/instance/uptime", "ALIGN_SUM", window
        ):
            instance_id = series.labels.get("instance_id")
            if instance_id is None:
                continue
            for stamp, seconds in series.points:
                if seconds > 0:
                    uptime[instance_id][self._day_of(stamp)] += Decimal(str(seconds)) / HOUR
        lines: list[GcpDayLine] = []
        for scope, instance in self._aggregated(project, "instances"):
            zone = _leaf(instance.get("zone")) or _leaf(scope)
            region = _region_of_zone(zone)
            hours = uptime.get(str(instance.get("id")))
            if not hours or not self._keep(instance.get("labels"), region):
                continue
            self._tick()
            lines.extend(self._instance_lines(project, zone, region, instance, hours, window))
        return lines

    def _instance_lines(
        self,
        project: str,
        zone: str,
        region: str,
        instance: Mapping[str, Any],
        hours: Mapping[date, Decimal],
        window: SyncWindow,
    ) -> list[GcpDayLine]:
        machine = _leaf(instance.get("machineType")) or "unknown"
        scheduling = instance.get("scheduling")
        spot = isinstance(scheduling, Mapping) and (
            scheduling.get("provisioningModel") == "SPOT" or scheduling.get("preemptible") is True
        )
        family = family_of(machine)
        specs = self._machine(project, zone, machine) if family else None
        core = ram = None
        missing: str | None = None
        if family is None:
            missing = (
                f"The machine type {machine} is a shared-core or unknown type "
                "and is not priced by this estimate"
            )
        elif specs is None:
            missing = f"The size of machine type {machine} could not be read, so it is not priced"
        else:
            core, absent = self._price("vm_core", vm_key(family, spot=spot), region, "vCPU")
            ram, absent_ram = self._price("vm_ram", vm_key(family, spot=spot), region, "Memory")
            missing = absent or absent_ram
        rate = detail = None
        if core is not None and ram is not None and specs is not None:
            vcpus, memory = specs
            gib = (Decimal(memory) / 1024).normalize()
            core_usd, ram_usd = core.tiers[0].usd, ram.tiers[0].usd
            rate = money(vcpus * core_usd + gib * ram_usd)
            detail = f" x ({vcpus} vCPU x ${core_usd:f} + {gib:f} GB x ${ram_usd:f})"
        name = str(instance.get("name") or "")
        lines: list[GcpDayLine] = []
        for day in days_in(window):
            count = hours.get(day, Decimal(0)).quantize(Decimal("0.0001"))
            if count <= 0:
                continue
            lines.append(
                self._line(
                    day,
                    "compute",
                    f"{machine} {'Spot' if spot else 'on-demand'}",
                    f"{zone}/{name}",
                    name or None,
                    region,
                    count,
                    "hours",
                    missing,
                    f"{count:f} running hours",
                    amount=None if rate is None else money(count * rate),
                    unit_usd=rate,
                    detail=detail or "",
                )
            )
        return lines

    # ------------------------------------------------------------------ persistent disk

    def _disks(self, project: str, window: SyncWindow) -> list[GcpDayLine]:
        lines: list[GcpDayLine] = []
        for scope, disk in self._aggregated(project, "disks"):
            kind = _leaf(disk.get("type"))
            size = _number(disk.get("sizeGb"))
            if size is None or size <= 0:
                continue
            regional = bool(disk.get("region")) or scope.startswith("regions/")
            place = (
                _leaf(disk.get("region"))
                if regional
                else _region_of_zone(_leaf(disk.get("zone")) or _leaf(scope))
            )
            if not self._keep(disk.get("labels"), place):
                continue
            self._tick()
            key = None if not kind.startswith("pd-") else f"{'regional-' if regional else ''}{kind}"
            entry, missing = self._price("disk", key, place, f"A {kind or 'unknown'} disk")
            gib = Decimal(str(int(size)))
            created = _created(disk.get("creationTimestamp"))
            name = str(disk.get("name") or "")
            for day in days_in(window):
                if created is not None and created > day:
                    continue
                fraction = Decimal(1) / _month_days(day)
                amount = None if entry is None else money(tiered_cost(gib, entry.tiers) * fraction)
                lines.append(
                    self._line(
                        day,
                        "disk",
                        f"{'regional ' if regional else ''}{kind}",
                        f"{_leaf(disk.get('zone') or disk.get('region')) or place}/{name}",
                        name or None,
                        place,
                        gib,
                        "GB",
                        missing,
                        f"{gib} GB / {_month_days(day)} days of a month",
                        amount=amount,
                        unit_usd=None if entry is None else entry.tiers[0].usd,
                        detail="" if entry is None else f" x ${entry.tiers[0].usd:f}",
                    )
                )
        return lines

    # ------------------------------------------------------------------ cloud storage

    def _buckets(self, project: str, window: SyncWindow) -> list[GcpDayLine]:
        buckets = {
            str(item.get("name")): item
            for item in pages(
                self.client,
                f"{STORAGE_HOST}/storage/v1/b",
                {"project": project, "maxResults": "500"},
                "items",
            )
        }
        hourly: dict[tuple[str, str, str, datetime], float] = defaultdict(float)
        for series in self._series(
            project, "storage.googleapis.com/storage/total_bytes", "ALIGN_MEAN", window
        ):
            name = series.labels.get("bucket_name")
            if name is None:
                continue
            for stamp, size in series.points:
                hourly[
                    (
                        name,
                        series.labels.get("storage_class", ""),
                        series.labels.get("location", ""),
                        stamp,
                    )
                ] += size
        daily: dict[tuple[str, str, str, date], list[float]] = defaultdict(list)
        for (name, storage_class, location, stamp), size in hourly.items():
            daily[(name, storage_class, location, self._day_of(stamp))].append(size)
        lines: list[GcpDayLine] = []
        for (name, storage_class, metric_location, day), sizes in sorted(daily.items()):
            meta = buckets.get(name, {})
            location = str(meta.get("location") or metric_location).lower()
            if not location or not self._keep(meta.get("labels"), location):
                continue
            self._tick()
            gib = Decimal(str(sum(sizes) / len(sizes))) / GIB
            if gib <= 0:
                continue
            mapped = _STORAGE_CLASSES.get(storage_class.upper())
            scope = _LOCATION_TYPES.get(str(meta.get("locationType") or "").lower())
            key = None
            if mapped is not None:
                scope = mapped[1] or scope
                key = storage_key(mapped[0], scope) if scope else None
            entry, missing = self._price(
                "storage",
                key,
                location,
                f"{storage_class or 'Unclassed'} storage in a bucket in {location}",
            )
            amount = (
                None if entry is None else money(tiered_cost(gib, entry.tiers) / _month_days(day))
            )
            lines.append(
                self._line(
                    day,
                    "storage",
                    f"{storage_class.lower() or 'unknown'} {scope or 'unknown'} capacity",
                    name,
                    name,
                    location,
                    gib.quantize(Decimal("0.000001")),
                    "GB",
                    missing,
                    f"{gib:.4f} GB average / {_month_days(day)} days of a month",
                    amount=amount,
                    unit_usd=None if entry is None else entry.tiers[0].usd,
                    detail="" if entry is None else f" x ${entry.tiers[0].usd:f}",
                )
            )
        return lines


def service_notes(services: Iterable[str]) -> list[str]:
    """Caveats for the services an estimate holds lines for, one sentence each."""
    notes = {
        "compute": (
            "Compute Engine counts the hours Cloud Monitoring reports an instance as up, priced "
            "from its machine family's vCPU and memory rates (Spot or on-demand). Sustained-use "
            "and committed-use discounts, GPUs, local SSDs, operating-system licences and "
            "shared-core machine types are excluded."
        ),
        "disk": (
            "Persistent Disk is priced per GB of provisioned size, attached or not. Snapshots, "
            "images, Hyperdisk and provisioned IOPS or throughput are excluded."
        ),
        "storage": (
            "Cloud Storage capacity is the daily average of Cloud Monitoring's stored bytes per "
            "bucket and storage class, priced for the bucket's location. Operations, retrieval "
            "and early-deletion fees, replication and network egress are excluded."
        ),
    }
    present = set(services)
    return [text for name, text in notes.items() if name in present]
