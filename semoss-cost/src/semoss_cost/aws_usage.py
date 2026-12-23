"""Estimate AWS cost from observed usage when billing and Cost Explorer are unavailable.

Reads resource inventory and CloudWatch metrics with the process's own AWS identity (the
default credential chain, normally an instance or task role), prices the observed quantities
with the price catalog, and returns one line per day and resource. Nothing here reads an
invoice. Every amount is a list-price usage estimate; a missing price is unavailable, not zero.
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
from typing import Annotated, Any, Literal, Protocol

from pydantic import Field, field_validator

from semoss_cost.athena_usage import MB, TB, AthenaReader, OutOfTime, day_totals
from semoss_cost.aws_prices import (
    IndexedCatalog,
    PriceEntry,
    PriceService,
    money,
    price_key,
    suggest_model_names,
    tiered_cost,
)
from semoss_cost.costing import CostPool
from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

GIB = Decimal(1024**3)
HOURS_PER_DAY = Decimal(24)
MILLION = Decimal(1_000_000)
AwsService = Literal[
    "ec2",
    "ebs",
    "rds",
    "s3",
    "fargate",
    "bedrock",
    "elb",
    "nat",
    "efs",
    "secret",
    "kms",
    "logs",
    "opensearch",
    "elasticache",
    "redshift",
    "athena",
]
RDS_STORAGE_TYPES = {
    "gp2": "General Purpose",
    "gp3": "General Purpose-GP3",
    "io1": "Provisioned IOPS",
    "io2": "Provisioned IOPS-IO2",
    "standard": "Magnetic",
}


class AwsSettings(Model):
    enabled: bool = False
    regions: list[str] = Field(default_factory=list, max_length=20)
    tag: tuple[str, str] | None = None
    price_file: Path | None = None
    price_api: bool = False
    bedrock_models: dict[str, str] = Field(default_factory=dict, max_length=500)
    bedrock_engines: dict[str, str] = Field(default_factory=dict, max_length=500)
    # Optional: Bedrock model-invocation logging to CloudWatch Logs, for the call-by-call check.
    bedrock_log_group: Annotated[str, Field(pattern=r"^[A-Za-z0-9_./#-]{1,512}$")] | None = None
    bedrock_log_region: Annotated[str, Field(pattern=r"^[a-z0-9-]{5,30}$")] | None = None
    # Count only calls whose caller identity contains this text (normally the role SEMOSS runs as).
    bedrock_caller: Annotated[str, Field(pattern=r"^[A-Za-z0-9_+=,.@:/-]{1,256}$")] | None = None
    # A sync stops starting new services once it has run this long, and says what it left out.
    sync_seconds: Annotated[int, Field(ge=10, le=3600)] = 300
    # SEMOSS database ids that point at Athena, so a query with no tagged Athena query is found.
    athena_engines: list[Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")]] = Field(
        default_factory=list, max_length=500
    )

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "AwsSettings":
        values = os.environ if env is None else env
        flag = values.get("SEMOSS_COST_AWS_ENABLED", "false")
        if flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_AWS_ENABLED must be true or false")
        if flag == "false":
            return cls()
        regions = [
            item.strip()
            for item in (
                values.get("SEMOSS_COST_AWS_REGIONS")
                or values.get("AWS_REGION")
                or values.get("AWS_DEFAULT_REGION")
                or ""
            ).split(",")
            if item.strip()
        ]
        if not regions:
            raise ValueError("Set SEMOSS_COST_AWS_REGIONS (or AWS_REGION) to use AWS estimates")
        tag: tuple[str, str] | None = None
        if values.get("SEMOSS_COST_AWS_TAG"):
            key, separator, value = values["SEMOSS_COST_AWS_TAG"].partition("=")
            if not key or not separator:
                raise ValueError("SEMOSS_COST_AWS_TAG must look like Key=Value")
            tag = (key, value)
        models: dict[str, str] = {}
        for pair in filter(None, values.get("SEMOSS_COST_AWS_BEDROCK_MODELS", "").split(";")):
            model_id, separator, name = pair.partition("=")
            if not model_id.strip() or not separator or not name.strip():
                raise ValueError("SEMOSS_COST_AWS_BEDROCK_MODELS must look like id=Name;id=Name")
            models[model_id.strip()] = name.strip()
        engines: dict[str, str] = {}
        for pair in filter(None, values.get("SEMOSS_COST_AWS_BEDROCK_ENGINES", "").split(";")):
            engine_id, separator, model_id = pair.partition("=")
            if not engine_id.strip() or not separator or not model_id.strip():
                raise ValueError(
                    "SEMOSS_COST_AWS_BEDROCK_ENGINES must look like engine-id=bedrock-model-id;..."
                )
            engines[engine_id.strip()] = model_id.strip()
        price_flag = values.get("SEMOSS_COST_AWS_PRICE_API", "false")
        if price_flag not in ("true", "false"):
            raise ValueError("SEMOSS_COST_AWS_PRICE_API must be true or false")
        seconds = values.get("SEMOSS_COST_AWS_SYNC_SECONDS", "300")
        if not seconds.isdecimal() or not 10 <= int(seconds) <= 3600:
            raise ValueError("SEMOSS_COST_AWS_SYNC_SECONDS must be a whole number from 10 to 3600")
        return cls(
            enabled=True,
            sync_seconds=int(seconds),
            regions=regions,
            tag=tag,
            price_file=Path(values["SEMOSS_COST_AWS_PRICE_FILE"])
            if values.get("SEMOSS_COST_AWS_PRICE_FILE")
            else None,
            price_api=price_flag == "true",
            bedrock_models=models,
            bedrock_engines=engines,
            bedrock_log_group=values.get("SEMOSS_COST_AWS_BEDROCK_LOG_GROUP") or None,
            bedrock_log_region=values.get("SEMOSS_COST_AWS_BEDROCK_LOG_REGION") or None,
            bedrock_caller=values.get("SEMOSS_COST_AWS_BEDROCK_CALLER") or None,
            athena_engines=[
                item.strip()
                for item in values.get("SEMOSS_COST_AWS_ATHENA_ENGINES", "").split(",")
                if item.strip()
            ],
        )


_ARN = re.compile(r"arn:aws[a-z-]*:[a-z0-9-]+:[a-z0-9-]*:[0-9]*:([^\s,;'\"]+)")
_TYPE_PREFIXES = ("service/", "application-inference-profile/", "inference-profile/")


def scrub_arns(text: str) -> str:
    """Replace every ARN with its resource part, so an account id is never kept or returned.

    ``arn:aws:ecs:us-east-1:123456789012:service/cluster/web`` becomes ``cluster/web``. A
    value without an ARN comes back unchanged."""

    def resource(match: re.Match[str]) -> str:
        part = match.group(1)
        for prefix in _TYPE_PREFIXES:
            if part.startswith(prefix):
                return part[len(prefix) :]
        return part

    return _ARN.sub(resource, text)


_ACCOUNT_ID = re.compile(r"(?<!\d)\d{12}(?!\d)")


def mask_account_ids(text: str) -> str:
    """Hide a 12-digit run, which is how an AWS account id appears inside a name.

    Bucket names follow the convention ``logs-123456789012-us-east-1``, so an id can sit in a
    resource name that is not an ARN. Any 12-digit run is masked, whether or not it is this
    account's id: it is only a display name, and the add-on never learns the account id."""
    return _ACCOUNT_ID.sub("<account>", text)


class AwsDayLine(Model):
    day: date
    service: AwsService
    component: str
    resource_id: str = Field(min_length=1, max_length=1024)
    resource_name: str | None = Field(default=None, max_length=512)
    region: str
    quantity: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]
    unit: str
    unit_usd: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    amount_usd: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)] | None = None
    formula: str = Field(max_length=1024)
    note: str | None = Field(default=None, max_length=512)

    @field_validator("resource_id", "resource_name", "note", mode="before")
    @classmethod
    def _without_account_ids(cls, value: object) -> object:
        # Also runs when a stored row is read back, so rows saved before this existed
        # are returned without the account id too.
        return mask_account_ids(scrub_arns(value)) if isinstance(value, str) else value

    @field_validator("formula", mode="before")
    @classmethod
    def _formula_without_arns(cls, value: object) -> object:
        # a formula holds quantities, which can be 12 digits long, so only ARNs are removed
        return scrub_arns(value) if isinstance(value, str) else value

    @property
    def key(self) -> tuple[str, str, str, str, str]:
        return (self.day.isoformat(), self.service, self.component, self.resource_id, self.region)


class AwsCollection(Model):
    lines: list[AwsDayLine] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)
    # False when the time budget ran out; ``not_reached`` then names what was never read.
    complete: bool = True
    not_reached: list[str] = Field(default_factory=list)
    # (region, service) pairs whose earlier stored lines a partial sync must keep
    kept_services: list[str] = Field(default_factory=list)

    @field_validator("notes", mode="before")
    @classmethod
    def _notes_without_arns(cls, value: object) -> object:
        if isinstance(value, list):
            return [
                mask_account_ids(scrub_arns(item)) if isinstance(item, str) else item
                for item in value
            ]
        return value


class Paginator(Protocol):
    def paginate(self, **kwargs: Any) -> Iterable[Mapping[str, Any]]: ...


class Client(Protocol):
    def get_paginator(self, operation: str) -> Paginator: ...


class Session(Protocol):
    def client(self, service: str, region_name: str | None = None) -> Any: ...


# Every call gives up quickly: an endpoint that cannot be reached would otherwise hold a sync
# for minutes (60 s to connect, five attempts) before it said so.
CONNECT_SECONDS = 5
READ_SECONDS = 30
MAX_ATTEMPTS = 3


class _BoundedSession:
    """boto3's session, with every client created under short time limits."""

    def __init__(self, session: Any, config: Any) -> None:
        self._session = session
        self._config = config

    def client(self, service: str, region_name: str | None = None) -> Any:
        return self._session.client(service, region_name=region_name, config=self._config)


def default_session() -> Session:
    try:
        import boto3
        from botocore.config import Config
    except ImportError as exc:  # pragma: no cover - depends on the optional extra
        raise RuntimeError("Install the aws extra: uv sync --extra aws") from exc
    config = Config(
        connect_timeout=CONNECT_SECONDS,
        read_timeout=READ_SECONDS,
        retries={"max_attempts": MAX_ATTEMPTS, "mode": "standard"},
    )
    return _BoundedSession(boto3.Session(), config)


def days_in(window: SyncWindow) -> list[date]:
    return [window.start + timedelta(days=n) for n in range((window.end - window.start).days)]


def _month_days(day: date) -> int:
    return calendar.monthrange(day.year, day.month)[1]


def _as_date(value: object) -> date | None:
    if isinstance(value, datetime):
        return value.astimezone(UTC).date() if value.tzinfo else value.date()
    return None


def _pages(client: Any, operation: str, key: str, **kwargs: Any) -> Iterator[Mapping[str, Any]]:
    for page in client.get_paginator(operation).paginate(**kwargs):
        yield from page.get(key, [])


# a sync asks CloudWatch about each log group, so the number it reads is bounded
MAX_LOG_GROUPS = 500


def _hours_on(day: date, start: object, end: object) -> Decimal:
    """Hours of the UTC ``day`` a resource existed, from its start to its end (or still running).

    A start or end that is not a time counts as not bounding the day."""
    first = datetime.combine(day, datetime.min.time(), tzinfo=UTC)
    low, high = first, first + timedelta(days=1)
    if isinstance(start, datetime):
        low = max(low, start if start.tzinfo else start.replace(tzinfo=UTC))
    if isinstance(end, datetime):
        high = min(high, end if end.tzinfo else end.replace(tzinfo=UTC))
    seconds = (high - low).total_seconds()
    return Decimal(0) if seconds <= 0 else (Decimal(str(seconds)) / 3600).quantize(Decimal("0.01"))


def _bounds(window: SyncWindow) -> tuple[datetime, datetime]:
    zero = datetime.min.time()
    return (
        datetime.combine(window.start, zero, tzinfo=UTC),
        datetime.combine(window.end, zero, tzinfo=UTC),
    )


class AwsCollector:
    def __init__(
        self,
        settings: AwsSettings,
        catalog: IndexedCatalog | None,
        session: Session | None = None,
        *,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.catalog = catalog
        self.session = session
        self.now = now
        self.clock = clock
        self._step_notes: list[str] = []
        self._deadline: float | None = None

    # ------------------------------------------------------------------ plumbing

    def _client(self, service: str, region: str) -> Any:
        if self.session is None:
            self.session = default_session()
        return self.session.client(service, region_name=region)

    def _tag_ok(self, tags: object) -> bool:
        if self.settings.tag is None:
            return True
        key, value = self.settings.tag
        if isinstance(tags, Mapping):
            return tags.get(key) == value
        # EC2, RDS and S3 name the fields Key/Value; ECS names them key/value.
        return any(
            isinstance(tag, Mapping)
            and (tag.get("Key") or tag.get("key")) == key
            and (tag.get("Value") if "Value" in tag else tag.get("value")) == value
            for tag in (tags if isinstance(tags, list) else [])
        )

    def _price(
        self, service: PriceService, key: str, region: str
    ) -> tuple[PriceEntry | None, str | None]:
        entry = self.catalog.get(service, key, region) if self.catalog else None
        if entry is None:
            return None, f"No {service} price for {key} in {region} in the price catalog"
        return entry, None

    def _line(
        self,
        day: date,
        service: AwsService,
        component: str,
        resource_id: str,
        name: str | None,
        region: str,
        quantity: Decimal,
        unit: str,
        entry: PriceEntry | None,
        missing: str | None,
        formula: str,
        *,
        daily_fraction: Decimal = Decimal(1),
        per: Decimal = Decimal(1),
        amount: Decimal | None = None,
    ) -> AwsDayLine:
        """Price ``quantity`` (in the entry's unit) and keep the arithmetic readable."""
        unit_usd = None
        if entry is not None:
            unit_usd = entry.tiers[0].usd
            if amount is None:
                amount = money(tiered_cost(quantity / per, entry.tiers) * daily_fraction)
            formula = f"{formula} x ${unit_usd.normalize():f} = ${amount:f}"
        else:
            amount = None
        return AwsDayLine(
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

    def _hourly(
        self, cw: Any, namespace: str, metric: str, dimension: str, value: str, window: SyncWindow
    ) -> dict[date, int]:
        """Hours with at least one CloudWatch sample: the resource was running that hour."""
        start, end = _bounds(window)
        response = cw.get_metric_statistics(
            Namespace=namespace,
            MetricName=metric,
            Dimensions=[{"Name": dimension, "Value": value}],
            StartTime=start,
            EndTime=end,
            Period=3600,
            Statistics=["SampleCount"],
        )
        hours: dict[date, int] = defaultdict(int)
        for point in response.get("Datapoints", []):
            stamp = _as_date(point.get("Timestamp"))
            if stamp is not None and point.get("SampleCount", 0) > 0:
                hours[stamp] += 1
        return hours

    # ------------------------------------------------------------------ services

    def collect(self, window: SyncWindow) -> AwsCollection:
        result = AwsCollection()
        self._step_notes = []
        steps: list[tuple[str, tuple[AwsService, ...], Callable[..., list[AwsDayLine]]]] = [
            ("EC2 and EBS", ("ec2", "ebs"), self._ec2_and_ebs),
            ("RDS", ("rds",), self._rds),
            ("S3", ("s3",), self._s3),
            ("Fargate", ("fargate",), self._fargate),
            ("Bedrock", ("bedrock",), self._bedrock),
            ("Load balancers", ("elb",), self._elb),
            ("NAT gateways", ("nat",), self._nat),
            ("EFS", ("efs",), self._efs),
            ("Secrets Manager", ("secret",), self._secrets),
            ("KMS keys", ("kms",), self._kms),
            ("CloudWatch Logs", ("logs",), self._logs),
            ("OpenSearch", ("opensearch",), self._opensearch),
            ("ElastiCache", ("elasticache",), self._elasticache),
            ("Redshift", ("redshift",), self._redshift),
            ("Athena", ("athena",), self._athena),
        ]
        self._step_notes = []
        started = self.clock()
        budget = self.settings.sync_seconds
        self._deadline = started + budget
        for region in self.settings.regions:
            for label, services, step in steps:
                if self.clock() - started >= budget:
                    result.complete = False
                    result.not_reached.append(f"{label} in {region}")
                    result.kept_services.extend(services)
                    continue
                try:
                    result.lines.extend(step(region, window))
                except OutOfTime:
                    # a step that reads many pages stops itself: what it had is not a total
                    result.complete = False
                    result.not_reached.append(f"{label} in {region}")
                    result.kept_services.extend(services)
                except Exception as exc:  # one service's failure must not hide the others
                    code = getattr(exc, "response", {}).get("Error", {}).get("Code")
                    result.notes.append(
                        f"{label} in {region} was not estimated: {code or type(exc).__name__}"
                    )
        result.notes.extend(self._step_notes)
        for line in result.lines:
            if line.note and line.note not in result.notes:
                result.notes.append(line.note)
        if not result.complete:
            result.kept_services = sorted(set(result.kept_services))
            result.notes.insert(
                0,
                f"The sync stopped after {budget} seconds, so this was not read: "
                f"{', '.join(result.not_reached)}. What was stored earlier for those services is "
                "kept and may be out of date. Sync a shorter window, or raise "
                "SEMOSS_COST_AWS_SYNC_SECONDS.",
            )
        summary = unpriced_models_note(result.lines)
        if summary:
            # the unpriced-models summary leads, unless the sync stopped early: then the
            # stop note stays first, because it says the whole result is incomplete
            result.notes.insert(1 if not result.complete else 0, summary)
        return result

    def _daily_sums(
        self,
        cw: Any,
        namespace: str,
        metric: str,
        dimensions: list[dict[str, str]],
        window: SyncWindow,
        statistic: str = "Sum",
    ) -> dict[date, Decimal]:
        """CloudWatch's daily (UTC) sum, or ``statistic``, of one metric; a day with no sample
        is absent."""
        start, end = _bounds(window)
        response = cw.get_metric_statistics(
            Namespace=namespace,
            MetricName=metric,
            Dimensions=dimensions,
            StartTime=start,
            EndTime=end,
            Period=86400,
            Statistics=[statistic],
        )
        sums: dict[date, Decimal] = {}
        for point in response.get("Datapoints", []):
            stamp = _as_date(point.get("Timestamp"))
            if stamp is not None and statistic in point:
                sums[stamp] = sums.get(stamp, Decimal(0)) + Decimal(str(point[statistic]))
        return sums

    def _elb(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        elbv2, cw = self._client("elbv2", region), self._client("cloudwatch", region)
        lines: list[AwsDayLine] = []
        for balancer in _pages(elbv2, "describe_load_balancers", "LoadBalancers"):
            kind = {"application": "application", "network": "network"}.get(
                str(balancer.get("Type")), ""
            )
            if not kind:
                continue  # gateway and classic balancers are not priced here
            arn = str(balancer["LoadBalancerArn"])
            if self.settings.tag:
                described = elbv2.describe_tags(ResourceArns=[arn]).get("TagDescriptions", [])
                if not self._tag_ok([tag for item in described for tag in item.get("Tags", [])]):
                    continue
            name = str(balancer["LoadBalancerName"])
            created = balancer.get("CreatedTime")
            label = "ALB" if kind == "application" else "NLB"
            hours_price, hours_missing = self._price("elb_hour", kind, region)
            lcu_price, lcu_missing = self._price("elb_lcu", kind, region)
            lcus = self._daily_sums(
                cw,
                "AWS/ApplicationELB" if kind == "application" else "AWS/NetworkELB",
                "ConsumedLCUs",
                # the dimension is the end of the ARN: app/<name>/<id> or net/<name>/<id>
                [{"Name": "LoadBalancer", "Value": arn.partition("loadbalancer/")[2]}],
                window,
            )
            for day in days_in(window):
                hours = _hours_on(day, created, None)
                if hours:
                    lines.append(
                        self._line(
                            day,
                            "elb",
                            f"{label} hours",
                            name,
                            None,
                            region,
                            hours,
                            "hours",
                            hours_price,
                            hours_missing,
                            f"{hours} hours provisioned",
                        )
                    )
                total = lcus.get(day)
                if total is not None:
                    capacity = (total / 60).quantize(Decimal("0.0001"))
                    lines.append(
                        self._line(
                            day,
                            "elb",
                            f"{label} capacity units",
                            name,
                            None,
                            region,
                            capacity,
                            "LCU-hours",
                            lcu_price,
                            lcu_missing,
                            f"{total.normalize():f} ConsumedLCUs per-minute samples / 60",
                        )
                    )
        return lines

    def _nat(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        ec2, cw = self._client("ec2", region), self._client("cloudwatch", region)
        lines: list[AwsDayLine] = []
        hours_price, hours_missing = self._price("nat_hour", "standard", region)
        bytes_price, bytes_missing = self._price("nat_gb", "standard", region)
        for gateway in _pages(ec2, "describe_nat_gateways", "NatGateways"):
            if gateway.get("State") == "failed" or not self._tag_ok(gateway.get("Tags", [])):
                continue
            identifier = str(gateway["NatGatewayId"])
            name = next(
                (t["Value"] for t in gateway.get("Tags", []) if t.get("Key") == "Name"), None
            )
            created, deleted = gateway.get("CreateTime"), gateway.get("DeleteTime")
            dimension = [{"Name": "NatGatewayId", "Value": identifier}]
            moved = [
                self._daily_sums(cw, "AWS/NATGateway", metric, dimension, window)
                for metric in ("BytesInFromSource", "BytesInFromDestination")
            ]
            for day in days_in(window):
                hours = _hours_on(day, created, deleted)
                if hours:
                    lines.append(
                        self._line(
                            day,
                            "nat",
                            "NAT gateway hours",
                            identifier,
                            name,
                            region,
                            hours,
                            "hours",
                            hours_price,
                            hours_missing,
                            f"{hours} hours provisioned",
                        )
                    )
                if any(day in series for series in moved):
                    total = sum((series.get(day, Decimal(0)) for series in moved), Decimal(0))
                    gib = (total / GIB).quantize(Decimal("0.0001"))
                    lines.append(
                        self._line(
                            day,
                            "nat",
                            "NAT gateway data processed",
                            identifier,
                            name,
                            region,
                            gib,
                            "GB",
                            bytes_price,
                            bytes_missing,
                            f"{total.normalize():f} bytes in from source and destination / 2^30",
                        )
                    )
        return lines

    def _efs(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        efs = self._client("efs", region)
        lines: list[AwsDayLine] = []
        for system in _pages(efs, "describe_file_systems", "FileSystems"):
            if not self._tag_ok(system.get("Tags", [])):
                continue
            identifier = str(system["FileSystemId"])
            name = system.get("Name") or None
            size = system.get("SizeInBytes", {})
            one_zone = bool(system.get("AvailabilityZoneName"))
            created = _as_date(system.get("CreationTime"))
            # an older response reports one total, which is all standard storage
            standard = size.get("ValueInStandard", size.get("Value"))
            tiers = [
                ("general", "Standard", standard),
                ("ia", "Infrequent Access", size.get("ValueInIA")),
                ("archive", "Archive", size.get("ValueInArchive")),
            ]
            for class_key, label, stored in tiers:
                if not stored:
                    continue
                key = f"{class_key}-one-zone" if one_zone and class_key != "archive" else class_key
                entry, missing = self._price("efs_storage", key, region)
                gib = (Decimal(int(stored)) / GIB).quantize(Decimal("0.0001"))
                for day in days_in(window):
                    if created is not None and created > day:
                        continue
                    lines.append(
                        self._line(
                            day,
                            "efs",
                            f"{label} storage",
                            identifier,
                            name,
                            region,
                            gib,
                            "GB",
                            entry,
                            missing,
                            f"{gib} GB (the current size, assumed for each day) / "
                            f"{_month_days(day)} days of a month",
                            daily_fraction=Decimal(1) / _month_days(day),
                        )
                    )
        return lines

    def _monthly(
        self,
        service: AwsService,
        component: str,
        resource_id: str,
        region: str,
        window: SyncWindow,
        span: tuple[date | None, date | None],
        price: tuple[PriceEntry | None, str | None],
        what: str,
    ) -> list[AwsDayLine]:
        """One item priced per month: one line a day, a day's share, while it exists."""
        start, end = span
        lines = []
        for day in days_in(window):
            if (start is not None and start > day) or (end is not None and end <= day):
                continue
            lines.append(
                self._line(
                    day,
                    service,
                    component,
                    resource_id,
                    None,
                    region,
                    Decimal(1),
                    what,
                    price[0],
                    price[1],
                    f"1 {what} / {_month_days(day)} days of a month",
                    daily_fraction=Decimal(1) / _month_days(day),
                )
            )
        return lines

    def _secrets(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        # only the list of secrets is read, never a secret's value
        client = self._client("secretsmanager", region)
        price = self._price("secret_month", "standard", region)
        lines: list[AwsDayLine] = []
        for secret in _pages(client, "list_secrets", "SecretList"):
            if not self._tag_ok(secret.get("Tags", [])):
                continue
            span = (_as_date(secret.get("CreatedDate")), None)
            lines.extend(
                self._monthly(
                    "secret", "Secret", str(secret["Name"]), region, window, span, price, "secret"
                )
            )
        return lines

    def _kms(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        client = self._client("kms", region)
        price = self._price("kms_key_month", "customer", region)
        lines: list[AwsDayLine] = []
        for item in _pages(client, "list_keys", "Keys"):
            key_id = str(item["KeyId"])
            key = client.describe_key(KeyId=key_id).get("KeyMetadata", {})
            # AWS-managed keys are free, and a key waiting for deletion is not billed
            if key.get("KeyManager") != "CUSTOMER" or key.get("KeyState") in (
                "PendingDeletion",
                "PendingReplicaDeletion",
                "Unavailable",
            ):
                continue
            if self.settings.tag:
                found = client.list_resource_tags(KeyId=key_id).get("Tags", [])
                tags = [{"Key": t.get("TagKey"), "Value": t.get("TagValue")} for t in found]
                if not self._tag_ok(tags):
                    continue
            span = (_as_date(key.get("CreationDate")), _as_date(key.get("DeletionDate")))
            lines.extend(
                self._monthly(
                    "kms", "Customer managed key", key_id, region, window, span, price, "key"
                )
            )
        return lines

    def _logs(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        logs, cw = self._client("logs", region), self._client("cloudwatch", region)
        ingest, ingest_missing = self._price("logs_ingest", "standard", region)
        stored, stored_missing = self._price("logs_storage", "standard", region)
        # the infrequent-access class has its own ingestion price, which is not read
        groups = [
            group
            for group in _pages(logs, "describe_log_groups", "logGroups")
            if group.get("logGroupClass", "STANDARD") == "STANDARD"
        ]
        # the busiest groups first: the metric call for each group is where a sync spends time
        groups.sort(key=lambda g: int(g.get("storedBytes", 0)), reverse=True)
        if len(groups) > MAX_LOG_GROUPS:
            self._step_notes.append(
                f"CloudWatch Logs in {region}: {len(groups)} log groups found; only the "
                f"{MAX_LOG_GROUPS} with the most stored data were estimated."
            )
            groups = groups[:MAX_LOG_GROUPS]
        lines: list[AwsDayLine] = []
        for group in groups:
            name = str(group["logGroupName"])
            if self.settings.tag:
                tags = logs.list_tags_log_group(logGroupName=name).get("tags", {})
                if not self._tag_ok(tags):
                    continue
            made = group.get("creationTime")
            created = (
                datetime.fromtimestamp(int(made) / 1000, UTC).date()
                if isinstance(made, int | float)
                else None
            )
            incoming = self._daily_sums(
                cw, "AWS/Logs", "IncomingBytes", [{"Name": "LogGroupName", "Value": name}], window
            )
            size = (Decimal(int(group.get("storedBytes", 0))) / GIB).quantize(Decimal("0.0001"))
            for day in days_in(window):
                total = incoming.get(day)
                if total:
                    gib = (total / GIB).quantize(Decimal("0.0001"))
                    lines.append(
                        self._line(
                            day,
                            "logs",
                            "Log ingestion",
                            name,
                            None,
                            region,
                            gib,
                            "GB",
                            ingest,
                            ingest_missing,
                            f"{total.normalize():f} bytes ingested / 2^30",
                        )
                    )
                if size and (created is None or created <= day):
                    lines.append(
                        self._line(
                            day,
                            "logs",
                            "Log storage",
                            name,
                            None,
                            region,
                            size,
                            "GB",
                            stored,
                            stored_missing,
                            f"{size} GB (the current stored size, assumed for each day) / "
                            f"{_month_days(day)} days of a month",
                            daily_fraction=Decimal(1) / _month_days(day),
                        )
                    )
        return lines

    def _opensearch(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        client = self._client("opensearch", region)
        names = [str(d["DomainName"]) for d in client.list_domain_names().get("DomainNames", [])]
        lines: list[AwsDayLine] = []
        for start in range(0, len(names), 5):  # describe_domains takes at most five names
            found = client.describe_domains(DomainNames=names[start : start + 5])
            for domain in found.get("DomainStatusList", []):
                if domain.get("Deleted"):
                    continue
                if self.settings.tag:
                    tags = client.list_tags(ARN=domain["ARN"]).get("TagList", [])
                    if not self._tag_ok(tags):
                        continue
                lines.extend(self._opensearch_domain(domain, region, window))
        return lines

    def _opensearch_domain(
        self, domain: Mapping[str, Any], region: str, window: SyncWindow
    ) -> list[AwsDayLine]:
        # a domain's creation time is not in its description, so it is assumed to have run
        # for every day of the window
        name = str(domain["DomainName"])
        config = domain.get("ClusterConfig", {})
        data_nodes = int(config.get("InstanceCount") or 0)
        groups = [("Data nodes", config.get("InstanceType"), data_nodes)]
        if config.get("DedicatedMasterEnabled"):
            groups.append(
                (
                    "Dedicated master nodes",
                    config.get("DedicatedMasterType"),
                    int(config.get("DedicatedMasterCount") or 0),
                )
            )
        if config.get("WarmEnabled"):
            groups.append(
                ("UltraWarm nodes", config.get("WarmType"), int(config.get("WarmCount") or 0))
            )
        ebs = domain.get("EBSOptions", {})
        media = {"gp2": "gp2", "gp3": "gp3", "io1": "piops", "standard": "magnetic"}.get(
            str(ebs.get("VolumeType", "")).lower(), "unknown"
        )
        volume_gb = Decimal(0)
        if ebs.get("EBSEnabled"):
            volume_gb = Decimal(int(ebs.get("VolumeSize") or 0) * data_nodes)
        storage, storage_missing = self._price("os_volume", media, region)
        lines: list[AwsDayLine] = []
        for label, kind, count in groups:
            if not kind or count <= 0:
                continue
            entry, missing = self._price("os_instance", str(kind), region)
            hours = Decimal(count) * HOURS_PER_DAY
            for day in days_in(window):
                lines.append(
                    self._line(
                        day,
                        "opensearch",
                        f"{label} {kind}",
                        name,
                        None,
                        region,
                        hours,
                        "node-hours",
                        entry,
                        missing,
                        f"{count} nodes x 24 hours",
                    )
                )
        if volume_gb:
            for day in days_in(window):
                lines.append(
                    self._line(
                        day,
                        "opensearch",
                        f"EBS storage {media}",
                        name,
                        None,
                        region,
                        volume_gb,
                        "GB",
                        storage,
                        storage_missing,
                        f"{volume_gb} GB / {_month_days(day)} days of a month",
                        daily_fraction=Decimal(1) / _month_days(day),
                    )
                )
        return lines

    def _elasticache(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        client, cw = self._client("elasticache", region), self._client("cloudwatch", region)
        lines: list[AwsDayLine] = []
        for cluster in _pages(client, "describe_cache_clusters", "CacheClusters"):
            if self.settings.tag:
                found = client.list_tags_for_resource(ResourceName=cluster["ARN"])
                if not self._tag_ok(found.get("TagList", [])):
                    continue
            identifier = str(cluster["CacheClusterId"])
            engine = str(cluster.get("Engine", "unknown")).lower()
            kind = str(cluster.get("CacheNodeType", "unknown"))
            nodes = Decimal(int(cluster.get("NumCacheNodes") or 1))
            entry, missing = self._price("cache_node", f"{kind}|{engine}", region)
            for day in days_in(window):
                hours = _hours_on(day, cluster.get("CacheClusterCreateTime"), None)
                if hours > 0:
                    lines.append(
                        self._line(
                            day,
                            "elasticache",
                            f"{kind} {engine}",
                            identifier,
                            None,
                            region,
                            hours * nodes,
                            "node-hours",
                            entry,
                            missing,
                            f"{nodes} nodes x {hours} hours",
                        )
                    )
        for cache in _pages(client, "describe_serverless_caches", "ServerlessCaches"):
            if self.settings.tag:
                found = client.list_tags_for_resource(ResourceName=cache["ARN"])
                if not self._tag_ok(found.get("TagList", [])):
                    continue
            lines.extend(self._serverless_cache(cw, cache, region, window))
        return lines

    def _serverless_cache(
        self, cw: Any, cache: Mapping[str, Any], region: str, window: SyncWindow
    ) -> list[AwsDayLine]:
        name = str(cache["ServerlessCacheName"])
        engine = str(cache.get("Engine", "unknown")).lower()
        dimensions = [{"Name": "clusterId", "Value": name}]
        ecpus = self._daily_sums(
            cw, "AWS/ElastiCache", "ElastiCacheProcessingUnits", dimensions, window
        )
        stored = self._daily_sums(
            cw, "AWS/ElastiCache", "BytesUsedForCache", dimensions, window, "Average"
        )
        processing, processing_missing = self._price("cache_ecpu", engine, region)
        data, data_missing = self._price("cache_gb_hour", engine, region)
        lines: list[AwsDayLine] = []
        for day in days_in(window):
            if day in ecpus:
                lines.append(
                    self._line(
                        day,
                        "elasticache",
                        f"Serverless processing {engine}",
                        name,
                        None,
                        region,
                        ecpus[day],
                        "ECPU",
                        processing,
                        processing_missing,
                        f"{ecpus[day]:f} ECPUs consumed",
                    )
                )
            if day in stored:
                gb_hours = (stored[day] / GIB * HOURS_PER_DAY).quantize(Decimal("0.0001"))
                lines.append(
                    self._line(
                        day,
                        "elasticache",
                        f"Serverless data {engine}",
                        name,
                        None,
                        region,
                        gb_hours,
                        "GB-hours",
                        data,
                        data_missing,
                        f"{gb_hours} GB-hours (average size x 24)",
                    )
                )
        return lines

    def _athena(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        entry, missing = self._price("athena_tb", "standard", region)
        reader = AthenaReader(self.settings.tag, self._client, now=self.now)
        deadline = self._deadline
        read = reader.read_region(
            region,
            window,
            lambda: deadline is not None and self.clock() >= deadline,
        )
        self._step_notes.extend(read.notes)
        totals, reserved = day_totals(read.queries)
        if reserved:
            self._step_notes.append(
                f"Athena in {region}: {reserved} queries ran on provisioned capacity, which is "
                "billed by the DPU-hour; they are not estimated."
            )
        lines: list[AwsDayLine] = []
        for total in totals:
            terabytes = (Decimal(total.billed_bytes) / TB).quantize(Decimal("1e-12"))
            lines.append(
                self._line(
                    total.day,
                    "athena",
                    "Data scanned",
                    total.workgroup,
                    None,
                    region,
                    terabytes,
                    "TB",
                    entry,
                    missing,
                    f"{total.queries} queries billed {Decimal(total.billed_bytes) / MB:,.1f} MB "
                    f"({Decimal(total.scanned_bytes) / MB:,.1f} MB scanned, 10 MB minimum each) "
                    f"= {terabytes:f} TB",
                )
            )
        return lines

    def _redshift(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        client, cw = self._client("redshift", region), self._client("cloudwatch", region)
        lines: list[AwsDayLine] = []
        for cluster in _pages(client, "describe_clusters", "Clusters"):
            if not self._tag_ok(cluster.get("Tags", [])):
                continue
            identifier = str(cluster["ClusterIdentifier"])
            kind = str(cluster.get("NodeType", "unknown"))
            nodes = Decimal(int(cluster.get("NumberOfNodes") or 1))
            entry, missing = self._price("redshift_node", kind, region)
            # a paused cluster reports no samples, so only running hours are counted
            hours = self._hourly(
                cw, "AWS/Redshift", "CPUUtilization", "ClusterIdentifier", identifier, window
            )
            for day in days_in(window):
                count = Decimal(hours.get(day, 0))
                if count:
                    lines.append(
                        self._line(
                            day,
                            "redshift",
                            kind,
                            identifier,
                            None,
                            region,
                            count * nodes,
                            "node-hours",
                            entry,
                            missing,
                            f"{nodes} nodes x {count} running hours",
                        )
                    )
        return lines

    def _ec2_and_ebs(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        ec2, cw = self._client("ec2", region), self._client("cloudwatch", region)
        lines: list[AwsDayLine] = []
        filters = (
            [{"Name": f"tag:{self.settings.tag[0]}", "Values": [self.settings.tag[1]]}]
            if self.settings.tag
            else []
        )
        for reservation in _pages(ec2, "describe_instances", "Reservations", Filters=filters):
            for instance in reservation.get("Instances", []):
                if instance.get("State", {}).get("Name") == "terminated":
                    continue
                identifier = str(instance["InstanceId"])
                system = "windows" if instance.get("Platform") == "windows" else "linux"
                kind = str(instance.get("InstanceType", "unknown"))
                entry, missing = self._price("ec2", f"{kind}|{system}", region)
                name = next(
                    (t["Value"] for t in instance.get("Tags", []) if t.get("Key") == "Name"), None
                )
                hours = self._hourly(
                    cw, "AWS/EC2", "CPUUtilization", "InstanceId", identifier, window
                )
                for day in days_in(window):
                    count = Decimal(hours.get(day, 0))
                    if count:
                        lines.append(
                            self._line(
                                day,
                                "ec2",
                                f"{kind} {system}",
                                identifier,
                                name,
                                region,
                                count,
                                "hours",
                                entry,
                                missing,
                                f"{count} running hours",
                            )
                        )
        for volume in _pages(ec2, "describe_volumes", "Volumes", Filters=filters):
            created = _as_date(volume.get("CreateTime"))
            kind = str(volume.get("VolumeType", "unknown"))
            size = Decimal(int(volume.get("Size", 0)))
            entry, missing = self._price("ebs", kind, region)
            for day in days_in(window):
                if created is not None and created > day:
                    continue
                lines.append(
                    self._line(
                        day,
                        "ebs",
                        f"{kind} storage",
                        str(volume["VolumeId"]),
                        None,
                        region,
                        size,
                        "GB",
                        entry,
                        missing,
                        f"{size} GB / {_month_days(day)} days of a month",
                        daily_fraction=Decimal(1) / _month_days(day),
                    )
                )
        return lines

    def _hourly_totals(
        self, cw: Any, namespace: str, metric: str, dimension: str, value: str, window: SyncWindow
    ) -> dict[date, Decimal]:
        """Each hour's average of a metric, added up per UTC day (a capacity metric becomes
        capacity-hours)."""
        start, end = _bounds(window)
        response = cw.get_metric_statistics(
            Namespace=namespace,
            MetricName=metric,
            Dimensions=[{"Name": dimension, "Value": value}],
            StartTime=start,
            EndTime=end,
            Period=3600,
            Statistics=["Average"],
        )
        totals: dict[date, Decimal] = {}
        for point in response.get("Datapoints", []):
            stamp = _as_date(point.get("Timestamp"))
            if stamp is not None and "Average" in point:
                totals[stamp] = totals.get(stamp, Decimal(0)) + Decimal(str(point["Average"]))
        return totals

    def _note_aurora(self) -> None:
        note = (
            "Aurora Serverless v2 capacity is each hour's average ACUs from CloudWatch, added "
            "up per day. Aurora storage is the cluster volume's used size; I/O requests "
            "(standard storage), backups beyond the free allowance and snapshots are excluded."
        )
        if note not in self._step_notes:
            self._step_notes.append(note)

    def _aurora_storage(
        self, rds: Any, cw: Any, region: str, window: SyncWindow
    ) -> list[AwsDayLine]:
        """Aurora bills the volume's used size (not an allocated size), so it comes from the
        cluster's VolumeBytesUsed metric."""
        lines: list[AwsDayLine] = []
        for cluster in _pages(rds, "describe_db_clusters", "DBClusters"):
            if not str(cluster.get("Engine", "")).lower().startswith("aurora"):
                continue
            if not self._tag_ok(cluster.get("TagList", [])):
                continue
            identifier = str(cluster["DBClusterIdentifier"])
            tier = "io-optimized" if cluster.get("StorageType") == "aurora-iopt1" else "standard"
            entry, missing = self._price("aurora_storage", tier, region)
            used = self._daily_sums(
                cw,
                "AWS/RDS",
                "VolumeBytesUsed",
                [{"Name": "DBClusterIdentifier", "Value": identifier}],
                window,
                "Average",
            )
            for day in days_in(window):
                if day not in used:
                    continue
                self._note_aurora()
                size = (used[day] / GIB).quantize(Decimal("0.0001"))
                lines.append(
                    self._line(
                        day,
                        "rds",
                        f"Aurora storage ({tier})",
                        identifier,
                        None,
                        region,
                        size,
                        "GB",
                        entry,
                        missing,
                        f"{size} GB / {_month_days(day)} days of a month",
                        daily_fraction=Decimal(1) / _month_days(day),
                    )
                )
        return lines

    def _rds(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        rds, cw = self._client("rds", region), self._client("cloudwatch", region)
        lines: list[AwsDayLine] = []
        for db in _pages(rds, "describe_db_instances", "DBInstances"):
            if self.settings.tag:
                tags = rds.list_tags_for_resource(ResourceName=db["DBInstanceArn"]).get(
                    "TagList", []
                )
                if not self._tag_ok(tags):
                    continue
            identifier = str(db["DBInstanceIdentifier"])
            engine = str(db.get("Engine", "unknown")).lower()
            option = "multi-az" if db.get("MultiAZ") else "single-az"
            klass = str(db.get("DBInstanceClass", "unknown"))
            io_optimized = db.get("StorageType") == "aurora-iopt1"
            if klass == "db.serverless":
                lines.extend(
                    self._aurora_capacity(cw, identifier, engine, io_optimized, region, window)
                )
                continue
            suffix = "|io-optimized" if io_optimized else ""
            entry, missing = self._price("rds", f"{klass}|{engine}|{option}{suffix}", region)
            hours = self._hourly(
                cw, "AWS/RDS", "CPUUtilization", "DBInstanceIdentifier", identifier, window
            )
            created = _as_date(db.get("InstanceCreateTime"))
            storage_kind = RDS_STORAGE_TYPES.get(str(db.get("StorageType", "gp2")), "unknown")
            storage, storage_missing = self._price(
                "rds_storage", f"{storage_kind}|{engine}|{option}", region
            )
            # an Aurora instance reports an allocated size of 1 GB; its storage is billed by
            # the cluster volume's used size, which is read below
            size = Decimal(0 if engine.startswith("aurora") else int(db.get("AllocatedStorage", 0)))
            for day in days_in(window):
                count = Decimal(hours.get(day, 0))
                if count:
                    lines.append(
                        self._line(
                            day,
                            "rds",
                            f"{klass} {engine} {option}",
                            identifier,
                            None,
                            region,
                            count,
                            "hours",
                            entry,
                            missing,
                            f"{count} running hours",
                        )
                    )
                if size and (created is None or created <= day):
                    lines.append(
                        self._line(
                            day,
                            "rds",
                            f"{engine} storage",
                            identifier,
                            None,
                            region,
                            size,
                            "GB",
                            storage,
                            storage_missing,
                            f"{size} GB / {_month_days(day)} days of a month",
                            daily_fraction=Decimal(1) / _month_days(day),
                        )
                    )
        lines.extend(self._aurora_storage(rds, cw, region, window))
        return lines

    def _aurora_capacity(
        self,
        cw: Any,
        identifier: str,
        engine: str,
        io_optimized: bool,
        region: str,
        window: SyncWindow,
    ) -> list[AwsDayLine]:
        tier = "io-optimized" if io_optimized else "standard"
        entry, missing = self._price("aurora_acu", f"{engine}|{tier}", region)
        self._note_aurora()
        capacity = self._hourly_totals(
            cw, "AWS/RDS", "ServerlessDatabaseCapacity", "DBInstanceIdentifier", identifier, window
        )
        return [
            self._line(
                day,
                "rds",
                f"Aurora Serverless v2 {engine} ({tier})",
                identifier,
                None,
                region,
                capacity[day].quantize(Decimal("0.0001")),
                "ACU-hours",
                entry,
                missing,
                f"{capacity[day].quantize(Decimal('0.0001'))} ACU-hours (each hour's average)",
            )
            for day in days_in(window)
            if day in capacity
        ]

    def _s3(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        s3, cw = self._client("s3", region), self._client("cloudwatch", region)
        start, end = _bounds(window)
        sizes: dict[str, dict[date, Decimal]] = {}
        for bucket in s3.list_buckets().get("Buckets", []):
            name = str(bucket["Name"])
            location = s3.get_bucket_location(Bucket=name).get("LocationConstraint") or "us-east-1"
            if location != region:
                continue
            if self.settings.tag:
                try:
                    tags = s3.get_bucket_tagging(Bucket=name).get("TagSet", [])
                except Exception:
                    tags = []  # a bucket without tags simply does not match
                if not self._tag_ok(tags):
                    continue
            points = cw.get_metric_statistics(
                Namespace="AWS/S3",
                MetricName="BucketSizeBytes",
                Dimensions=[
                    {"Name": "BucketName", "Value": name},
                    {"Name": "StorageType", "Value": "StandardStorage"},
                ],
                StartTime=start,
                EndTime=end,
                Period=86400,
                Statistics=["Average"],
            ).get("Datapoints", [])
            by_day = {
                d: Decimal(str(p["Average"])) / GIB
                for p in points
                if (d := _as_date(p.get("Timestamp"))) is not None
            }
            if by_day:
                sizes[name] = by_day
        entry, missing = self._price("s3_standard", "standard", region)
        lines: list[AwsDayLine] = []
        for day in days_in(window):
            present = {name: by_day[day] for name, by_day in sizes.items() if day in by_day}
            total = sum(present.values(), Decimal(0))
            if not total:
                continue
            for name, gigabytes in present.items():
                # Tiers apply to the account's total, so each bucket takes its share of it.
                share = gigabytes / total
                amount = (
                    money(tiered_cost(total, entry.tiers) / _month_days(day) * share)
                    if entry is not None
                    else None
                )
                lines.append(
                    self._line(
                        day,
                        "s3",
                        "Standard storage",
                        name,
                        None,
                        region,
                        gigabytes,
                        "GB",
                        entry,
                        missing,
                        f"{gigabytes:.3f} GB of {total:.3f} GB total Standard storage, "
                        f"1/{_month_days(day)} of a month, tiered",
                        amount=amount,
                    )
                )
        return lines

    def _fargate(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        ecs = self._client("ecs", region)
        lines: list[AwsDayLine] = []
        for cluster in _pages(ecs, "list_clusters", "clusterArns"):
            arns = list(_pages(ecs, "list_services", "serviceArns", cluster=cluster))
            for offset in range(0, len(arns), 10):
                described = ecs.describe_services(
                    cluster=cluster, services=arns[offset : offset + 10], include=["TAGS"]
                )
                for service in described.get("services", []):
                    providers = {
                        item.get("capacityProvider")
                        for item in service.get("capacityProviderStrategy", [])
                    }
                    if service.get("launchType") != "FARGATE" and "FARGATE" not in providers:
                        continue
                    if not self._tag_ok(service.get("tags", [])):
                        continue
                    lines.extend(self._fargate_service(ecs, service, region, window))
        return lines

    def _fargate_service(
        self, ecs: Any, service: Mapping[str, Any], region: str, window: SyncWindow
    ) -> list[AwsDayLine]:
        running = Decimal(int(service.get("runningCount", 0)))
        task = ecs.describe_task_definition(taskDefinition=service["taskDefinition"])[
            "taskDefinition"
        ]
        arch = "arm" if task.get("runtimePlatform", {}).get("cpuArchitecture") == "ARM64" else "x86"
        vcpu = Decimal(int(task.get("cpu", 0))) / 1024
        memory = Decimal(int(task.get("memory", 0))) / 1024
        created = _as_date(service.get("createdAt"))
        name = str(service.get("serviceName", ""))
        # the cluster and service names say which service it is; the ARN would add the account id
        cluster = scrub_arns(str(service.get("clusterArn", ""))).removeprefix("cluster/")
        resource = f"{cluster}/{name}" if cluster else scrub_arns(str(service["serviceArn"]))
        cpu_price, cpu_missing = self._price("fargate_vcpu", arch, region)
        gb_price, gb_missing = self._price("fargate_gb", arch, region)
        assumption = f"{running} running tasks now, assumed constant for the day"
        lines: list[AwsDayLine] = []
        for day in days_in(window):
            if not running or (created is not None and created > day):
                continue
            hours = running * HOURS_PER_DAY
            lines.append(
                self._line(
                    day,
                    "fargate",
                    "vCPU",
                    resource,
                    name,
                    region,
                    hours * vcpu,
                    "vCPU-hours",
                    cpu_price,
                    cpu_missing,
                    f"{vcpu} vCPU x {hours} task-hours ({assumption})",
                )
            )
            lines.append(
                self._line(
                    day,
                    "fargate",
                    "memory",
                    resource,
                    name,
                    region,
                    hours * memory,
                    "GB-hours",
                    gb_price,
                    gb_missing,
                    f"{memory} GB x {hours} task-hours ({assumption})",
                )
            )
        return lines

    @staticmethod
    def _no_bedrock_price(
        model_id: str, known: Mapping[str, str], mapped_name: str | None = None
    ) -> str:
        base = model_id.split("/")[-1]
        if base.startswith("global."):
            in_geography = price_key(base.removeprefix("global."), mapped_name)
            if in_geography in known:
                return (
                    f"Model {model_id} is in the price list as {known[in_geography]} but has "
                    "no global price, so it is not priced; a profile without the global. "
                    "prefix (for example us.) is priced"
                )
        note = f"No Bedrock price matched model {model_id}; map it explicitly"
        close, exact = suggest_model_names(model_id, known.values())
        if close and exact:
            note += (
                f" (SEMOSS_COST_AWS_BEDROCK_MODELS='{model_id}={close[0]}'"
                + (f"; other close names: {', '.join(close[1:])}" if len(close) > 1 else "")
                + "; check it is the same model first)"
            )
        elif close:
            note += (
                ". The price list has no model with that exact version; other versions of it "
                f"are {', '.join(close)}. They are priced separately, so look up the price "
                "before mapping one"
            )
        return note

    def _bedrock(self, region: str, window: SyncWindow) -> list[AwsDayLine]:
        cw = self._client("cloudwatch", region)
        start, end = _bounds(window)
        models = {
            dim["Value"]
            for metric in _pages(
                cw, "list_metrics", "Metrics", Namespace="AWS/Bedrock", MetricName="InputTokenCount"
            )
            for dim in metric.get("Dimensions", [])
            if dim.get("Name") == "ModelId"
        }
        known = self.catalog.models(region) if self.catalog else {}
        lines: list[AwsDayLine] = []
        for model_id in sorted(models):
            wanted = self.settings.bedrock_models.get(model_id)
            key = price_key(model_id, wanted)
            sides: tuple[tuple[str, str, PriceService], ...] = (
                ("input tokens", "InputTokenCount", "bedrock_input"),
                ("output tokens", "OutputTokenCount", "bedrock_output"),
            )
            for component, metric, service in sides:
                points = cw.get_metric_statistics(
                    Namespace="AWS/Bedrock",
                    MetricName=metric,
                    Dimensions=[{"Name": "ModelId", "Value": model_id}],
                    StartTime=start,
                    EndTime=end,
                    Period=86400,
                    Statistics=["Sum"],
                ).get("Datapoints", [])
                entry, missing = (
                    self._price(service, key, region)
                    if key in known
                    else (None, self._no_bedrock_price(model_id, known, wanted))
                )
                for point in points:
                    day = _as_date(point.get("Timestamp"))
                    tokens = Decimal(str(point.get("Sum", 0)))
                    if day is None or not tokens:
                        continue
                    lines.append(
                        self._line(
                            day,
                            "bedrock",
                            component,
                            model_id,
                            known.get(key),
                            region,
                            tokens,
                            "tokens",
                            entry,
                            missing,
                            f"{tokens:f} tokens / 1,000,000",
                            per=MILLION,
                        )
                    )
        return lines


NOTE_LIMIT = 200
LISTED_MODELS = 12


def unpriced_models_note(lines: Iterable[AwsDayLine]) -> str | None:
    """One line counting the Bedrock models left out of totals, so a long list of notes
    cannot hide that some models have no price."""
    models = sorted(
        {
            line.resource_id
            for line in lines
            if line.service == "bedrock" and line.amount_usd is None
        }
    )
    if not models:
        return None
    shown = ", ".join(models[:LISTED_MODELS])
    more = f" and {len(models) - LISTED_MODELS} more" if len(models) > LISTED_MODELS else ""
    noun = "model has" if len(models) == 1 else "models have"
    return (
        f"{len(models)} Bedrock {noun} no price and {'is' if len(models) == 1 else 'are'} left "
        f"out of totals: {shown}{more}. The notes below say how to price each one."
    )


def cap_notes(notes: list[str], limit: int = NOTE_LIMIT) -> list[str]:
    """The notes to return: at most ``limit``, the last one saying how many were left out."""
    if len(notes) <= limit:
        return notes
    left_out = len(notes) - (limit - 1)
    return [*notes[: limit - 1], f"{left_out} more notes are not shown."]


def service_notes(services: Iterable[str]) -> list[str]:
    """Notes for the services an estimate holds lines for."""
    present = set(services)
    notes: list[str] = []
    if "ec2" in present:
        notes.append(
            "EC2 is priced as on-demand instance hours. Instances covered by a "
            "Savings Plan or reservation, or in a discount program, cost less than "
            "shown here; compare with Cost Explorer's amortized view where you can."
        )
    if "elb" in present:
        notes.append(
            "Load balancer capacity units are estimated from CloudWatch's ConsumedLCUs "
            "(the per-minute samples summed and divided by 60); AWS bills the highest of "
            "several dimensions each hour, so compare the first sync with Cost Explorer."
        )
    if "nat" in present:
        notes.append(
            "NAT gateway data is the bytes CloudWatch counted into the gateway from clients "
            "and from the internet, divided by 2^30; compare the first sync with Cost Explorer."
        )
    if "efs" in present:
        notes.append(
            "EFS is priced from each file system's size at the time of the sync, assumed for "
            "every day since it was created. Throughput, requests and data access are excluded."
        )
    if present & {"secret", "kms", "logs"}:
        notes.append(
            "Secrets Manager, KMS and CloudWatch Logs are counted for the whole account (or the "
            "tagged part of it), not only what SEMOSS uses. Per-secret and per-key prices are "
            "prorated by day; request, rotation and replication charges are excluded."
        )
    if "logs" in present:
        notes.append(
            "CloudWatch Logs ingestion comes from each group's IncomingBytes metric and storage "
            "from its current stored size, assumed for each day since creation. Infrequent-access "
            "log groups, vended logs and queries are not estimated."
        )
    if "opensearch" in present:
        notes.append(
            "OpenSearch domains are priced from their current node counts and storage size, "
            "assumed for every day of the window (a domain's creation time is not available). "
            "Provisioned IOPS and throughput, UltraWarm managed storage, extended support and "
            "serverless collections are not estimated."
        )
    if "elasticache" in present:
        notes.append(
            "ElastiCache nodes are priced as on-demand node hours from each cluster's creation "
            "time; reserved nodes cost less. Serverless caches use CloudWatch's ECPU total and "
            "average stored size (AWS's minimum billed size is not applied). Backups and data "
            "transfer are excluded."
        )
    if "redshift" in present:
        notes.append(
            "Redshift is priced as on-demand node hours for the hours CloudWatch reports the "
            "cluster running, so paused hours are not billed. Managed storage, concurrency "
            "scaling, Spectrum and serverless workgroups are not estimated."
        )
    if "athena" in present:
        notes.append(
            "Athena is priced from each query's bytes scanned, rounded up to a megabyte with a "
            "10 MB minimum per query, for the queries Athena still lists (45 days). Failed "
            "queries, DDL and reused results are free. The query text Athena returns is not "
            "kept. Provisioned capacity, Spark and federated-query functions are not estimated, "
            "and every workgroup is counted unless a tag limits it."
        )
    if "bedrock" in present:
        notes.append(
            "Bedrock is estimated from the token counts CloudWatch reports, so cache "
            "read and write tokens, a model whose tokens CloudWatch does not report, and "
            "other regions can be missing and the total can be well below the invoice; "
            "compare with Cost Explorer (the Amazon Bedrock services) before relying on it."
        )
    return notes


def totals_by_service(lines: Iterable[AwsDayLine]) -> dict[str, tuple[Decimal, int]]:
    """Known USD per service and how many lines had no price (so were left out)."""
    known: dict[str, Decimal] = defaultdict(Decimal)
    unpriced: dict[str, int] = defaultdict(int)
    for line in lines:
        if line.amount_usd is None:
            unpriced[line.service] += 1
        else:
            known[line.service] += line.amount_usd
    return {
        service: (known[service], unpriced[service])
        for service in sorted(set(known) | set(unpriced))
    }


def estimate_pools(lines: Iterable[AwsDayLine]) -> tuple[list[tuple[CostPool, Decimal]], list[str]]:
    """Turn priced estimate lines into shared-cost pools for the allocation engine.

    Unpriced lines are left out and reported; they are never treated as zero. Bedrock is
    not a shared pool: it is account-level model spend, and SEMOSS model calls are already
    priced per user from rates, so allocating it too would count the same spend twice. It
    stays visible as a cross-check.
    """
    summary = {
        service: figures
        for service, figures in totals_by_service(lines).items()
        if service != "bedrock"
    }
    pools: list[tuple[CostPool, Decimal]] = []
    warnings: list[str] = []
    for service, (amount, unpriced) in summary.items():
        if amount > 0:
            pools.append(
                (
                    CostPool(
                        id=f"aws-{service}",
                        name=f"AWS {service} usage estimate",
                        monthly_usd=Decimal(0),
                    ),
                    money(amount),
                )
            )
        if unpriced:
            warnings.append(
                f"aws-{service}: {unpriced} estimate lines have no price and are excluded."
            )
    return pools, warnings
