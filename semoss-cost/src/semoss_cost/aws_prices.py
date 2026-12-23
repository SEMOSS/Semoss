"""AWS unit prices for estimating infrastructure and Bedrock cost without billing access.

Prices come from AWS's published on-demand price lists, either as the offer files AWS
publishes or through the Price List API. They are normalized into one small, versioned
catalog. Everything derived from it is a usage estimate at list price: it excludes
discounts, reservations, savings plans, credits, taxes and support, and is not an invoice.
"""

import json
import re
import time
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import AwareDatetime, Field

from semoss_cost.models import Model

CATALOG_FORMAT: Literal["semoss-cost-aws-prices/1"] = "semoss-cost-aws-prices/1"
MAX_ENTRIES = 200_000

PriceService = Literal[
    "ec2",
    "ebs",
    "rds",
    "rds_storage",
    "s3_standard",
    "fargate_vcpu",
    "fargate_gb",
    "bedrock_input",
    "bedrock_output",
    "elb_hour",
    "elb_lcu",
    "nat_hour",
    "nat_gb",
    "efs_storage",
    "secret_month",
    "kms_key_month",
    "logs_ingest",
    "logs_storage",
    "os_instance",
    "os_volume",
    "cache_node",
    "cache_ecpu",
    "cache_gb_hour",
    "redshift_node",
    "aurora_acu",
    "aurora_storage",
    "athena_tb",
    "textract_page",
    "transcribe_second",
]
PriceUnit = Literal[
    "hour",
    "gb_month",
    "vcpu_hour",
    "gb_hour",
    "million_tokens",
    "lcu_hour",
    "gb",
    "month",
    "ecpu",
    "acu_hour",
    "tb",
    "page",
    "second",
]
OFFER_CODES = {
    "AmazonEC2": ("ec2", "ebs", "nat_hour", "nat_gb"),
    "AWSELB": ("elb_hour", "elb_lcu"),
    "AmazonEFS": ("efs_storage",),
    "AWSSecretsManager": ("secret_month",),
    "awskms": ("kms_key_month",),
    "AmazonCloudWatch": ("logs_ingest", "logs_storage"),
    "AmazonRDS": ("rds", "rds_storage", "aurora_acu", "aurora_storage"),
    "AmazonES": ("os_instance", "os_volume"),
    "AmazonElastiCache": ("cache_node", "cache_ecpu", "cache_gb_hour"),
    "AmazonRedshift": ("redshift_node",),
    "AmazonAthena": ("athena_tb",),
    "AmazonTextract": ("textract_page",),
    "transcribe": ("transcribe_second",),
    "AmazonS3": ("s3_standard",),
    "AmazonECS": ("fargate_vcpu", "fargate_gb"),
    "AmazonBedrock": ("bedrock_input", "bedrock_output"),
    "AmazonBedrockFoundationModels": ("bedrock_input", "bedrock_output"),
}
Money6 = Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]


class Tier(Model):
    from_quantity: Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]
    usd: Money6


class PriceEntry(Model):
    offer: str = Field(min_length=1, max_length=64)
    service: PriceService
    key: str = Field(min_length=1, max_length=256)
    region: str = Field(min_length=1, max_length=64)
    unit: PriceUnit
    tiers: list[Tier] = Field(min_length=1, max_length=20)
    label: str | None = Field(default=None, max_length=256)


class PriceSource(Model):
    offer_code: str
    region: str
    publication_date: str | None = None
    origin: Literal["file", "api"]


class PriceCatalog(Model):
    format: Literal["semoss-cost-aws-prices/1"] = CATALOG_FORMAT
    retrieved_at: AwareDatetime
    sources: list[PriceSource] = Field(default_factory=list, max_length=200)
    entries: list[PriceEntry] = Field(default_factory=list, max_length=MAX_ENTRIES)
    note: str = (
        "On-demand list prices. Discounts, reservations, savings plans, credits, taxes and "
        "support are not included. Estimates, not invoices."
    )

    def entry(self, service: PriceService, key: str, region: str) -> PriceEntry | None:
        for item in self.entries:
            if item.service == service and item.key == key and item.region == region:
                return item
        return None

    def merged(self, other: "PriceCatalog") -> "PriceCatalog":
        """Combine catalogs: ``other`` replaces everything here from the same offer and region."""
        refreshed = {(s.offer_code, s.region) for s in other.sources}
        return PriceCatalog(
            retrieved_at=max(self.retrieved_at, other.retrieved_at),
            sources=[s for s in self.sources if (s.offer_code, s.region) not in refreshed]
            + other.sources,
            entries=[e for e in self.entries if (e.offer, e.region) not in refreshed]
            + other.entries,
        )


class IndexedCatalog:
    """Fast lookups over a catalog; build once per estimate run."""

    def __init__(self, catalog: PriceCatalog) -> None:
        self.catalog = catalog
        self._index = {(e.service, e.key, e.region): e for e in catalog.entries}

    def get(self, service: PriceService, key: str, region: str) -> PriceEntry | None:
        return self._index.get((service, key, region))

    def models(self, region: str) -> dict[str, str]:
        """Normalized Bedrock model name -> display name, for models with both token prices."""
        inputs = {
            e.key: e.label
            for e in self.catalog.entries
            if e.service == "bedrock_input" and e.region == region
        }
        return {
            e.key: inputs.get(e.key) or e.label or e.key
            for e in self.catalog.entries
            if e.service == "bedrock_output" and e.region == region and e.key in inputs
        }


def tiered_cost(quantity: Decimal, tiers: list[Tier]) -> Decimal:
    """Cost of ``quantity`` where each tier prices only the quantity above its lower bound."""
    ordered = sorted(tiers, key=lambda tier: tier.from_quantity)
    total = Decimal(0)
    for index, tier in enumerate(ordered):
        upper = ordered[index + 1].from_quantity if index + 1 < len(ordered) else None
        if quantity <= tier.from_quantity:
            break
        top = quantity if upper is None else min(quantity, upper)
        total += (top - tier.from_quantity) * tier.usd
    return total


def money(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)


def normalize_model(name: str) -> str:
    """Compare Bedrock model names and IDs by letters and digits only."""
    return re.sub(r"[^a-z0-9]", "", name.lower())


def model_key_from_id(model_id: str) -> str:
    """Reduce a Bedrock model or inference-profile ID to the comparable form of its name."""
    base = model_id.split("/")[-1]
    # inference-profile prefix: a country or region (us., eu., jp., us-gov.), a group of
    # regions (apac.) or all of them (global.)
    base = re.sub(r"^(?:global|apac|[a-z]{2}(?:-[a-z]+)?)\.", "", base)
    base = re.sub(r"^[a-z0-9]+\.", "", base, count=1)  # provider prefix such as anthropic.
    base = re.sub(r":\d+$", "", base)
    base = re.sub(r"-v\d+$", "", base)
    base = re.sub(r"-\d{8}$", "", base)
    return normalize_model(base)


GLOBAL_KEY = "global"
# a price-list entry named like a model id, such as xai.grok-4.6
_ID_STYLE = re.compile(r"[a-z][a-z0-9]*\.[a-z0-9]+-[a-z0-9.\-:]*")


def name_key(name: str) -> str:
    """The comparable key of a price-list model name; an id-style name is reduced like an id."""
    return model_key_from_id(name) if _ID_STYLE.fullmatch(name) else normalize_model(name)


_PROVIDER_WORDS = {
    "anthropic",
    "openai",
    "amazon",
    "meta",
    "mistral",
    "cohere",
    "google",
    "deepseek",
    "nvidia",
    "writer",
    "xai",
    "moonshotai",
    "moonshot",
}


def price_key(model_id: str, mapped_name: str | None = None) -> str:
    """The price-list key for a Bedrock model ID, or for the name it is explicitly mapped to.

    A global inference profile (``global.`` prefix) is billed at the model's global price,
    which differs from the in-geography price, so it has a key of its own.
    """
    base = model_id.split("/")[-1]
    key = name_key(mapped_name) if mapped_name else model_key_from_id(model_id)
    return key + GLOBAL_KEY if base.startswith("global.") else key


_SKIPPED_WORDS = _PROVIDER_WORDS | {"global", "us", "eu", "apac", "v", "instruct", "it"}
_RELEASE_DATE = re.compile(r"2[3-9](?:0[1-9]|1[0-2])")


def _name_words(text: str) -> frozenset[str]:
    """Words of a model name for comparing spellings.

    Version digits are kept, provider and "instruct" words are left out, a size such as
    12b counts as the number 12, a ".0" minor version is ignored (2.0 is 2) and so is a
    release date such as 2507.
    """
    words = re.findall(r"[a-z]+|\d+", re.sub(r"(\d)[bmk]\b", r"\1 ", text.lower()))
    return frozenset(
        word
        for word in words
        if word not in _SKIPPED_WORDS
        and word != "0"
        and not (word.isdigit() and len(word) >= 8)
        and not _RELEASE_DATE.fullmatch(word)
    )


def _letters(words: frozenset[str]) -> frozenset[str]:
    """The name words, without numbers and single letters (the A in A12B)."""
    return frozenset(word for word in words if word.isalpha() and len(word) > 1)


def _first_number(text: str) -> str | None:
    """The first version-like number of a name, not counting sizes (12b) or release dates."""
    unsized = re.sub(r"\d+(?:\.\d+)?[bmk]\b", " ", text.lower())
    for number in re.findall(r"\d+", unsized):
        if number != "0" and not _RELEASE_DATE.fullmatch(number):
            return str(number)
    return None


def suggest_model_names(model_id: str, labels: Iterable[str]) -> tuple[list[str], bool]:
    """Price-list names that look like ``model_id``, and whether they carry its exact version.

    Only a hint for the operator: a price is never chosen from it. A name with the same
    words and version (gpt-6.3-astra and "GPT-6.3 Astra", nova-2-lite and "Nova 2.0
    Lite") comes first and alone. Only when no name has that version are other versions
    of the same model name returned (6 and 6.2 for 6.3), with False, because a release
    such as 6.3 can be priced differently from 6.
    """
    base = model_key_from_id(model_id)
    raw = re.sub(r"^(?:global|apac|[a-z]{2}(?:-[a-z]+)?)\.", "", model_id.split("/")[-1])
    raw = re.sub(r"^[a-z0-9]+\.", "", raw, count=1)
    revision = re.search(r"-v(\d+)(?::\d+)?$", raw)
    for suffix in (r"-\d+:\d+$", r":\d+$", r"-v\d+$", r"-\d{8}$"):
        raw = re.sub(suffix, "", raw)
    wanted = _name_words(raw)
    if not wanted or not base:
        return [], False
    # a model's own v2 (nemotron-nano-12b-v2) is also tried as a version number
    versions = [wanted] + ([wanted | {revision.group(1)}] if revision else [])
    exact = sorted({label for label in labels if _name_words(label) in versions})
    if exact:
        return exact[:3], True
    first, letters = _first_number(raw), _letters(wanted)
    others = set()
    for label in labels:
        words = _name_words(label)
        number = _first_number(label)
        if _letters(words) != letters:
            continue
        if (
            number is None
            or first is None
            or number == first
            or (revision is not None and number == revision.group(1))
        ):
            others.add(label)
    # a name with the same first number leads, then the rest alphabetically
    ranked = sorted(others, key=lambda label: (_first_number(label) != first, label))
    return ranked[:3], False


_REGION_PREFIX = r"(?:[A-Z]{2,4}\d-)?"
_FARGATE = re.compile(
    rf"^{_REGION_PREFIX}Fargate-(?P<arm>ARM-)?(?P<what>vCPU|GB)-Hours(?::perCPU)?$"
)
_RDS_ENGINES = re.compile(r"[^a-z0-9]+")
_NAT = re.compile(rf"^{_REGION_PREFIX}NatGateway-(?P<what>Hours|Bytes)$")
_ELB = re.compile(rf"^{_REGION_PREFIX}(?P<what>LoadBalancerUsage|LCUUsage)$")
_EFS = re.compile(
    rf"^{_REGION_PREFIX}(?P<what>TimedStorage-ByteHrs|TimedStorage-Z-ByteHrs|"
    r"IATimedStorage-ByteHrs|IATimedStorage-Z-ByteHrs|ArchiveTimedStorage-ByteHrs)$"
)
_SECRETS = re.compile(rf"^{_REGION_PREFIX}AWSSecretsManager-Secrets$")
_CWL_INGEST = re.compile(rf"^{_REGION_PREFIX}DataProcessing-Bytes$")
_CWL_STORAGE = re.compile(rf"^{_REGION_PREFIX}TimedStorage-ByteHrs$")
_ATHENA_SCAN = re.compile(rf"^{_REGION_PREFIX}DataScannedInTB$")
_TEXTRACT_PAGES = re.compile(
    rf"^{_REGION_PREFIX}(?P<mode>Sync|Async)(?P<feature>Text|Tables|Forms)PagesProcessed$"
)
_TRANSCRIBE_AUDIO = re.compile(rf"^{_REGION_PREFIX}TranscribeAudio$")
_OS_INSTANCE = re.compile(rf"^{_REGION_PREFIX}ESInstance:.+$")
_OS_VOLUME = re.compile(rf"^{_REGION_PREFIX}ES:(?P<what>GP2|GP3|PIOPS|Magnetic)-Storage$")
_CACHE_NODE = re.compile(rf"^{_REGION_PREFIX}NodeUsage:cache\..+$")
_CACHE_SERVERLESS = re.compile(
    rf"^{_REGION_PREFIX}(?P<what>CachedData|ElastiCacheProcessingUnits):[A-Za-z]+$"
)
_REDSHIFT_NODE = re.compile(rf"^{_REGION_PREFIX}Node:.+$")
_AURORA_ACU = re.compile(rf"^{_REGION_PREFIX}Aurora:ServerlessV2(?P<io>IOOptimized)?Usage$")
_AURORA_STORAGE = re.compile(rf"^{_REGION_PREFIX}Aurora:(?P<io>IO-Optimized)?StorageUsage$")
_AURORA_INSTANCE = re.compile(rf"^{_REGION_PREFIX}InstanceUsage(?P<io>IOOptimized)?:.+$")
_EFS_CLASSES = {
    "TimedStorage-ByteHrs": "general",
    "TimedStorage-Z-ByteHrs": "general-one-zone",
    "IATimedStorage-ByteHrs": "ia",
    "IATimedStorage-Z-ByteHrs": "ia-one-zone",
    "ArchiveTimedStorage-ByteHrs": "archive",
}


def _text(attributes: Mapping[str, Any], name: str) -> str:
    value = attributes.get(name)
    return value if isinstance(value, str) else ""


_ON_DEMAND_KINDS = frozenset(
    {"Input tokens", "Output tokens", "Input tokens global", "Output tokens global"}
)


def _classify(
    offer: str, attributes: Mapping[str, Any], family: str | None
) -> dict[str, Any] | None:
    """Return the catalog identity for a product, or None when it is not one we price."""
    region = _text(attributes, "regionCode")
    usage = _text(attributes, "usagetype")
    if offer == "AmazonEC2":
        if family == "Compute Instance":
            system = _text(attributes, "operatingSystem")
            if (
                _text(attributes, "tenancy") == "Shared"
                and system in ("Linux", "Windows")
                and _text(attributes, "preInstalledSw") == "NA"
                and _text(attributes, "capacitystatus") == "Used"
                and _text(attributes, "licenseModel") in ("", "No License required")
            ):
                key = f"{_text(attributes, 'instanceType')}|{system.lower()}"
                return {"service": "ec2", "key": key, "region": region, "unit": "hour"}
        if family == "NAT Gateway":
            # exact match: the family also lists provisioned-bandwidth and regional gateways
            found = _NAT.match(usage)
            if found:
                hours = found["what"] == "Hours"
                return {
                    "service": "nat_hour" if hours else "nat_gb",
                    "key": "standard",
                    "region": region,
                    "unit": "hour" if hours else "gb",
                }
        # The multi-AZ volume configuration is its own product at its own price, and an add-on
        # reading a volume by its type cannot tell it apart; counting it would make every
        # price of that type ambiguous. Only the standard configuration is priced.
        if family == "Storage" and _text(attributes, "volumeApiName") and "MULTI_AZ" not in usage:
            return {
                "service": "ebs",
                "key": _text(attributes, "volumeApiName"),
                "region": region,
                "unit": "gb_month",
            }
    elif offer == "AWSELB":
        # the usage type alone is not unique: each balancer type has its own hourly and
        # capacity-unit product, so the type comes from the product family
        kinds = {"Load Balancer-Application": "application", "Load Balancer-Network": "network"}
        found = _ELB.match(usage)
        if found and family in kinds:
            hours = found["what"] == "LoadBalancerUsage"
            return {
                "service": "elb_hour" if hours else "elb_lcu",
                "key": kinds[str(family)],
                "region": region,
                "unit": "hour" if hours else "lcu_hour",
            }
    elif offer == "AWSSecretsManager":
        if family == "Secret" and _SECRETS.match(usage):
            return {"service": "secret_month", "key": "standard", "region": region, "unit": "month"}
    elif offer == "awskms":
        # this offer's usage types start with the region code itself
        if family == "Encryption Key" and usage == f"{region}-KMS-Keys":
            return {
                "service": "kms_key_month",
                "key": "customer",
                "region": region,
                "unit": "month",
            }
    elif offer == "AmazonCloudWatch":
        # us-east-1 lists the same price under a legacy and a prefixed usage type; an identical
        # price is kept, a different one would be dropped as ambiguous
        if (
            family == "Data Payload"
            and _text(attributes, "operation") == "PutLogEvents"
            and _CWL_INGEST.match(usage)
        ):
            return {"service": "logs_ingest", "key": "standard", "region": region, "unit": "gb"}
        if family == "Storage Snapshot" and _CWL_STORAGE.match(usage):
            return {
                "service": "logs_storage",
                "key": "standard",
                "region": region,
                "unit": "gb_month",
            }
    elif offer == "AmazonES":
        if family == "Amazon OpenSearch Service Instance" and _OS_INSTANCE.match(usage):
            # exact match: extended-support instances have a usage type of their own
            kind = _text(attributes, "instanceType")
            if kind:
                return {"service": "os_instance", "key": kind, "region": region, "unit": "hour"}
        found = _OS_VOLUME.match(usage)
        if family == "Amazon OpenSearch Service Volume" and found:
            return {
                "service": "os_volume",
                "key": found["what"].lower(),
                "region": region,
                "unit": "gb_month",
            }
    elif offer == "AmazonElastiCache":
        engine = _text(attributes, "cacheEngine").lower()
        if family == "Cache Instance" and engine and _CACHE_NODE.match(usage):
            key = f"{_text(attributes, 'instanceType')}|{engine}"
            return {"service": "cache_node", "key": key, "region": region, "unit": "hour"}
        found = _CACHE_SERVERLESS.match(usage)
        if family == "ElastiCache Serverless" and found and engine:
            data = found["what"] == "CachedData"
            return {
                "service": "cache_gb_hour" if data else "cache_ecpu",
                "key": engine,
                "region": region,
                "unit": "gb_hour" if data else "ecpu",
            }
    elif offer == "AmazonAthena":
        # exact match: the capacity-reservation and Spark usage types are different products
        if family == "Athena Queries" and _ATHENA_SCAN.match(usage):
            return {"service": "athena_tb", "key": "standard", "region": region, "unit": "tb"}
    elif offer == "AmazonTextract":
        # one feature at a time (a call asking for tables and forms is billed as both); the
        # combined, queries, layout, lending and expense usage types are other products
        found = _TEXTRACT_PAGES.match(usage)
        if found:
            return {
                "service": "textract_page",
                "key": f"{found['mode'].lower()}_{found['feature'].lower()}",
                "region": region,
                "unit": "page",
            }
    elif offer == "transcribe":
        # exact match: redaction, custom language model, medical and call analytics are add-ons
        # or other products
        if _TRANSCRIBE_AUDIO.match(usage):
            return {
                "service": "transcribe_second",
                "key": "standard",
                "region": region,
                "unit": "second",
            }
    elif offer == "AmazonRedshift":
        if family == "Compute Instance" and _REDSHIFT_NODE.match(usage):
            kind = _text(attributes, "instanceType")
            if kind:
                return {"service": "redshift_node", "key": kind, "region": region, "unit": "hour"}
    elif offer == "AmazonEFS":
        found = _EFS.match(usage)
        if family == "Storage" and found:
            return {
                "service": "efs_storage",
                "key": _EFS_CLASSES[found["what"]],
                "region": region,
                "unit": "gb_month",
            }
    elif offer == "AmazonRDS":
        engine = _RDS_ENGINES.sub("-", _text(attributes, "databaseEngine").lower()).strip("-")
        # Aurora products are matched by exact usage type. Its provisioned instances list a
        # second, IO-optimized price under the same engine and class (a key of its own), and
        # an unused-capacity product that is not a running instance.
        if family == "ServerlessV2":
            found = _AURORA_ACU.match(usage)
            if found and engine.startswith("aurora"):
                tier = "io-optimized" if found["io"] else "standard"
                return {
                    "service": "aurora_acu",
                    "key": f"{engine}|{tier}",
                    "region": region,
                    "unit": "acu_hour",
                }
            return None
        if family == "Database Storage":
            found = _AURORA_STORAGE.match(usage)
            if found:
                # the same price is listed under each Aurora engine and under "Any"
                tier = "io-optimized" if found["io"] else "standard"
                return {
                    "service": "aurora_storage",
                    "key": tier,
                    "region": region,
                    "unit": "gb_month",
                }
        if family == "Database Instance" and engine.startswith("aurora"):
            found = _AURORA_INSTANCE.match(usage)
            if not found:
                return None
            suffix = "|io-optimized" if found["io"] else ""
            key = f"{_text(attributes, 'instanceType')}|{engine}|single-az{suffix}"
            return {"service": "rds", "key": key, "region": region, "unit": "hour"}
        option = "multi-az" if _text(attributes, "deploymentOption") == "Multi-AZ" else "single-az"
        if _text(attributes, "deploymentOption") not in ("Single-AZ", "Multi-AZ"):
            return None
        if family == "Database Instance" and _text(attributes, "licenseModel") in (
            "",
            "No license required",
        ):
            key = f"{_text(attributes, 'instanceType')}|{engine}|{option}"
            return {"service": "rds", "key": key, "region": region, "unit": "hour"}
        if family == "Database Storage" and _text(attributes, "volumeType"):
            key = f"{_text(attributes, 'volumeType')}|{engine}|{option}"
            return {"service": "rds_storage", "key": key, "region": region, "unit": "gb_month"}
    elif offer == "AmazonS3":
        if family == "Storage" and _text(attributes, "volumeType") == "Standard":
            if usage.endswith("TimedStorage-ByteHrs"):
                return {
                    "service": "s3_standard",
                    "key": "standard",
                    "region": region,
                    "unit": "gb_month",
                }
    elif offer == "AmazonECS":
        found = _FARGATE.match(usage)
        if found:
            arch = "arm" if found["arm"] else "x86"
            vcpu = found["what"] == "vCPU"
            return {
                "service": "fargate_vcpu" if vcpu else "fargate_gb",
                "key": arch,
                "region": region,
                "unit": "vcpu_hour" if vcpu else "gb_hour",
            }
    elif offer in ("AmazonBedrock", "AmazonBedrockFoundationModels"):
        kind = _text(attributes, "inferenceType")
        lowered = usage.lower()
        # Most models list their global price under the same "Input tokens" kind as the
        # in-geography one (told apart by the usage type); a few newer ones list it as its
        # own "Input tokens global" kind. Priority, flex and batch kinds are not on-demand.
        if (
            kind in _ON_DEMAND_KINDS
            and _text(attributes, "feature") in ("", "On-demand Inference")
            and not any(word in lowered for word in ("long_ctx", "batch", "cache", "provisioned"))
        ):
            model = _text(attributes, "model")
            if model:
                is_input = kind.startswith("Input")
                # some entries are named like a model id (xai.grok-4.6); reduce them the way
                # an id is, so the id and the entry meet
                name = (
                    model_key_from_id(model)
                    if _ID_STYLE.fullmatch(model)
                    else normalize_model(model)
                )
                return {
                    "service": "bedrock_input" if is_input else "bedrock_output",
                    # a model has one price for in-geography use and, for a global
                    # inference profile, another; they are kept apart, not merged
                    "key": name
                    + (GLOBAL_KEY if "global" in lowered or kind.endswith("global") else ""),
                    "region": region,
                    "unit": "million_tokens",
                    "label": model,
                }
    return None


_UNIT_SCALE = {"1K tokens": Decimal(1000), "1M tokens": Decimal(1)}
_UNITS = {
    "hour": {"Hrs", "hours", "Hour", "Hours"},
    "gb_month": {"GB-Mo", "GB-month"},
    "vcpu_hour": {"hours", "vCPU-Hours"},
    "gb_hour": {"hours", "GB-Hours"},
    "lcu_hour": {"LCU-Hrs"},
    "gb": {"GB"},
    "month": {"Secrets", "Keys"},
    "ecpu": {"ElastiCacheProcessingUnit"},
    "acu_hour": {"ACU-Hr"},
    "tb": {"Terabytes", "TB"},
    "page": {"Pages"},
    "second": {"second", "seconds", "Second", "Seconds"},
}


def _tiers(unit: str, term: Mapping[str, Any]) -> list[Tier] | None:
    tiers: list[Tier] = []
    for dimension in term.get("priceDimensions", {}).values():
        raw = dimension.get("pricePerUnit", {}).get("USD")
        offered = dimension.get("unit", "")
        if raw is None:
            return None
        try:
            price = Decimal(raw)
            begin = Decimal(str(dimension.get("beginRange", "0")))
        except ArithmeticError:
            return None
        if unit == "million_tokens":
            scale = _UNIT_SCALE.get(offered)
            if scale is None:
                return None
            price *= scale
        elif offered not in _UNITS[unit]:
            return None
        tiers.append(Tier(from_quantity=begin, usd=price))
    # the price list does not order a product's tiers; the first one is the lowest volume
    tiers.sort(key=lambda tier: tier.from_quantity)
    return tiers or None


def build_entries(
    offer: str,
    products: Mapping[str, Mapping[str, Any]],
    on_demand: Mapping[str, Mapping[str, Any]],
    *,
    wanted_regions: set[str] | None = None,
) -> list[PriceEntry]:
    """Normalize classified products with their on-demand terms.

    A key with more than one distinct price (for example a model offered at two list
    prices) is dropped: an ambiguous price must show as unavailable, not be guessed.
    """
    found: dict[tuple[str, str, str], list[PriceEntry]] = {}
    for sku, meta in products.items():
        if wanted_regions is not None and meta["region"] not in wanted_regions:
            continue
        terms = on_demand.get(sku)
        if not terms:
            continue
        for term in terms.values():
            tiers = _tiers(meta["unit"], term)
            if tiers is None:
                continue
            entry = PriceEntry(
                offer=offer,
                service=meta["service"],
                key=meta["key"],
                region=meta["region"],
                unit=meta["unit"],
                tiers=tiers,
                label=meta.get("label"),
            )
            found.setdefault((entry.service, entry.key, entry.region), []).append(entry)
            break
    entries = []
    for candidates in found.values():
        prices = {json.dumps([t.model_dump(mode="json") for t in c.tiers]) for c in candidates}
        if len(prices) == 1:
            entries.append(candidates[0])
    return sorted(entries, key=lambda e: (e.service, e.key, e.region))


def _classified(
    offer: str, items: Iterable[tuple[str, Mapping[str, Any]]]
) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for sku, product in items:
        meta = _classify(offer, product.get("attributes", {}), product.get("productFamily"))
        if meta is not None and meta["region"]:
            out[sku] = meta
    return out


def parse_offer(
    offer: str, document: Mapping[str, Any], *, wanted_regions: set[str] | None = None
) -> PriceCatalog:
    """Parse an AWS offer document that is already in memory."""
    if offer not in OFFER_CODES:
        raise ValueError(f"Unsupported AWS offer: {offer}")
    products = _classified(offer, document.get("products", {}).items())
    entries = build_entries(
        offer,
        products,
        document.get("terms", {}).get("OnDemand", {}),
        wanted_regions=wanted_regions,
    )
    return _catalog(offer, document.get("publicationDate"), entries, "file")


def parse_offer_file(
    offer: str, path: Path, *, wanted_regions: set[str] | None = None
) -> PriceCatalog:
    """Stream a large AWS offer file (EC2's is several hundred MB) with constant memory."""
    import ijson  # optional dependency, installed with the "aws" extra

    if offer not in OFFER_CODES:
        raise ValueError(f"Unsupported AWS offer: {offer}")
    with path.open("rb") as handle:
        publication = next(iter(ijson.items(handle, "publicationDate")), None)
        handle.seek(0)
        products = _classified(offer, ijson.kvitems(handle, "products"))
        handle.seek(0)
        terms = {
            sku: value for sku, value in ijson.kvitems(handle, "terms.OnDemand") if sku in products
        }
    entries = build_entries(offer, products, terms, wanted_regions=wanted_regions)
    return _catalog(offer, publication, entries, "file")


def _catalog(
    offer: str, publication: object, entries: list[PriceEntry], origin: Literal["file", "api"]
) -> PriceCatalog:
    regions = sorted({entry.region for entry in entries})
    return PriceCatalog(
        retrieved_at=datetime.now(UTC),
        sources=[
            PriceSource(
                offer_code=offer,
                region=region,
                publication_date=publication if isinstance(publication, str) else None,
                origin=origin,
            )
            for region in regions
        ],
        entries=entries,
    )


_API_FILTERS: dict[str, list[list[tuple[str, str]]]] = {
    "AmazonES": [
        [("productFamily", "Amazon OpenSearch Service Instance")],
        [("productFamily", "Amazon OpenSearch Service Volume")],
    ],
    "AmazonElastiCache": [
        [("productFamily", "Cache Instance")],
        [("productFamily", "ElastiCache Serverless")],
    ],
    "AmazonRedshift": [[("productFamily", "Compute Instance")]],
    "AmazonAthena": [[("productFamily", "Athena Queries")]],
    "AmazonTextract": [[]],
    "transcribe": [[]],
    "AmazonEC2": [
        [
            ("productFamily", "Compute Instance"),
            ("tenancy", "Shared"),
            ("preInstalledSw", "NA"),
            ("capacitystatus", "Used"),
            ("operatingSystem", system),
        ]
        for system in ("Linux", "Windows")
    ]
    + [[("productFamily", "Storage")], [("productFamily", "NAT Gateway")]],
    "AWSELB": [
        [("productFamily", "Load Balancer-Application")],
        [("productFamily", "Load Balancer-Network")],
    ],
    "AmazonEFS": [[("productFamily", "Storage")]],
    "AWSSecretsManager": [[("productFamily", "Secret")]],
    "awskms": [[("productFamily", "Encryption Key")]],
    "AmazonCloudWatch": [
        [("productFamily", "Data Payload")],
        [("productFamily", "Storage Snapshot")],
    ],
    "AmazonRDS": [
        [("productFamily", "Database Instance")],
        [("productFamily", "Database Storage")],
        [("productFamily", "ServerlessV2")],
    ],
    "AmazonS3": [[("productFamily", "Storage")]],
    "AmazonECS": [[("productFamily", "Compute")]],
    "AmazonBedrock": [[]],
    "AmazonBedrockFoundationModels": [[]],
}


THROTTLE_ATTEMPTS = 6
THROTTLE_FIRST_DELAY = 1.0
THROTTLE_MAX_DELAY = 20.0


def _throttled(exc: Exception) -> bool:
    code = getattr(exc, "response", {}).get("Error", {}).get("Code", "")
    return isinstance(code, str) and "Throttl" in code


def _get_products(pricing_client: Any, request: Mapping[str, Any]) -> Any:
    """One Price List page, retrying with backoff when the API says it is throttled.

    A sync reads hundreds of pages, so one throttled page must not discard a whole
    service's prices. Any other error, and a page still throttled after the last
    attempt, is raised to the caller as before.
    """
    delay = THROTTLE_FIRST_DELAY
    for attempt in range(1, THROTTLE_ATTEMPTS + 1):
        try:
            return pricing_client.get_products(**request)
        except Exception as exc:
            if not _throttled(exc) or attempt == THROTTLE_ATTEMPTS:
                raise
            time.sleep(delay)
            delay = min(delay * 2, THROTTLE_MAX_DELAY)
    raise AssertionError("unreachable")


def fetch_prices_api(pricing_client: Any, offer: str, region: str) -> PriceCatalog:
    """Read prices through the Price List API.

    The API is served from a small set of regions and may not accept every account's
    credentials; callers treat any failure as "use the price file instead".
    """
    if offer not in OFFER_CODES:
        raise ValueError(f"Unsupported AWS offer: {offer}")
    products: dict[str, Mapping[str, Any]] = {}
    terms: dict[str, Mapping[str, Any]] = {}
    for extra in _API_FILTERS[offer]:
        filters = [{"Type": "TERM_MATCH", "Field": "regionCode", "Value": region}] + [
            {"Type": "TERM_MATCH", "Field": field, "Value": value} for field, value in extra
        ]
        token: str | None = None
        while True:
            request: dict[str, Any] = {"ServiceCode": offer, "Filters": filters, "MaxResults": 100}
            if token:
                request["NextToken"] = token
            page = _get_products(pricing_client, request)
            for raw in page.get("PriceList", []):
                item = json.loads(raw) if isinstance(raw, str) else raw
                sku = item["product"]["sku"]
                products[sku] = item["product"]
                terms[sku] = item.get("terms", {}).get("OnDemand", {})
            token = page.get("NextToken")
            if not token:
                break
    classified = _classified(offer, products.items())
    entries = build_entries(offer, classified, terms, wanted_regions={region})
    return _catalog(offer, None, entries, "api")


def load_catalog(path: Path) -> PriceCatalog:
    return PriceCatalog.model_validate_json(path.read_text())


def save_catalog(catalog: PriceCatalog, path: Path) -> None:
    path.write_text(catalog.model_dump_json(indent=1))


def main(argv: list[str] | None = None) -> int:
    """Build or extend a price catalog from AWS offer files.

    Example: python -m semoss_cost.aws_prices --out prices.json \\
        --offer AmazonS3=AmazonS3.json --offer AmazonEC2=AmazonEC2.json --region us-gov-west-1
    """
    import argparse

    parser = argparse.ArgumentParser(prog="semoss_cost.aws_prices", description=main.__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--offer", action="append", default=[], metavar="CODE=FILE", help="offer code and file"
    )
    parser.add_argument("--region", action="append", default=[], help="keep only these regions")
    parser.add_argument("--merge", type=Path, help="existing catalog to extend")
    args = parser.parse_args(argv)
    catalog = load_catalog(args.merge) if args.merge else None
    for spec in args.offer:
        code, _, file = spec.partition("=")
        if not file:
            parser.error("--offer needs CODE=FILE")
        part = parse_offer_file(code, Path(file), wanted_regions=set(args.region) or None)
        catalog = part if catalog is None else catalog.merged(part)
    if catalog is None:
        parser.error("give at least one --offer or --merge")
    save_catalog(catalog, args.out)
    print(f"{len(catalog.entries)} prices from {len(catalog.sources)} sources -> {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
