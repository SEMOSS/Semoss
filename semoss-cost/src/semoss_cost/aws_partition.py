"""Which AWS partition the add-on runs in, and which cost-data paths that leaves open.

AWS keeps its commercial and government regions in separate partitions with separate
credentials, endpoints and billing. That decides which ways of getting a cost number
work, so the add-on works it out instead of asking the operator:

* from the configured regions (``us-gov-*`` is the ``aws-us-gov`` partition), and
* from the credentials themselves, by asking STS who the caller is. The answer's ARN
  carries the partition. Only that one word is kept; the account id and the ARN are
  never stored, logged or returned.

The capability map is written down here, in one place, from the AWS documentation:
billing for ``aws-us-gov`` accounts is only reachable from the commercial account they
are linked to, and the Price List API is only served from commercial endpoints.
"""

from typing import Any, Literal

from semoss_cost.aws_usage import Session
from semoss_cost.failures import REJECTED_CODES, aws_code, plain_failure
from semoss_cost.models import Model

Partition = Literal[
    "aws", "aws-us-gov", "aws-cn", "aws-iso", "aws-iso-b", "aws-iso-e", "aws-iso-f", "aws-eusc"
]

# Prefix of the region name -> partition. Longest prefix first where two share a stem.
_REGION_PREFIXES: tuple[tuple[str, Partition], ...] = (
    ("us-gov-", "aws-us-gov"),
    ("cn-", "aws-cn"),
    ("us-isob-", "aws-iso-b"),
    ("us-isof-", "aws-iso-f"),
    ("us-iso-", "aws-iso"),
    ("eu-isoe-", "aws-iso-e"),
    ("eusc-", "aws-eusc"),
)

LABELS: dict[str, str] = {
    "aws": "Commercial AWS (partition aws)",
    "aws-us-gov": "US government partition (aws-us-gov)",
    "aws-cn": "China partition (aws-cn)",
}


def partition_for_region(region: str) -> Partition:
    for prefix, partition in _REGION_PREFIXES:
        if region.startswith(prefix):
            return partition
    return "aws"


def partition_from_arn(arn: str) -> Partition | None:
    """The second ``:``-separated field of an ARN, if it names a known partition."""
    parts = arn.split(":", 2)
    if len(parts) < 3 or parts[0] != "arn":
        return None
    known = {
        "aws",
        "aws-us-gov",
        "aws-cn",
        "aws-iso",
        "aws-iso-b",
        "aws-iso-e",
        "aws-iso-f",
        "aws-eusc",
    }
    return parts[1] if parts[1] in known else None  # type: ignore[return-value]


class CostPath(Model):
    id: Literal["estimates", "price_list_api", "cost_explorer", "cost_and_usage_report"]
    name: str
    # Can these credentials use it: yes / no / unknown (not verified for this partition).
    reachable: Literal["yes", "no", "unknown"]
    # Does this add-on read it today?
    in_this_add_on: bool
    detail: str


class PartitionInfo(Model):
    partition: Partition
    label: str
    # How the partition was decided: "credentials" (STS confirmed) or "regions" (not confirmed).
    decided_by: Literal["credentials", "regions"]
    paths: list[CostPath]
    notes: list[str]


def _paths(partition: Partition) -> list[CostPath]:
    estimates = CostPath(
        id="estimates",
        name="Usage estimate (inventory and CloudWatch, at list price)",
        reachable="yes",
        in_this_add_on=True,
        detail=("Works in every partition. Not an invoice: no discounts, credits, tax or support."),
    )
    if partition == "aws":
        return [
            estimates,
            CostPath(
                id="price_list_api",
                name="Price List API (live list prices)",
                reachable="yes",
                in_this_add_on=True,
                detail="Served from us-east-1. Turn it on with SEMOSS_COST_AWS_PRICE_API=true.",
            ),
            CostPath(
                id="cost_explorer",
                name="Cost Explorer (what AWS actually billed)",
                reachable="yes",
                in_this_add_on=False,
                detail=(
                    "ce:GetCostAndUsage from this account. Each request costs $0.01, data "
                    "arrives about a day late, and tag breakdowns need the tag activated "
                    "as a cost allocation tag."
                ),
            ),
            CostPath(
                id="cost_and_usage_report",
                name="Cost and Usage Report / data export (line-item billing)",
                reachable="yes",
                in_this_add_on=False,
                detail="Written to an S3 bucket in this account; no per-request charge.",
            ),
        ]
    if partition == "aws-us-gov":
        return [
            estimates,
            CostPath(
                id="price_list_api",
                name="Price List API (live list prices)",
                reachable="no",
                in_this_add_on=True,
                detail=(
                    "Only served from commercial endpoints, so these credentials cannot call "
                    "it. Build a price file with `python -m semoss_cost.aws_prices` from a "
                    "networked machine and point SEMOSS_COST_AWS_PRICE_FILE at it."
                ),
            ),
            CostPath(
                id="cost_explorer",
                name="Cost Explorer (what AWS actually billed)",
                reachable="no",
                in_this_add_on=False,
                detail=(
                    "Billing for this partition lives in the linked commercial account. "
                    "Call Cost Explorer there with separate commercial credentials."
                ),
            ),
            CostPath(
                id="cost_and_usage_report",
                name="Cost and Usage Report / data export (line-item billing)",
                reachable="yes",
                in_this_add_on=False,
                detail=(
                    "Created in the linked commercial account, then copied into an S3 bucket "
                    "in this partition, which these credentials can read."
                ),
            ),
        ]
    return [
        estimates,
        CostPath(
            id="price_list_api",
            name="Price List API (live list prices)",
            reachable="unknown",
            in_this_add_on=True,
            detail="Not verified for this partition. Use a price file if it fails.",
        ),
        CostPath(
            id="cost_explorer",
            name="Cost Explorer (what AWS actually billed)",
            reachable="unknown",
            in_this_add_on=False,
            detail="Not verified for this partition.",
        ),
        CostPath(
            id="cost_and_usage_report",
            name="Cost and Usage Report / data export (line-item billing)",
            reachable="unknown",
            in_this_add_on=False,
            detail="Not verified for this partition.",
        ),
    ]


def _caller_partition(session: Session, region: str) -> Partition | None:
    """Ask STS who is calling and keep only the partition word. Raises on a failed call."""
    client: Any = session.client("sts", region_name=region)
    arn = client.get_caller_identity().get("Arn")
    return partition_from_arn(arn) if isinstance(arn, str) else None


# One region of each partition the add-on can be asked to read, for finding out which one a
# set of rejected credentials belongs to.
PROBE_REGIONS: tuple[tuple[Partition, str], ...] = (
    ("aws", "us-east-1"),
    ("aws-us-gov", "us-gov-west-1"),
)


def _other_partition(session: Session, tried: Partition) -> Partition | None:
    """Where rejected credentials work instead, when they are valid in the other partition."""
    for partition, region in PROBE_REGIONS:
        if partition == tried:
            continue
        try:
            found = _caller_partition(session, region)
        except Exception:
            continue
        if found is not None:
            return found
    return None


def detect_partition(regions: list[str], session: Session | None) -> PartitionInfo:
    """Decide the partition and list the cost paths it leaves open.

    Never raises: a failed STS call falls back to the regions and says so.
    """
    notes: list[str] = []
    from_regions = sorted({partition_for_region(region) for region in regions})
    if len(from_regions) > 1:
        notes.append(
            "The configured regions belong to different partitions "
            f"({', '.join(from_regions)}). One set of credentials cannot reach both, "
            "so split them into one add-on per partition."
        )
    partition: Partition = from_regions[0] if from_regions else "aws"
    decided_by: Literal["credentials", "regions"] = "regions"
    if session is not None and regions:
        failure: Exception | None = None
        try:
            confirmed = _caller_partition(session, regions[0])
        except Exception as exc:
            failure = exc
            # refused credentials may simply belong to the other partition: ask there
            confirmed = (
                _other_partition(session, partition) if aws_code(exc) in REJECTED_CODES else None
            )
        if confirmed is None:
            if failure is not None:
                notes.append(
                    "Could not confirm the partition with the credentials "
                    f"({plain_failure(failure)}); it is taken from the configured regions."
                )
            else:
                notes.append(
                    "The credentials did not name a partition; it is taken from the regions."
                )
        else:
            decided_by = "credentials"
            if confirmed != partition:
                notes.append(
                    f"The credentials are in {confirmed} but the configured regions are in "
                    f"{partition}. Calls to those regions will be refused until they match."
                )
            partition = confirmed
    return PartitionInfo(
        partition=partition,
        label=LABELS.get(partition, f"Partition {partition}"),
        decided_by=decided_by,
        paths=_paths(partition),
        notes=notes,
    )
