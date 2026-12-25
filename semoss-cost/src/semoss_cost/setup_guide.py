"""What an administrator has to do so each value on the cost pages can be seen.

The page this feeds answers one question per value: is it working, and if not, what exactly is
missing (a SEMOSS setting, a cloud permission, a rate, a first sync). It is built only from what
the add-on already knows: the last result of each sync (including, for a cloud, what happened to
each service), what SEMOSS returned, and which integrations are turned on. Nothing is read from
SEMOSS or a cloud to build it, so opening it never costs a call, and it cannot say something the
syncs did not.

A row has one of four states:

``working``  the value is being read and shown
``action``   something an administrator must change; ``fix`` says what
``waiting``  turned on, but nothing has been read yet
``off``      not turned on; ``fix`` says how, ``needs`` what it would need

Every row lists what it ``needs`` even when it works, so permissions can be granted before the
first sync rather than found by a failed one.
"""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from semoss_cost.models import Model

State = Literal["working", "action", "waiting", "off"]
STATES = ("action", "waiting", "off", "working")

MODEL_LOGS = "MODEL_INFERENCE_LOGS_ENABLED"
USER_TRACKING = "USER_TRACKING_ENABLED"
SETTINGS_PLACE = "in SEMOSS's RDF_Map.prop or, in the container image, as an environment variable"


class SetupRow(Model):
    id: str
    group: str
    value: str
    state: State
    why: str
    fix: list[str] = []
    needs: list[str] = []


class SetupReport(Model):
    counts: dict[str, int]
    rows: list[SetupRow]


# ---------------------------------------------------------------------------------------------
# What to do when SEMOSS refuses or fails a read. Used by the page and by every error response.

_FIXES: dict[str, list[str]] = {
    "access_denied": [
        "Sign in to SEMOSS as an administrator (an ordinary user cannot read usage), then sync "
        "again. If you are one, SEMOSS ended the login: sign in again."
    ],
    "csrf_unavailable": [
        "Turn on SEMOSS's CSRF filter: set ENABLE_CSRF=true in the SEMOSS container (other "
        "deployments: the CSRF filter in the Monolith web.xml), restart SEMOSS, and retry."
    ],
    "network_failure": [
        "Check that the host running the add-on can reach SEMOSS: the address in "
        "SEMOSS_COST_PLATFORM_URL, any proxy in between, and, for a private certificate, "
        "SEMOSS_COST_PLATFORM_CA."
    ],
    "upstream_failure": [
        "SEMOSS answered with an error. Look at SEMOSS's own log for the time of the sync."
    ],
    "invalid_response": [
        "This SEMOSS build answered in a shape the add-on does not recognise (the message names "
        "the fields). Use a SEMOSS build that records model usage; see 'What your SEMOSS "
        "instance must provide' in the guide."
    ],
    "response_too_large": ["Sync a shorter range of days."],
    "window_too_large": ["Sync a shorter range of days."],
    "unstable_pagination": ["Sync a shorter range of days, and do not run two syncs at once."],
    "open_window": ["Sync completed days only, or tick the box to include today's partial day."],
}


def fix_for(code: str | None, kind: str | None = None) -> list[str]:
    """The steps that usually clear this failure, in words. Empty when there is nothing to add."""
    if code == "pixel_rejected":
        setting = (
            f"{USER_TRACKING}=true" if kind in ("database", "function") else f"{MODEL_LOGS}=true"
        )
        build = (
            "Check that this SEMOSS build has the FUNCTION_TRACKING table (older builds do not); "
            "see 'What your SEMOSS instance must provide' in the guide."
            if kind == "function"
            else "Check that this SEMOSS build has the enterprise usage read; see 'What your "
            "SEMOSS instance must provide' in the guide."
        )
        return [
            "Sign in to SEMOSS as an administrator.",
            f"Check that {setting} is set {SETTINGS_PLACE}, restart SEMOSS, and sync again.",
            build,
        ]
    return list(_FIXES.get(code or "", []))


# ---------------------------------------------------------------------------------------------
# facts


@dataclass(frozen=True)
class SemossFacts:
    login_url_set: bool
    autosync_days: int
    # per kind ("model", "database"): the last good sync, the last failure, and what is stored
    last_sync: Mapping[str, Mapping[str, Any] | None]
    failures: Mapping[str, Mapping[str, str]]
    overview: Mapping[str, Sequence[Mapping[str, Any]]]
    rated: frozenset[tuple[str, str]]
    names: Mapping[str, str] = field(default_factory=dict)
    application_names: int = 0
    engine_names: int = 0


@dataclass(frozen=True)
class CloudFacts:
    id: str
    label: str
    enabled: bool
    status: Mapping[str, Any]


@dataclass(frozen=True)
class SetupFacts:
    semoss: SemossFacts
    clouds: Sequence[CloudFacts]
    # status of each other integration as its own status route returns it
    others: Mapping[str, Mapping[str, Any]]


# ---------------------------------------------------------------------------------------------
# SEMOSS rows


def _when(stamp: object) -> str:
    if isinstance(stamp, str):
        try:
            return datetime.fromisoformat(stamp).strftime("%Y-%m-%d %H:%M UTC")
        except ValueError:
            return stamp
    return "an unknown time"


def _quoted(names: Sequence[str], limit: int = 4) -> str:
    shown = ", ".join(names[:limit])
    return shown + (f" and {len(names) - limit} more" if len(names) > limit else "")


def _usage_row(
    facts: SemossFacts, kind: str, row_id: str, value: str, needs: list[str], none_fix: list[str]
) -> SetupRow:
    group = "SEMOSS"
    failure = facts.failures.get(kind)
    seen = sum(int(item["events"]) for item in facts.overview.get(kind, ()))
    if failure is not None:
        return SetupRow(
            id=row_id,
            group=group,
            value=value,
            state="action",
            why=f"The last read, {_when(failure['failed_at'])}, failed: {failure['message']}",
            fix=fix_for(failure["code"], kind)
            or ["Sync again; if it keeps failing, see Troubleshooting in the guide."],
            needs=needs,
        )
    synced = facts.last_sync.get(kind)
    if synced is None:
        return SetupRow(
            id=row_id,
            group=group,
            value=value,
            state="waiting",
            why="Nothing has been read yet.",
            fix=[
                "Open Integrations and sync a closed range of days, signed in as a SEMOSS "
                "administrator."
            ],
            needs=needs,
        )
    if seen == 0:
        return SetupRow(
            id=row_id,
            group=group,
            value=value,
            state="action",
            why="SEMOSS returned nothing for the days that were read. Either nothing ran in "
            "them, or SEMOSS is not recording it.",
            fix=none_fix,
            needs=needs,
        )
    return SetupRow(
        id=row_id,
        group=group,
        value=value,
        state="working",
        why=f"{seen:,} imported; last read {_when(synced['completed_at'])}.",
        needs=needs,
    )


def _semoss_rows(facts: SemossFacts) -> list[SetupRow]:
    rows = [
        _usage_row(
            facts,
            "model",
            "semoss-model",
            "Model calls: who, which model, tokens",
            [
                "Signed in to SEMOSS as an administrator",
                f"{MODEL_LOGS}=true in SEMOSS",
                "A SEMOSS build that records model usage",
            ],
            [
                f"Check that {MODEL_LOGS}=true is set {SETTINGS_PLACE}, and restart SEMOSS.",
                "Make one model call in SEMOSS, wait until that day has ended, and sync it.",
            ],
        )
    ]
    models = list(facts.overview.get("model", ()))
    events = sum(int(item["events"]) for item in models)
    if events:
        lacking = [
            item
            for item in models
            if int(item["recorded"]) < int(item["events"])
            and ("model", str(item["resource"])) not in facts.rated
        ]
        recorded = sum(int(item["recorded"]) for item in models)
        if lacking:
            names = [
                facts.names.get(str(item["resource"]), str(item["resource"])) for item in lacking
            ]
            why = (
                f"SEMOSS recorded no cost for {_quoted(names)}"
                + (" (or any other model)" if recorded == 0 and len(models) > len(lacking) else "")
                + " and no rate is set, so their dollar value shows as Unavailable."
            )
            rows.append(
                SetupRow(
                    id="model-dollars",
                    group="SEMOSS",
                    value="Dollar value of model calls",
                    state="action",
                    why=why,
                    fix=[
                        "Open Integrations, then Rates, and enter a price per million input and "
                        f"output tokens for {_quoted(names)}.",
                        "Rates apply to calls imported afterwards. Use 'Price past usage again' "
                        "to price calls that are already imported.",
                        "Or use a SEMOSS build that records the cost of each call; it is then "
                        "used before any rate.",
                    ],
                    needs=["A rate for each model, or a SEMOSS build that records cost"],
                )
            )
        else:
            how = (
                f"{recorded:,} of {events:,} calls carry a cost SEMOSS recorded; the rest are "
                "estimated from your rates."
                if recorded
                else "No call carries a recorded cost, so every dollar value is estimated from "
                "your rates."
            )
            rows.append(
                SetupRow(
                    id="model-dollars",
                    group="SEMOSS",
                    value="Dollar value of model calls",
                    state="working",
                    why=how,
                    needs=["A rate for each model, or a SEMOSS build that records cost"],
                )
            )
        in_app = sum(int(item["in_application"]) for item in models)
        if in_app == 0:
            rows.append(
                SetupRow(
                    id="semoss-applications",
                    group="SEMOSS",
                    value="Usage by application (owner view, Cost tab)",
                    state="action",
                    why="SEMOSS logged no application for any model call, so every call is "
                    "unassigned and an owner sees nothing.",
                    fix=[
                        "SEMOSS records the application only for calls made through an "
                        "application. Run a call from an application and sync that day.",
                        "If calls already come from applications, this SEMOSS build does not "
                        "record the application (APP_ID); use a newer build.",
                    ],
                    needs=[
                        "Calls made through a SEMOSS application",
                        "A SEMOSS build that logs APP_ID",
                    ],
                )
            )
        else:
            rows.append(
                SetupRow(
                    id="semoss-applications",
                    group="SEMOSS",
                    value="Usage by application (owner view, Cost tab)",
                    state="working",
                    why=f"{in_app:,} of {events:,} calls have an application; the rest show as "
                    "unassigned.",
                    needs=[
                        "Calls made through a SEMOSS application",
                        "A SEMOSS build that logs APP_ID",
                    ],
                )
            )
        if facts.engine_names == 0 and facts.application_names == 0:
            rows.append(
                SetupRow(
                    id="semoss-names",
                    group="SEMOSS",
                    value="Names instead of IDs",
                    state="action",
                    why="No model or application names have been read, so IDs are shown.",
                    fix=[
                        "Sync again as a SEMOSS administrator; names are read at each sync.",
                        "If it stays empty, this SEMOSS build has no name catalog "
                        "(AdminGetEnterpriseUsageFilterOptions); IDs are then all there is.",
                    ],
                    needs=["Signed in as an administrator when syncing"],
                )
            )
        else:
            rows.append(
                SetupRow(
                    id="semoss-names",
                    group="SEMOSS",
                    value="Names instead of IDs",
                    state="working",
                    why=f"{facts.engine_names} model and {facts.application_names} application "
                    "names are known.",
                    needs=["Signed in as an administrator when syncing"],
                )
            )
    rows.append(
        _usage_row(
            facts,
            "database",
            "semoss-queries",
            "Database queries: who, how long",
            [
                "Signed in to SEMOSS as an administrator",
                f"{USER_TRACKING}=true in SEMOSS",
                "SEMOSS's user tracking database (UserTrackingDatabase)",
            ],
            [
                f"Check that {USER_TRACKING}=true is set {SETTINGS_PLACE}, and restart SEMOSS.",
                "Run a query against a SEMOSS database, wait until that day has ended, and sync.",
                "Query tracking carries no application and no per-query bill; that is how SEMOSS "
                "records it.",
            ],
        )
    )
    rows.append(
        SetupRow(
            id="semoss-autosync",
            group="SEMOSS",
            value="Reading usage without anyone pressing Sync",
            state="working" if facts.autosync_days else "off",
            why=(
                f"When an administrator is signed in, days missing from the last "
                f"{facts.autosync_days} are read automatically."
                if facts.autosync_days
                else "Usage is read only when an administrator syncs. There is no background "
                "reader, because the add-on holds no SEMOSS credential of its own."
            ),
            fix=[]
            if facts.autosync_days
            else [
                "Set SEMOSS_COST_AUTOSYNC_DAYS (for example 7) to catch up whenever an "
                "administrator signs in, and restart the add-on."
            ],
            needs=["An administrator signed in to SEMOSS"],
        )
    )
    rows.append(
        SetupRow(
            id="semoss-signin-link",
            group="SEMOSS",
            value="A sign-in link for people who are signed out",
            state="working" if facts.login_url_set else "off",
            why="Signed-out visitors are sent to SEMOSS to sign in."
            if facts.login_url_set
            else "Signed-out visitors see a plain message instead of a link to SEMOSS.",
            fix=[]
            if facts.login_url_set
            else [
                "Set SEMOSS_COST_PLATFORM_LOGIN_URL to the address of SEMOSS's sign-in page "
                "and restart the add-on."
            ],
        )
    )
    return rows


# ---------------------------------------------------------------------------------------------
# cloud rows

# what each step reads, so an administrator can grant it before the first sync
NEEDS: dict[str, dict[str, list[str]]] = {
    "aws": {
        "EC2 and EBS": [
            "ec2:DescribeInstances",
            "ec2:DescribeVolumes",
            "cloudwatch:GetMetricStatistics",
        ],
        "RDS": [
            "rds:DescribeDBInstances",
            "rds:DescribeDBClusters",
            "cloudwatch:GetMetricStatistics",
        ],
        "S3": ["s3:ListAllMyBuckets", "s3:GetBucketLocation", "cloudwatch:GetMetricStatistics"],
        "Fargate": [
            "ecs:ListClusters",
            "ecs:ListServices",
            "ecs:DescribeServices",
            "ecs:DescribeTaskDefinition",
        ],
        "Bedrock": ["cloudwatch:ListMetrics", "cloudwatch:GetMetricStatistics"],
        "Load balancers": ["elasticloadbalancing:DescribeLoadBalancers"],
        "NAT gateways": ["ec2:DescribeNatGateways"],
        "EFS": ["elasticfilesystem:DescribeFileSystems"],
        "Secrets Manager": ["secretsmanager:ListSecrets"],
        "KMS keys": ["kms:ListKeys", "kms:DescribeKey"],
        "CloudWatch Logs": ["logs:DescribeLogGroups"],
        "OpenSearch": ["es:ListDomainNames", "es:DescribeDomains"],
        "ElastiCache": [
            "elasticache:DescribeCacheClusters",
            "elasticache:DescribeServerlessCaches",
        ],
        "Redshift": ["redshift:DescribeClusters"],
        "Athena": [
            "athena:ListWorkGroups",
            "athena:ListQueryExecutions",
            "athena:BatchGetQueryExecution",
        ],
    },
    "azure": {
        "Virtual machines": ["Reader", "Monitoring Reader"],
        "Virtual machine scale sets": ["Reader", "Monitoring Reader"],
        "Managed disks": ["Reader"],
        "Blob storage": ["Reader", "Monitoring Reader"],
        "PostgreSQL flexible servers": ["Reader", "Monitoring Reader"],
        "MySQL flexible servers": ["Reader", "Monitoring Reader"],
    },
    "gcp": {
        "Compute Engine instances": ["roles/compute.viewer", "roles/monitoring.viewer"],
        "Persistent Disk": ["roles/compute.viewer"],
        "Cloud Storage": ["storage.buckets.list", "roles/monitoring.viewer"],
    },
}

_WHO = {
    "aws": "the role or credentials the add-on runs as",
    "azure": "the identity the add-on runs as",
    "gcp": "the service account the add-on runs as",
}
_UNIT = {"aws": "region", "azure": "subscription", "gcp": "project"}
_BELONGS = {
    "aws": "account and partition",
    "azure": "tenant",
    "gcp": "project",
}
_SWITCH = {
    "aws": "SEMOSS_COST_AWS_ENABLED=true and SEMOSS_COST_AWS_REGIONS",
    "azure": "SEMOSS_COST_AZURE_ENABLED=true and SEMOSS_COST_AZURE_SUBSCRIPTIONS",
    "gcp": "SEMOSS_COST_GCP_ENABLED=true and SEMOSS_COST_GCP_PROJECTS",
}
_SECTION = {
    "aws": "AWS usage estimates",
    "azure": "Azure usage estimates",
    "gcp": "GCP usage estimates",
}
_SEVERITY = ["refused", "unreachable", "denied", "failed", "timed_out", "read"]


def _worst(states: Sequence[str]) -> str:
    return min(states, key=_SEVERITY.index)


def _service_row(
    cloud: CloudFacts, step: str, needs: list[str], steps: list[Mapping[str, Any]]
) -> SetupRow:
    base = {
        "id": f"{cloud.id}-{step.lower().replace(' ', '-')}",
        "group": cloud.label,
        "value": step,
        "needs": needs,
    }
    if not steps:
        synced = cloud.status.get("last_sync_at")
        return SetupRow(
            **base,
            state="waiting",
            why="Not read yet." if not synced else "The last sync did not report this service.",
            fix=["Open Integrations and sync."] if not synced else ["Sync again."],
        )
    state = _worst([str(item["state"]) for item in steps])

    def where(wanted: str) -> str:
        return ", ".join(str(item["scope"]) for item in steps if item["state"] == wanted)

    who = _WHO[cloud.id]
    if state == "read":
        count = len(steps)
        read = f"Read in {count} {_UNIT[cloud.id]}{'' if count == 1 else 's'}."
        counted = [item.get("lines") for item in steps]
        if all(found == 0 for found in counted):
            read += (
                " It found nothing to count: none of this kind exist there, or none had usage "
                "in the days read."
            )
        return SetupRow(**base, state="working", why=read)
    if state == "denied":
        return SetupRow(
            **base,
            state="action",
            why=f"{who.capitalize()} is not allowed to read it in {where('denied')}.",
            fix=[
                f"Grant {who} read access: {', '.join(needs)}.",
                "Sync again. Other services were not affected.",
            ],
        )
    if state == "refused":
        reason = next((str(item.get("reason")) for item in steps if item["state"] == "refused"), "")
        # AWS can tell when the credentials are fine but belong to the other partition
        other = next(
            (
                found.group(0)
                for detail in map(str, cloud.status.get("details") or [])
                if (found := re.search(r"The credentials are in .*? until they match\.", detail))
            ),
            None,
        )
        return SetupRow(
            **base,
            state="action",
            why=f"The credentials were not accepted ({reason}). Nothing was read for "
            f"{where('refused')}, and the last stored values are kept.",
            fix=[
                *([other] if other else []),
                f"Check {who}: it must exist, be current and belong to the right "
                f"{_BELONGS[cloud.id]}.",
                "Run `python -m semoss_cost check --online` on the host to test it, then sync "
                "again.",
            ],
        )
    if state == "unreachable":
        return SetupRow(
            **base,
            state="action",
            why=f"The {cloud.label} service could not be reached for {where('unreachable')}.",
            fix=[
                "Check outbound HTTPS from the host running the add-on (firewall, proxy, private "
                "network endpoints, certificate trust), then sync again."
            ],
        )
    if state == "timed_out":
        return SetupRow(
            **base,
            state="action",
            why=f"The sync ran out of time before reading it in {where('timed_out')}.",
            fix=[
                "Sync a shorter range of days, or raise "
                f"SEMOSS_COST_{cloud.id.upper()}_SYNC_SECONDS and restart the add-on."
            ],
        )
    reason = next((str(item.get("reason")) for item in steps if item["state"] == "failed"), "")
    return SetupRow(
        **base,
        state="action",
        why=f"The read failed for {where('failed')}: {reason}.",
        fix=[
            "Sync again. If it repeats, look at the cloud's own service health and logs for "
            "this call."
        ],
    )


def _price_row(cloud: CloudFacts) -> SetupRow:
    status = cloud.status
    last = status.get("last_result") or {}
    base = {"id": f"{cloud.id}-prices", "group": cloud.label, "value": "Dollar value (list prices)"}
    prices = status.get("prices")
    # what is stored is what the pages show; the last sync may have read nothing at all
    stored = status.get("stored_lines")
    lines = int(stored if stored is not None else last.get("lines", 0) or 0)
    priced = status.get("stored_priced") if stored is not None else last.get("priced_lines")
    if cloud.id == "aws" and prices is None:
        if status.get("price_api"):
            return SetupRow(
                **base,
                state="waiting",
                why="Prices are fetched from the AWS Price List API at the first sync.",
                fix=["Open Integrations and sync."],
                needs=["pricing:GetProducts"],
            )
        return SetupRow(
            **base,
            state="action",
            why="No price catalog is loaded, so every AWS line shows Unavailable.",
            fix=[
                "Set SEMOSS_COST_AWS_PRICE_API=true (commercial regions) and give the role "
                "pricing:GetProducts, or build a catalog with `python -m semoss_cost.aws_prices` "
                "and set SEMOSS_COST_AWS_PRICE_FILE (regions the Price List API does not serve).",
                "Restart the add-on and sync again.",
            ],
            needs=["pricing:GetProducts, or a price file"],
        )
    if not last:
        return SetupRow(**base, state="waiting", why="Nothing has been synced yet.")
    if not lines:
        return SetupRow(
            **base,
            state="waiting",
            why="No usage lines are stored yet, so there is nothing to price.",
            fix=["Resolve any service above that needs action, then sync again."],
        )
    if lines and priced == 0:
        return SetupRow(
            **base,
            state="action",
            why=f"None of the {lines:,} stored lines has a price, so every dollar value is "
            "Unavailable.",
            fix=[
                f"Read the price notes in the {cloud.label} panel for the reason, then see "
                f"'{_SECTION[cloud.id]}' in the guide for how prices are supplied."
            ],
        )
    if lines and isinstance(priced, int) and priced < lines:
        return SetupRow(
            **base,
            state="working",
            why=f"{priced:,} of {lines:,} stored lines are priced; {lines - priced:,} show as "
            "Unavailable because no list price was found for them.",
        )
    return SetupRow(**base, state="working", why="Every stored line has a list price.")


def _cloud_rows(cloud: CloudFacts) -> list[SetupRow]:
    if not cloud.enabled:
        return [
            SetupRow(
                id=f"{cloud.id}-off",
                group=cloud.label,
                value=f"{cloud.label} usage estimates",
                state="off",
                why=f"Not turned on, so no {cloud.label} value is shown.",
                fix=[
                    f"Set {_SWITCH[cloud.id]}, restart the add-on, and see '{_SECTION[cloud.id]}' "
                    "in the guide for the read-only access it needs."
                ],
            )
        ]
    last = cloud.status.get("last_result") or {}
    steps: list[Mapping[str, Any]] = list(last.get("steps") or [])
    rows = [
        _service_row(cloud, step, needs, [item for item in steps if item["step"] == step])
        for step, needs in NEEDS[cloud.id].items()
    ]
    rows.append(_price_row(cloud))
    if cloud.id == "aws":
        rows.append(
            SetupRow(
                id="aws-bedrock-calls",
                group=cloud.label,
                value="Bedrock: each call matched to its invocation record",
                state="waiting" if cloud.status.get("bedrock_calls") else "off",
                why="Turned on. Run the check in the AWS panel to confirm the role may read "
                "the log group."
                if cloud.status.get("bedrock_calls")
                else "Not turned on, so Bedrock is estimated from CloudWatch token counts only.",
                fix=[]
                if cloud.status.get("bedrock_calls")
                else [
                    "Have someone with the rights send Bedrock model-invocation logging to a "
                    "CloudWatch Logs group, then set SEMOSS_COST_AWS_BEDROCK_LOG_GROUP (and "
                    "SEMOSS_COST_AWS_BEDROCK_LOG_REGION) and restart the add-on."
                ],
                needs=[
                    "logs:StartQuery and logs:GetQueryResults on that log group",
                    "logs:StopQuery",
                ],
            )
        )
    return rows


# ---------------------------------------------------------------------------------------------
# the other integrations: on or off, and whether they have read anything

_OTHERS: dict[str, tuple[str, str, str, list[str]]] = {
    "databricks": (
        "Databricks",
        "SEMOSS_COST_DATABRICKS_ENABLED=true",
        "Databricks usage (DBUs)",
        [
            "A service principal with CAN USE on one SQL warehouse",
            "SELECT on system.billing.usage and system.billing.list_prices",
            "SELECT on system.query.history, to match queries",
        ],
    ),
    "snowflake": (
        "Snowflake",
        "SEMOSS_COST_SNOWFLAKE_ENABLED=true",
        "Snowflake credits",
        [
            "A user whose role has USAGE on one warehouse",
            "Read on the SNOWFLAKE.ACCOUNT_USAGE views the guide lists",
        ],
    ),
    "bigquery": (
        "BigQuery",
        "SEMOSS_COST_BIGQUERY_ENABLED=true",
        "BigQuery billed bytes",
        ["roles/bigquery.jobUser", "roles/bigquery.resourceViewer, in each project"],
    ),
    "functions": (
        "AWS Textract and Transcribe",
        "SEMOSS_COST_AWS_ENABLED=true",
        "Textract pages and Transcribe audio",
        [
            f"{USER_TRACKING}=true in SEMOSS, and a build with the FUNCTION_TRACKING table",
            "Signed in as a SEMOSS administrator when syncing",
        ],
    ),
}


def _other_rows(others: Mapping[str, Mapping[str, Any]]) -> list[SetupRow]:
    rows: list[SetupRow] = []
    for key, (label, switch, value, needs) in _OTHERS.items():
        status = others.get(key) or {"enabled": False}
        if not status.get("enabled"):
            rows.append(
                SetupRow(
                    id=f"{key}-off",
                    group=label,
                    value=value,
                    state="off",
                    why="Not turned on.",
                    fix=[
                        f"Set {switch}, restart the add-on, and see the {label} section of the "
                        "guide for the settings and access it needs."
                    ],
                    needs=needs,
                )
            )
            continue
        synced = status.get("last_sync_at")
        failure = status.get("last_failure")
        if failure:
            rows.append(
                SetupRow(
                    id=f"{key}-read",
                    group=label,
                    value=value,
                    state="action",
                    why=f"The last read, {_when(failure['failed_at'])}, failed: "
                    f"{failure['message']}",
                    fix=fix_for(failure["code"], "function")
                    or ["Sync again; if it keeps failing, see Troubleshooting in the guide."],
                    needs=needs,
                )
            )
            continue
        rows.append(
            SetupRow(
                id=f"{key}-read",
                group=label,
                value=value,
                state="working" if synced else "waiting",
                why=f"Last read {_when(synced)}."
                if synced
                else "Turned on; nothing has been read yet.",
                fix=[] if synced else ["Open Integrations and sync."],
                needs=needs,
            )
        )
    providers = others.get("providers") or {"enabled": False}
    if not providers.get("enabled"):
        rows.append(
            SetupRow(
                id="providers-off",
                group="OpenAI, Anthropic, Zilliz",
                value="The provider's own usage report",
                state="off",
                why="Not turned on.",
                fix=[
                    "Set the provider's enable setting and an organization admin key file; see "
                    "the OpenAI and Anthropic section of the guide."
                ],
                needs=[
                    "An organization-level admin key, used read-only, in a file only the add-on "
                    "can read"
                ],
            )
        )
    else:
        for name, item in (providers.get("providers") or {}).items():
            synced = item.get("last_sync_at")
            rows.append(
                SetupRow(
                    id=f"provider-{name}",
                    group="OpenAI, Anthropic, Zilliz",
                    value=f"{item.get('label', name)} usage report",
                    state="working" if synced else "waiting",
                    why=f"Last read {_when(synced)}."
                    if synced
                    else "Turned on; nothing has been read yet.",
                    fix=[] if synced else ["Open Integrations and sync."],
                    needs=["An organization-level admin key (an ordinary project key is refused)"],
                )
            )
    return rows


def build_setup(facts: SetupFacts) -> SetupReport:
    rows = _semoss_rows(facts.semoss)
    for cloud in facts.clouds:
        rows.extend(_cloud_rows(cloud))
    rows.extend(_other_rows(facts.others))
    counts = {state: sum(row.state == state for row in rows) for state in STATES}
    return SetupReport(counts=counts, rows=rows)
