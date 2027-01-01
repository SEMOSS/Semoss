"""Check the add-on's settings before it starts, and say what is wrong in plain words.

``python -m semoss_cost check`` reads the same environment the service reads and reports
every problem at once, instead of the first one as a traceback. ``--online`` also makes a
few read-only calls: it asks SEMOSS for its address and, when AWS is on, asks STS which
partition the credentials belong to. Nothing is written or created: the database file
is only checked for a place to live.

What is printed is the name of the setting and what is wrong with it. The SEMOSS address and
the database path are shown, because a wrong one is the usual mistake; a key, token or
password is never printed, and neither is the account behind AWS credentials. Failures are
described in words, not by the name of the library's exception.
"""

import importlib.util
import os
import sqlite3
import ssl
from collections.abc import Callable, Mapping
from functools import partial
from pathlib import Path
from typing import Literal, TypeVar

import httpx
from pydantic import ValidationError

from semoss_cost.alert_delivery import AlertSettings
from semoss_cost.aws_partition import detect_partition
from semoss_cost.aws_usage import AwsSettings, Session, default_session
from semoss_cost.azure_usage import AzureSettings
from semoss_cost.bigquery_usage import BigQuerySettings
from semoss_cost.databricks_usage import DatabricksSettings
from semoss_cost.embedding import base_path, frame_ancestors
from semoss_cost.failures import plain_failure
from semoss_cost.gcp_usage import GcpSettings
from semoss_cost.malloc_tuning import arenas_from_env
from semoss_cost.models import Model
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.provider_usage import PROVIDERS, ProviderSettings
from semoss_cost.read_budget import read_pool_bytes
from semoss_cost.snowflake_usage import SnowflakeSettings

Level = Literal["ok", "note", "warn", "error"]
T = TypeVar("T")

PROBE_SECONDS = 10.0
RETIRED = ("SEMOSS_COST_USE_SEMOSS_SESSION", "SEMOSS_COST_COOKIE_SAMESITE")
TITLES: dict[str, str] = {"openai": "OpenAI", "anthropic": "Anthropic", "zilliz": "Zilliz"}
SYMBOLS: dict[str, str] = {"ok": "ok   ", "note": "note ", "warn": "WARN ", "error": "ERROR"}


class Finding(Model):
    area: str
    level: Level
    message: str


class ConfigurationError(Exception):
    """The add-on cannot start with the settings it was given."""

    def __init__(self, findings: list[Finding]) -> None:
        self.findings = findings
        problems = [item for item in findings if item.level == "error"]
        lines = [f"The add-on cannot start: {len(problems)} setting problem(s)."]
        lines.extend(f"  - {item.area}: {item.message}" for item in problems)
        lines.append("Run `python -m semoss_cost check` for the full report.")
        super().__init__("\n".join(lines))


def reason(exc: BaseException) -> str:
    """Why a setting failed, without repeating a value that may be a secret."""
    if isinstance(exc, ValidationError):
        found = exc.errors(include_input=False, include_url=False)
        return "; ".join(
            f"{'.'.join(str(part) for part in item['loc']) or 'settings'}: {item['msg']}"
            for item in found
        )
    if isinstance(exc, OSError):
        name = f" {exc.filename}" if exc.filename else ""
        return f"cannot read{name}: {exc.strerror or 'the file cannot be read'}"
    if isinstance(exc, ValueError):
        text = str(exc)
        if text.startswith(("invalid literal", "could not convert")):
            return "a value is not a valid number"
        return text
    return plain_failure(exc)


def _missing_module(name: str) -> bool:
    try:
        return importlib.util.find_spec(name) is None
    except (ImportError, ValueError):
        return True


def _database(env: Mapping[str, str]) -> Finding:
    path = Path(env.get("SEMOSS_COST_DB", "data/platform.db")).expanduser().resolve()
    if path.is_dir():
        return Finding(area="Database", level="error", message=f"{path} is a folder, not a file")
    if path.exists():
        if not os.access(path, os.R_OK | os.W_OK):
            return Finding(area="Database", level="error", message=f"{path} is not writable")
        return Finding(area="Database", level="ok", message=f"{path} exists and is writable")
    parent = path.parent
    while not parent.exists() and parent != parent.parent:
        parent = parent.parent
    if not parent.is_dir() or not os.access(parent, os.W_OK | os.X_OK):
        return Finding(
            area="Database",
            level="error",
            message=f"{path} cannot be created: {parent} is not a writable folder",
        )
    return Finding(area="Database", level="ok", message=f"{path} will be created on first start")


# the id the connected workspace files its SEMOSS under (platform.SOURCE; not imported here)
_LEDGER_SOURCE = "local"


def _ledger_binding(env: Mapping[str, str], settings: PlatformSettings) -> Finding | None:
    """An existing ledger file belongs to one SEMOSS address and timezone. Starting it with
    another would answer 409 to every request, so say so before the start."""
    path = Path(env.get("SEMOSS_COST_DB", "data/platform.db")).expanduser().resolve()
    if not path.is_file():
        return None
    try:
        db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            row = db.execute(
                "SELECT pixel_url, timezone FROM semoss_sources WHERE id=?", (_LEDGER_SOURCE,)
            ).fetchone()
        finally:
            db.close()
    except sqlite3.Error:
        return None  # not a ledger yet, or one the next start will migrate
    if row is None:
        return None
    different = [
        name
        for name, then, now in (
            ("URL", row[0], settings.pixel_url),
            ("timezone", row[1], settings.timezone),
        )
        if then != now
    ]
    if not different:
        return None
    return Finding(
        area="Database",
        level="error",
        message=f"{path} was made for a different SEMOSS {' and '.join(different)}, so every "
        "request would be refused (409). Point SEMOSS_COST_DB at a new file, or set "
        "SEMOSS_COST_PLATFORM_URL and SEMOSS_COST_PLATFORM_TIMEZONE back to what they were",
    )


def _load(
    findings: list[Finding], area: str, load: Callable[[], T], done: Callable[[T], Finding | None]
) -> T | None:
    try:
        value = load()
    except Exception as exc:
        findings.append(Finding(area=area, level="error", message=reason(exc)))
        return None
    found = done(value)
    if found is not None:
        findings.append(found)
    return value


def _switch(findings: list[Finding]) -> bool | None:
    from semoss_cost.platform import is_cost_enabled

    def done(on: bool) -> Finding:
        if on:
            return Finding(area="Switch", level="ok", message="SEMOSS_COST_ENABLED is true")
        return Finding(
            area="Switch",
            level="note",
            message=(
                "SEMOSS_COST_ENABLED is not true: the service will start but answer only "
                "/health. The remaining checks still run."
            ),
        )

    return _load(findings, "Switch", is_cost_enabled, done)


def _semoss(findings: list[Finding]) -> tuple[PlatformSettings | None, bool]:
    """The SEMOSS connection, and whether its certificate file (if any) can be loaded."""

    def done(item: PlatformSettings) -> Finding:
        return Finding(
            area="SEMOSS",
            level="ok",
            message=f"address is {item.base_url} (not contacted; add --online to test it)",
        )

    settings = _load(findings, "SEMOSS", PlatformSettings.from_env, done)
    trusted = True
    if settings is not None and settings.ca_file is not None:
        try:
            ssl.create_default_context(cafile=str(settings.ca_file))
        except (OSError, ssl.SSLError):
            trusted = False
            findings.append(
                Finding(
                    area="SEMOSS",
                    level="error",
                    message="SEMOSS_COST_PLATFORM_CA is not a usable certificate file "
                    "(missing, unreadable, or not a PEM certificate)",
                )
            )
    return settings, trusted


def _numbers(findings: list[Finding]) -> None:
    from semoss_cost.platform import autosync_days_from_env, heavy_reads_from_env

    # each one's message already names the setting
    loaders: tuple[Callable[[], object], ...] = (
        autosync_days_from_env,
        heavy_reads_from_env,
        arenas_from_env,
        read_pool_bytes,
    )
    bad = False
    for load in loaders:
        try:
            load()
        except Exception as exc:
            bad = True
            findings.append(Finding(area="Limits", level="error", message=reason(exc)))
    if not bad:
        findings.append(Finding(area="Limits", level="ok", message="numeric settings are in range"))


def _embedding(findings: list[Finding]) -> None:
    _load(
        findings,
        "Embedding",
        frame_ancestors,
        lambda found: Finding(
            area="Embedding",
            level="ok",
            message=(
                f"{len(found)} origin(s) may frame the add-on"
                if found
                else "no origin may frame the add-on (the Cost tab in SEMOSS needs one "
                "when the add-on runs on another address)"
            ),
        ),
    )

    def under(prefix: str) -> Finding | None:
        if not prefix:
            return None
        return Finding(
            area="Embedding",
            level="ok",
            message=f"pages are served under {prefix}; the proxy must remove that prefix "
            "before a request reaches the add-on",
        )

    _load(findings, "Embedding", base_path, under)
    for name in RETIRED:
        if os.environ.get(name):
            findings.append(
                Finding(
                    area="Embedding",
                    level="warn",
                    message=f"{name} is no longer used: the add-on has no sign-in of its own and "
                    "acts as the SEMOSS login the browser already holds",
                )
            )


def _provider(
    findings: list[Finding],
    area: str,
    load: Callable[[], object],
    modules: tuple[tuple[str, str], ...] = (),
) -> object | None:
    """Load one provider's settings; when it is on, check what it needs is installed."""

    def done(item: object) -> Finding:
        on = bool(getattr(item, "enabled", False))
        return Finding(area=area, level="ok", message="on" if on else "off")

    settings = _load(findings, area, load, done)
    if settings is not None and getattr(settings, "enabled", False):
        price_file = getattr(settings, "price_file", None)
        if isinstance(price_file, Path) and not (
            price_file.is_file() and os.access(price_file, os.R_OK)
        ):
            findings.append(
                Finding(
                    area=area,
                    level="error",
                    message=f"the price file {price_file} does not exist or cannot be read",
                )
            )
        for module, extra in modules:
            if _missing_module(module):
                findings.append(
                    Finding(
                        area=area,
                        level="error",
                        message=f"the {module} package is not installed: uv sync --extra {extra}",
                    )
                )
    return settings


def _aws(findings: list[Finding]) -> AwsSettings | None:
    settings = _provider(findings, "AWS", AwsSettings.from_env, (("boto3", "aws"),))
    if not isinstance(settings, AwsSettings) or not settings.enabled:
        return None
    if (settings.price_api or settings.price_file) and _missing_module("ijson"):
        findings.append(
            Finding(
                area="AWS",
                level="error",
                message="the ijson package is not installed (needed for prices): "
                "uv sync --extra aws",
            )
        )
    info = detect_partition(settings.regions, None)
    findings.extend(Finding(area="AWS", level="error", message=note) for note in info.notes)
    if not info.notes:
        findings.append(Finding(area="AWS", level="ok", message=f"regions are in {info.label}"))
    if settings.price_file is None:
        later = " (unless prices were uploaded earlier)"
        if info.partition == "aws-us-gov":
            why = (
                "SEMOSS_COST_AWS_PRICE_FILE is not set and the Price List API is not served in "
                "this partition, so the first AWS sync will be refused" + later + ": build a "
                "price file with `python -m semoss_cost.aws_prices` and set it"
            )
        elif not settings.price_api:
            why = (
                "neither SEMOSS_COST_AWS_PRICE_FILE nor SEMOSS_COST_AWS_PRICE_API=true is set, "
                "so the first AWS sync will be refused" + later
            )
        else:
            why = ""
        if why:
            findings.append(Finding(area="AWS", level="warn", message=why))
    if info.partition == "aws-us-gov":
        findings.append(
            Finding(
                area="AWS",
                level="note",
                message=(
                    "this partition has no Cost Explorer or Price List API for the add-on to "
                    "read, so figures are estimates from usage and a price file"
                ),
            )
        )
    return settings


def _without_repeats(findings: list[Finding]) -> list[Finding]:
    """The same finding once: two checks can notice the same cause."""
    seen: set[tuple[str, str, str]] = set()
    kept: list[Finding] = []
    for item in findings:
        key = (item.area, item.level, item.message)
        if key not in seen:
            seen.add(key)
            kept.append(item)
    return kept


def run_checks(
    *,
    online: bool = False,
    transport: httpx.BaseTransport | None = None,
    session: Session | None = None,
) -> list[Finding]:
    """Every check, in the order an operator meets them. Never raises."""
    findings: list[Finding] = []
    switched_on = _switch(findings)
    semoss, trusted = _semoss(findings)
    findings.append(_database(os.environ))
    if semoss is not None and (mismatch := _ledger_binding(os.environ, semoss)) is not None:
        findings.append(mismatch)
    _numbers(findings)
    _embedding(findings)
    aws = _aws(findings)
    _provider(findings, "Azure", AzureSettings.from_env, (("azure.identity", "azure"),))
    _provider(findings, "GCP", GcpSettings.from_env, (("google.auth", "gcp"),))
    bigquery = _provider(findings, "BigQuery", BigQuerySettings.from_env)
    if isinstance(bigquery, BigQuerySettings) and bigquery.adc and _missing_module("google.auth"):
        findings.append(
            Finding(
                area="BigQuery",
                level="error",
                message="the google.auth package is not installed: uv sync --extra gcp",
            )
        )
    _provider(findings, "Databricks", DatabricksSettings.from_env)
    _provider(findings, "Snowflake", SnowflakeSettings.from_env)
    for name in PROVIDERS:
        _provider(findings, TITLES[name], partial(ProviderSettings.from_env, name))

    def alerts(item: AlertSettings) -> Finding:
        names = ", ".join(item.channels)
        return Finding(area="Alerts", level="ok", message=f"{names} delivery" if names else "off")

    _load(findings, "Alerts", AlertSettings.from_env, alerts)
    if online:
        findings.extend(_online(semoss if trusted else None, aws, transport, session))
    findings = _without_repeats(findings)
    if switched_on is False:
        # An add-on that is off never reads these settings, so they cannot stop it starting.
        return [
            item.model_copy(
                update={
                    "level": "warn",
                    "message": item.message + " (the add-on is off; this would stop it starting)",
                }
            )
            if item.level == "error"
            else item
            for item in findings
        ]
    return findings


def _online(
    semoss: PlatformSettings | None,
    aws: AwsSettings | None,
    transport: httpx.BaseTransport | None,
    session: Session | None,
) -> list[Finding]:
    found: list[Finding] = []
    if semoss is not None:
        found.append(_reach(semoss, transport))
    if aws is not None:
        found.append(_identity(aws, session))
    found.append(
        Finding(
            area="Online",
            level="note",
            message="only SEMOSS and AWS are checked online; other providers are checked "
            "when their first sync runs",
        )
    )
    return found


def _reach(semoss: PlatformSettings, transport: httpx.BaseTransport | None) -> Finding:
    from semoss_cost.semoss_connector import tls_verification

    try:
        with httpx.Client(
            verify=tls_verification(semoss.ca_file),
            timeout=PROBE_SECONDS,
            follow_redirects=False,
            transport=transport,
        ) as client:
            status = client.get(semoss.base_url + "/").status_code
    except (OSError, ssl.SSLError, httpx.HTTPError) as exc:
        hint = ""
        if "CERTIFICATE_VERIFY_FAILED" in str(exc):
            hint = " (set SEMOSS_COST_PLATFORM_CA to the certificate SEMOSS's is signed by)"
        return Finding(
            area="SEMOSS",
            level="error",
            message=f"cannot reach SEMOSS: {plain_failure(exc)}{hint}",
        )
    if status >= 500:
        return Finding(
            area="SEMOSS",
            level="error",
            message=f"something answered at the SEMOSS address but with a server error "
            f"(HTTP {status}); SEMOSS or the proxy in front of it is not healthy",
        )
    return Finding(
        area="SEMOSS",
        level="ok",
        message=f"reached the SEMOSS address (HTTP {status} for its home page; any answer "
        "below 500 means the address and certificate work)",
    )


def _identity(aws: AwsSettings, session: Session | None) -> Finding:
    try:
        info = detect_partition(aws.regions, session or default_session())
    except Exception as exc:
        return Finding(
            area="AWS", level="error", message=f"cannot start an AWS session: {reason(exc)}"
        )
    if info.decided_by != "credentials":
        return Finding(
            area="AWS",
            level="error",
            message=" ".join(info.notes)
            or "AWS did not say which partition the credentials are in",
        )
    if info.notes:
        return Finding(area="AWS", level="error", message=" ".join(info.notes))
    return Finding(area="AWS", level="ok", message=f"credentials work and are in {info.label}")


def render(findings: list[Finding]) -> str:
    lines = ["semoss-cost preflight", ""]
    lines.extend(f"  {SYMBOLS[item.level]} {item.area:<11} {item.message}" for item in findings)
    errors = sum(item.level == "error" for item in findings)
    warnings = sum(item.level == "warn" for item in findings)
    lines.append("")
    if errors:
        lines.append(f"{errors} problem(s) to fix before the add-on will start.")
    else:
        extra = f" ({warnings} warning(s))" if warnings else ""
        lines.append(f"Ready to start{extra}.")
    return "\n".join(lines)


def require_valid_environment() -> None:
    """Stop with one readable message, listing every problem, if the settings are unusable."""
    findings = run_checks()
    if any(item.level == "error" for item in findings):
        raise ConfigurationError(findings)
