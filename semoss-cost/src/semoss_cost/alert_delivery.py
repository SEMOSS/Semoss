"""Optional delivery of budget alerts to a webhook and/or email.

The destination is chosen by whoever deploys the add-on, in environment variables; it is
never typed into the web UI, so no signed-in user can aim the server at an address. A
webhook URL or SMTP password is a secret: it is never logged, returned by an API, or put in
an error message. Delivery reports only the channel, a host name and a short result.

Messages carry budget names, amounts, run-out dates and the largest resources and
applications. User names are left out unless the deployer opts in.
"""

import contextlib
import ipaddress
import os
import re
import smtplib
import ssl
import threading
from collections.abc import Callable
from decimal import Decimal
from email.message import EmailMessage
from typing import Literal, Protocol, Self
from urllib.parse import urlsplit

import httpx
from pydantic import Field, SecretStr, ValidationError, model_validator

from semoss_cost.budgets import BudgetAlert, Driver
from semoss_cost.models import Model

Channel = Literal["webhook", "email"]
# Alerts worth interrupting someone for. Missing prices and empty data stay in the app.
NOTIFY_KINDS = ("threshold", "over_budget", "projected_overrun")
KIND_LABELS = {
    "threshold": "reached its alert threshold",
    "over_budget": "is over its limit",
    "projected_overrun": "is on pace to run out",
}
TIMEOUT_SECONDS = 10.0  # for one network step
# One channel's whole attempt: connecting, greeting, STARTTLS, login and sending add up, so a
# server that answers some steps and stalls on another could otherwise cost several timeouts.
DEADLINE_SECONDS = 10.0
MAX_RECIPIENTS = 20
MAX_NAME = 80
EMAIL = re.compile(r"^[^@\s,;<>\"']+@[^@\s,;<>\"']+\.[^@\s,;<>\"']+$")
HOST = re.compile(r"^[A-Za-z0-9.-]{1,253}$")
CONTROL = re.compile(r"[\x00-\x1f\x7f]+")


def is_loopback(host: str) -> bool:
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


class AlertSettings(Model):
    webhook_url: SecretStr | None = None
    smtp_host: str | None = Field(default=None, max_length=253)
    smtp_port: int = Field(default=587, ge=1, le=65535)
    smtp_security: Literal["starttls", "ssl", "none"] = "starttls"
    smtp_user: str | None = Field(default=None, max_length=256)
    smtp_password: SecretStr | None = None
    mail_from: str | None = None
    mail_to: list[str] = Field(default_factory=list, max_length=MAX_RECIPIENTS)
    include_users: bool = False

    @model_validator(mode="after")
    def coherent(self) -> Self:
        if self.webhook_url is not None:
            parts = urlsplit(self.webhook_url.get_secret_value())
            host = parts.hostname
            if (
                host is None
                or parts.username is not None
                or parts.password is not None
                or len(self.webhook_url.get_secret_value()) > 2048
                or (parts.scheme != "https" and not (parts.scheme == "http" and is_loopback(host)))
            ):
                raise ValueError(
                    "Alert webhook must be an https URL without embedded credentials "
                    "(http only for a literal loopback address)"
                )
        if self.smtp_host is None:
            if self.mail_from or self.mail_to or self.smtp_user or self.smtp_password:
                raise ValueError("Alert email settings need SEMOSS_COST_ALERT_SMTP_HOST")
            return self
        if not HOST.fullmatch(self.smtp_host):
            raise ValueError("Alert SMTP host is not a valid host name")
        if self.smtp_security == "none" and not is_loopback(self.smtp_host):
            raise ValueError("Unencrypted alert email is only allowed to a literal loopback host")
        addresses = [self.mail_from, *self.mail_to]
        if not self.mail_from or not self.mail_to:
            raise ValueError("Alert email needs both a sender and at least one recipient")
        if not all(item and EMAIL.fullmatch(item) for item in addresses):
            raise ValueError("Alert email addresses must be plain name@domain addresses")
        if (self.smtp_user is None) != (self.smtp_password is None):
            raise ValueError("Alert SMTP user and password must be set together")
        return self

    @classmethod
    def from_env(cls) -> Self:
        def read(name: str) -> str | None:
            value = os.environ.get(f"SEMOSS_COST_ALERT_{name}", "").strip()
            return value or None

        flag = (read("INCLUDE_USERS") or "false").lower()
        if flag not in {"true", "false"}:
            raise ValueError("SEMOSS_COST_ALERT_INCLUDE_USERS must be true or false")
        recipients = [item.strip() for item in (read("MAIL_TO") or "").split(",") if item.strip()]
        values: dict[str, object] = {
            "webhook_url": read("WEBHOOK_URL"),
            "smtp_host": read("SMTP_HOST"),
            "smtp_user": read("SMTP_USER"),
            "smtp_password": read("SMTP_PASSWORD"),
            "mail_from": read("MAIL_FROM"),
            "mail_to": recipients,
            "include_users": flag == "true",
        }
        if (port := read("SMTP_PORT")) is not None:
            values["smtp_port"] = port
        if (security := read("SMTP_SECURITY")) is not None:
            values["smtp_security"] = security.lower()
        try:
            return cls.model_validate({k: v for k, v in values.items() if v is not None})
        except ValidationError as exc:
            # Report which setting is wrong, never its value: it can be a secret.
            problems = "; ".join(
                f"{'.'.join(str(part) for part in error['loc']) or 'settings'}: {error['msg']}"
                for error in exc.errors(include_input=False, include_url=False)
            )
            raise ValueError(f"Invalid alert delivery settings ({problems})") from None

    @property
    def channels(self) -> list[Channel]:
        found: list[Channel] = []
        if self.webhook_url is not None:
            found.append("webhook")
        if self.smtp_host is not None:
            found.append("email")
        return found


class AlertItem(Model):
    """One alert plus the budget facts a reader needs; names are already resolved."""

    alert: BudgetAlert
    budget_name: str
    limit_usd: Decimal


class AlertMessage(Model):
    subject: str
    text: str
    alerts: list[dict[str, object]] = Field(default_factory=list)


class DeliveryResult(Model):
    channel: Channel
    ok: bool
    detail: str


def clean(value: str, limit: int = MAX_NAME) -> str:
    """A single plain line: no control characters, bounded length."""
    flat = CONTROL.sub(" ", value).strip()
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


CHAT_MARKUP = re.compile(r"[*`~]")


def chat_safe(value: str) -> str:
    """A name made harmless to read in a chat or mail: one plain line that cannot ping a
    channel (@), hide a link behind a label ([text](url)) or restyle the message.

    Names come from other people (anyone who can create an application chooses its name)."""
    flat = clean(value)
    flat = flat.replace("@", "@\u200b").replace("[", "(").replace("]", ")")
    return CHAT_MARKUP.sub("", flat)


def money(value: Decimal | None) -> str:
    if value is None:
        return "unavailable"
    return f"${value:,.2f}" if abs(value) >= 1 else f"${value:,.4f}"


def describe_drivers(drivers: list[Driver], *, include_users: bool) -> list[str]:
    labels = {"resource": "Top resources", "application": "Top applications", "user": "Top users"}
    lines = []
    for dimension in ("resource", "application", "user"):
        chosen = [item for item in drivers if item.dimension == dimension]
        if not chosen or (dimension == "user" and not include_users):
            continue
        parts = [
            f"{chat_safe(item.name or item.id or 'Not attributed')} "
            f"{money(item.amount_usd)} ({item.share_percent}%)"
            for item in chosen
        ]
        lines.append(f"{labels[dimension]}: " + "; ".join(parts))
    return lines


def headline(name: str, alerts: list[BudgetAlert]) -> str:
    """One sentence per budget. Being over the limit already says the rest."""
    kinds = {alert.kind for alert in alerts}
    if "over_budget" in kinds:
        return f"{name} {KIND_LABELS['over_budget']}."
    phrases = [KIND_LABELS[kind] for kind in ("threshold", "projected_overrun") if kind in kinds]
    return f"{name} {' and '.join(phrases)}."


def build_message(items: list[AlertItem], *, link: str, include_users: bool) -> AlertMessage:
    """One block per budget, however many conditions it hit, with its drivers listed once."""
    if not items:
        raise ValueError("No alerts to send")
    grouped: dict[str, list[AlertItem]] = {}
    for item in items:
        grouped.setdefault(item.alert.budget_id, []).append(item)
    lines: list[str] = []
    payload: list[dict[str, object]] = []
    for group in grouped.values():
        first = group[0]
        alerts = [item.alert for item in group]
        name = chat_safe(first.budget_name)
        known = next((a.observed_usd for a in alerts if a.observed_usd is not None), None)
        lines.append(headline(name, alerts))
        lines.append(
            f"Known spend {money(known)} of {money(first.limit_usd)}."
            if known is not None
            else f"Limit {money(first.limit_usd)}."
        )
        kinds = {alert.kind for alert in alerts}
        for alert in alerts:
            if alert.kind == "projected_overrun" and "over_budget" not in kinds:
                lines.append(alert.message)
            elif alert.kind == "threshold" and "over_budget" not in kinds:
                lines.append(alert.message)
        drivers = next((a.drivers for a in alerts if a.drivers), [])
        lines += describe_drivers(drivers, include_users=include_users)
        lines.append("")
        for item in group:
            alert = item.alert
            payload.append(
                {
                    "budget_id": alert.budget_id,
                    "budget_name": clean(first.budget_name),
                    "kind": alert.kind,
                    "known_usd": str(alert.observed_usd)
                    if alert.observed_usd is not None
                    else None,
                    "limit_usd": str(item.limit_usd),
                    "projected_usd": str(alert.projected_usd)
                    if alert.projected_usd is not None
                    else None,
                    "runs_out_on": alert.runs_out_on.isoformat() if alert.runs_out_on else None,
                    "message": alert.message,
                    "drivers": [
                        {
                            "dimension": driver.dimension,
                            "name": clean(driver.name or driver.id or "Not attributed"),
                            "amount_usd": str(driver.amount_usd),
                            "share_percent": str(driver.share_percent),
                        }
                        for driver in alert.drivers
                        if include_users or driver.dimension != "user"
                    ],
                }
            )
    lines.append(f"Open the cost center: {link}")
    lines.append(
        "Amounts are known costs from SEMOSS usage records, not a provider invoice, "
        "and an alert does not stop spending."
    )
    count = len(grouped)
    return AlertMessage(
        subject=f"SEMOSS cost: {count} budget{'s' if count != 1 else ''} "
        f"{'need' if count != 1 else 'needs'} attention",
        text="\n".join(lines),
        alerts=payload,
    )


def probe_message(link: str) -> AlertMessage:
    return AlertMessage(
        subject="SEMOSS cost: test message",
        text="This is a test of SEMOSS cost alert delivery. No budget is involved.\n"
        f"Open the cost center: {link}",
    )


def escape_chat(text: str) -> str:
    """Chat webhooks treat & < > as markup; names come from other people."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


class SmtpConnection(Protocol):
    def __enter__(self) -> Self: ...
    def __exit__(self, *args: object) -> None: ...
    def starttls(self, *, context: ssl.SSLContext) -> object: ...
    def login(self, user: str, password: str) -> object: ...
    def send_message(self, message: EmailMessage) -> object: ...
    def close(self) -> None: ...


SmtpConnect = Callable[[AlertSettings], SmtpConnection]


def connect_smtp(settings: AlertSettings) -> SmtpConnection:
    assert settings.smtp_host is not None
    if settings.smtp_security == "ssl":
        return smtplib.SMTP_SSL(  # type: ignore[return-value]
            settings.smtp_host,
            settings.smtp_port,
            timeout=TIMEOUT_SECONDS,
            context=ssl.create_default_context(),
        )
    return smtplib.SMTP(  # type: ignore[return-value]
        settings.smtp_host, settings.smtp_port, timeout=TIMEOUT_SECONDS
    )


class AlertNotifier:
    def __init__(
        self,
        settings: AlertSettings,
        *,
        transport: httpx.BaseTransport | None = None,
        smtp: SmtpConnect = connect_smtp,
        deadline: float | None = None,
    ) -> None:
        self.settings = settings
        self._transport = transport
        self._smtp = smtp
        self._deadline = DEADLINE_SECONDS if deadline is None else deadline

    @property
    def channels(self) -> list[Channel]:
        return self.settings.channels

    def destinations(self) -> dict[Channel, str]:
        """Where messages go, without anything secret: a host name and a recipient count."""
        found: dict[Channel, str] = {}
        if self.settings.webhook_url is not None:
            found["webhook"] = urlsplit(self.settings.webhook_url.get_secret_value()).hostname or ""
        if self.settings.smtp_host is not None:
            count = len(self.settings.mail_to)
            found["email"] = (
                f"{self.settings.smtp_host} ({count} recipient{'s' if count != 1 else ''})"
            )
        return found

    def send(self, channel: Channel, message: AlertMessage) -> DeliveryResult:
        """Send to one channel, giving up on the whole attempt after the deadline.

        The work runs in its own thread so the caller is released on time; when the deadline
        passes the connection is closed, which also unblocks and ends that thread."""
        abort: list[Callable[[], object]] = []
        outcome: list[DeliveryResult | Exception] = []

        def attempt() -> None:
            try:
                outcome.append(
                    self._webhook(message, abort)
                    if channel == "webhook"
                    else self._email(message, abort)
                )
            except Exception as exc:
                outcome.append(exc)

        worker = threading.Thread(target=attempt, daemon=True)
        worker.start()
        worker.join(self._deadline)
        if worker.is_alive():
            for close in abort:
                with contextlib.suppress(Exception):  # best effort; the attempt is abandoned
                    close()
            return DeliveryResult(channel=channel, ok=False, detail="Failed (TimeoutError)")
        result = outcome[0]
        if isinstance(result, Exception):
            # The exception text can include a URL or host; the class name is enough.
            return DeliveryResult(
                channel=channel, ok=False, detail=f"Failed ({type(result).__name__})"
            )
        return result

    def _webhook(self, message: AlertMessage, abort: list[Callable[[], object]]) -> DeliveryResult:
        assert self.settings.webhook_url is not None
        body: dict[str, object] = {"text": escape_chat(message.text)}
        if message.alerts:
            body["alerts"] = message.alerts
        with httpx.Client(
            transport=self._transport, timeout=TIMEOUT_SECONDS, follow_redirects=False
        ) as client:
            abort.append(client.close)
            response = client.post(self.settings.webhook_url.get_secret_value(), json=body)
        ok = 200 <= response.status_code < 300
        return DeliveryResult(
            channel="webhook",
            ok=ok,
            detail=f"HTTP {response.status_code}"
            if ok
            else f"Rejected (HTTP {response.status_code})",
        )

    def _email(self, message: AlertMessage, abort: list[Callable[[], object]]) -> DeliveryResult:
        settings = self.settings
        assert settings.mail_from is not None
        mail = EmailMessage()
        mail["Subject"] = clean(message.subject, 200)
        mail["From"] = settings.mail_from
        mail["To"] = ", ".join(settings.mail_to)
        mail.set_content(message.text)
        with self._smtp(settings) as smtp:
            abort.append(smtp.close)
            if settings.smtp_security == "starttls":
                smtp.starttls(context=ssl.create_default_context())
            if settings.smtp_user is not None and settings.smtp_password is not None:
                smtp.login(settings.smtp_user, settings.smtp_password.get_secret_value())
            smtp.send_message(mail)
        return DeliveryResult(channel="email", ok=True, detail="Sent")


def delivery_key(alert: BudgetAlert, window: str) -> str:
    """Stable across edits to unrelated controls, so one condition is announced once."""
    return f"{alert.budget_id}|{window}|{alert.kind}"


def due(alerts: list[BudgetAlert]) -> list[BudgetAlert]:
    return [
        alert
        for alert in alerts
        if alert.kind in NOTIFY_KINDS and not alert.acknowledged and not alert.resolved
    ]


__all__ = [
    "NOTIFY_KINDS",
    "AlertItem",
    "AlertMessage",
    "AlertNotifier",
    "AlertSettings",
    "DeliveryResult",
    "build_message",
    "delivery_key",
    "due",
    "probe_message",
]
