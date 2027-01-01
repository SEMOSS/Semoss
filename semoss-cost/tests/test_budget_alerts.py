import json
import os
import smtplib
import threading
import time
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from test_cost_controls import START, USER, WINDOW, controls, event, rate
from test_platform_api import NOW, ORIGIN, FakeSemoss, login, named_usage_upstream

from semoss_cost import alert_delivery
from semoss_cost.alert_delivery import (
    AlertItem,
    AlertNotifier,
    AlertSettings,
    build_message,
    clean,
    connect_smtp,
    delivery_key,
    due,
    money,
    probe_message,
)
from semoss_cost.budgets import (
    MIN_PACE_SECONDS,
    BudgetAlert,
    Driver,
    evaluate_budgets,
    observe_budget,
    run_out_sentence,
    top_drivers,
)
from semoss_cost.costing import Budget, CostedEvent, price_event
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.workspace import summarize_budget

SECRET_PATH = "T0000/B0000/very-secret-token"
HOOK = f"https://chat.example.com/hooks/{SECRET_PATH}"


def budget(amount: str = "10", **changes: object) -> Budget:
    return Budget.model_validate(
        dict(
            id="b1",
            name="December",
            scope={"kind": "deployment"},
            window=WINDOW,
            amount_usd=amount,
            basis="usage_estimate",
        )
        | changes
    )


def priced(
    count: int, price: str = "0.5", *, days: float = 0.0, **changes: object
) -> list[CostedEvent]:
    settings = controls(rates=[rate(price)])
    return [
        price_event(
            event(f"q{index}", occurred_at=START + timedelta(days=days), **changes), settings
        )
        for index in range(count)
    ]


# --- days until the budget runs out ---


def test_run_out_date_comes_from_the_pace_so_far() -> None:
    # $2 in the first 5 days of a 31 day window is 0.4/day, so $10 is reached after 25 days.
    rows = priced(4)
    now = START + timedelta(days=5)
    observation = observe_budget(budget(), rows, [], now=now)
    assert observation.exhausts_at == START + timedelta(days=25)
    progress = summarize_budget(budget(), rows, [], now=now)
    assert progress.pace == "will_run_out"
    assert progress.runs_out_on == date(2026, 12, 26) and progress.days_early == 6
    assert progress.projected_usd == Decimal("12.400000")
    alert = {
        item.kind: item
        for item in evaluate_budgets(controls(budgets=[budget()]), rows, [], now=now)
    }
    assert alert["projected_overrun"].runs_out_on == date(2026, 12, 26)
    assert "2026-12-26" in alert["projected_overrun"].message
    assert "6 days before the window ends" in alert["projected_overrun"].message


def test_a_pace_needs_a_day_of_data_and_complete_prices() -> None:
    rows = priced(4)
    early = START + timedelta(seconds=MIN_PACE_SECONDS - 1)
    observation = observe_budget(budget(), rows, [], now=early)
    assert observation.actual == Decimal("2.0") and observation.projection is None
    assert observation.exhausts_at is None
    assert summarize_budget(budget(), rows, [], now=early).pace == "unknown"
    unpriced = rows + [price_event(event("x", resource_id="unpriced"), controls())]
    later = START + timedelta(days=5)
    assert summarize_budget(budget(), unpriced, [], now=later).pace == "unknown"
    assert observe_budget(budget(), unpriced, [], now=later).exhausts_at is None


def test_on_pace_over_budget_and_ended_windows_have_no_run_out_date() -> None:
    rows = priced(1)
    now = START + timedelta(days=5)
    on_pace = summarize_budget(budget(), rows, [], now=now)
    assert on_pace.pace == "on_pace" and on_pace.runs_out_on is None
    over = summarize_budget(budget("1"), priced(3), [], now=now)
    assert over.pace == "over_budget" and over.runs_out_on is None and over.days_early is None
    after = START + timedelta(days=40)
    ended = observe_budget(budget(), priced(4), [], now=after)
    assert ended.exhausts_at is None


def test_run_out_sentence_handles_the_last_day() -> None:
    end = date(2027, 1, 1)
    assert "1 day before" in run_out_sentence(datetime(2026, 12, 31, tzinfo=UTC), end)
    assert "on the last day of the window" in run_out_sentence(
        datetime(2026, 12, 31, 12, tzinfo=UTC), end
    )


def test_over_budget_alert_is_separate_from_the_threshold_unless_they_are_the_same() -> None:
    rows = priced(3)
    now = START + timedelta(days=5)
    kinds = [a.kind for a in evaluate_budgets(controls(budgets=[budget("1")]), rows, [], now=now)]
    assert "threshold" in kinds and "over_budget" in kinds
    full = budget("1", threshold_percent="100")
    kinds = [a.kind for a in evaluate_budgets(controls(budgets=[full]), rows, [], now=now)]
    assert "threshold" in kinds and "over_budget" not in kinds


# --- top drivers ---


def mixed() -> list[CostedEvent]:
    settings = controls(rates=[rate("1"), rate("3", resource_id="db-2")])
    rows = [
        price_event(event("a", user_id="alice", application_id="app-1"), settings),
        price_event(event("b", user_id="bob", application_id="app-1"), settings),
        price_event(
            event("c", user_id="bob", application_id="app-2", resource_id="db-2"), settings
        ),
        price_event(event("d", user_id="bob", application_id=None, resource_id="db-2"), settings),
        price_event(event("e", resource_id="unpriced"), settings),
    ]
    return rows


def test_top_drivers_rank_known_spend_and_leave_out_unpriced_calls() -> None:
    drivers = top_drivers(budget(), mixed(), now=START + timedelta(days=1))
    by = {d: [x for x in drivers if x.dimension == d] for d in ("resource", "application", "user")}
    # db-2 is $6 of $8 known spend; the unpriced call is neither counted nor treated as zero.
    assert [(x.id, x.amount_usd, x.share_percent) for x in by["resource"]] == [
        ("db-2", Decimal("6"), Decimal("75.0")),
        ("db-1", Decimal("2"), Decimal("25.0")),
    ]
    # Ties sort by ID, with the unattributed call first.
    assert [(x.id, x.share_percent) for x in by["application"]] == [
        (None, Decimal("37.5")),
        ("app-2", Decimal("37.5")),
        ("app-1", Decimal("25.0")),
    ]
    assert [x.name for x in by["user"]] == ["bob (NATIVE)", "alice (NATIVE)"]


def test_drivers_never_repeat_the_dimension_the_scope_already_fixes() -> None:
    now = START + timedelta(days=1)
    personal = budget(scope=USER.model_dump())
    assert {d.dimension for d in top_drivers(personal, mixed(), now=now)} == {
        "resource",
        "application",
    }
    app = budget(scope={"kind": "application", "id": "app-1"})
    assert {d.dimension for d in top_drivers(app, mixed(), now=now)} == {"resource", "user"}
    resource = budget(scope={"kind": "resource", "id": "db-2"})
    assert {d.dimension for d in top_drivers(resource, mixed(), now=now)} == {
        "application",
        "user",
    }


def test_drivers_are_limited_and_absent_without_known_costs_or_for_pools() -> None:
    settings = controls(rates=[rate("1", resource_id=f"db-{n}") for n in range(5)])
    rows = [price_event(event(f"e{n}", resource_id=f"db-{n}"), settings) for n in range(5)]
    resources = [
        d
        for d in top_drivers(budget(), rows, now=START + timedelta(days=1))
        if d.dimension == "resource"
    ]
    assert len(resources) == 3
    assert top_drivers(budget(), [], now=START + timedelta(days=1)) == []
    pool = budget(basis="allocated_infrastructure")
    assert top_drivers(pool, rows, now=START + timedelta(days=1)) == []
    zero = [price_event(event("z"), controls(rates=[rate("0")]))]
    assert top_drivers(budget(), zero, now=START + timedelta(days=1)) == []


def test_alerts_carry_drivers_except_when_there_is_no_data() -> None:
    now = START + timedelta(days=5)
    alerts = evaluate_budgets(controls(budgets=[budget("1")]), mixed(), [], now=now)
    assert all(a.drivers for a in alerts if a.kind in ("threshold", "over_budget"))
    empty = evaluate_budgets(controls(budgets=[budget()]), [], [], now=now)
    assert [a.kind for a in empty] == ["insufficient_data"] and empty[0].drivers == []


# --- settings ---


def test_settings_accept_only_safe_destinations() -> None:
    assert AlertSettings(webhook_url=HOOK).channels == ["webhook"]
    assert AlertSettings(webhook_url="http://127.0.0.1:9/hook").channels == ["webhook"]
    assert AlertSettings().channels == []
    for bad in (
        "http://chat.example.com/hook",
        "https://user:pw@chat.example.com/hook",
        "ftp://chat.example.com/hook",
        "not a url",
        "https:///nohost",
    ):
        with pytest.raises(ValidationError):
            AlertSettings(webhook_url=bad)
    mail = dict(
        smtp_host="smtp.example.com", mail_from="cost@example.com", mail_to=["a@example.com"]
    )
    assert AlertSettings(**mail).channels == ["email"]
    assert AlertSettings(**mail, webhook_url=HOOK).channels == ["webhook", "email"]
    bad_mail: list[dict[str, Any]] = [
        {**mail, "mail_to": []},
        {**mail, "mail_from": None},
        {**mail, "mail_to": ["a@example.com\nBcc: x@example.com"]},
        {**mail, "mail_to": ["Name <a@example.com>"]},
        {**mail, "smtp_security": "none"},
        {**mail, "smtp_user": "u"},
        {**mail, "smtp_host": "bad host"},
        {"mail_to": ["a@example.com"]},
        {**mail, "mail_to": [f"u{n}@example.com" for n in range(21)]},
    ]
    for settings in bad_mail:
        with pytest.raises(ValidationError):
            AlertSettings(**settings)
    local = AlertSettings(**{**mail, "smtp_host": "127.0.0.1", "smtp_security": "none"})
    assert local.channels == ["email"]


def test_settings_from_env_never_echo_a_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("SEMOSS_COST_ALERT_"):
            monkeypatch.delenv(name)
    assert AlertSettings.from_env().channels == []
    monkeypatch.setenv("SEMOSS_COST_ALERT_WEBHOOK_URL", HOOK)
    monkeypatch.setenv("SEMOSS_COST_ALERT_SMTP_HOST", "smtp.example.com")
    monkeypatch.setenv("SEMOSS_COST_ALERT_SMTP_PORT", "2525")
    monkeypatch.setenv("SEMOSS_COST_ALERT_SMTP_SECURITY", "SSL")
    monkeypatch.setenv("SEMOSS_COST_ALERT_SMTP_USER", "u")
    monkeypatch.setenv("SEMOSS_COST_ALERT_SMTP_PASSWORD", "hunter2-secret")
    monkeypatch.setenv("SEMOSS_COST_ALERT_MAIL_FROM", "cost@example.com")
    monkeypatch.setenv("SEMOSS_COST_ALERT_MAIL_TO", "a@example.com, b@example.com,")
    monkeypatch.setenv("SEMOSS_COST_ALERT_INCLUDE_USERS", "TRUE")
    settings = AlertSettings.from_env()
    assert settings.smtp_port == 2525 and settings.smtp_security == "ssl"
    assert settings.mail_to == ["a@example.com", "b@example.com"] and settings.include_users
    assert "hunter2-secret" not in repr(settings) and SECRET_PATH not in repr(settings)
    monkeypatch.setenv(
        "SEMOSS_COST_ALERT_WEBHOOK_URL", "http://insecure.example.com/" + SECRET_PATH
    )
    with pytest.raises(ValueError) as failure:
        AlertSettings.from_env()
    assert "Alert webhook must be" in str(failure.value)
    assert SECRET_PATH not in str(failure.value)
    monkeypatch.setenv("SEMOSS_COST_ALERT_WEBHOOK_URL", HOOK)
    monkeypatch.setenv("SEMOSS_COST_ALERT_INCLUDE_USERS", "maybe")
    with pytest.raises(ValueError, match="INCLUDE_USERS"):
        AlertSettings.from_env()


# --- message content ---


def one_alert(**changes: object) -> BudgetAlert:
    now = START + timedelta(days=5)
    alerts = evaluate_budgets(controls(budgets=[budget("1")]), mixed(), [], now=now)
    alert = next(a for a in alerts if a.kind == "over_budget")
    return alert.model_copy(update=changes)


def test_messages_leave_out_user_names_unless_the_deployer_opts_in() -> None:
    items = [
        AlertItem(alert=one_alert(), budget_name="Support bot\nDecember", limit_usd=Decimal("1"))
    ]
    quiet = build_message(items, link="https://cost.example.com/admin", include_users=False)
    assert "bob" not in quiet.text and "alice" not in quiet.text
    assert "Top resources:" in quiet.text and "Top applications:" in quiet.text
    assert "Support bot December is over its limit." in quiet.text
    assert quiet.subject == "SEMOSS cost: 1 budget needs attention"
    assert all(d["dimension"] != "user" for d in quiet.alerts[0]["drivers"])  # type: ignore[attr-defined,union-attr]
    loud = build_message(items, link="https://cost.example.com/admin", include_users=True)
    assert "Top users: bob (NATIVE)" in loud.text
    assert "not a provider invoice" in loud.text and "does not stop spending" in loud.text
    with pytest.raises(ValueError):
        build_message([], link="x", include_users=False)


def test_one_budget_is_one_block_and_over_limit_hides_the_milder_conditions() -> None:
    base = one_alert()
    threshold = base.model_copy(update={"kind": "threshold", "message": "Reached 80% threshold."})
    pace = base.model_copy(
        update={"kind": "projected_overrun", "message": "Runs out soon.", "drivers": []}
    )
    link = "https://cost.example.com/admin"
    mild = [AlertItem(alert=a, budget_name="B", limit_usd=Decimal("10")) for a in (threshold, pace)]
    message = build_message(mild, link=link, include_users=False)
    assert "B reached its alert threshold and is on pace to run out." in message.text
    assert message.text.count("Top resources") == 1 and len(message.alerts) == 2
    both = [AlertItem(alert=a, budget_name="B", limit_usd=Decimal("10")) for a in (base, pace)]
    over = build_message(both, link=link, include_users=False)
    assert "B is over its limit." in over.text and "Runs out soon." not in over.text
    other = base.model_copy(update={"budget_id": "b2"})
    two = [
        AlertItem(alert=a, budget_name=n, limit_usd=Decimal("1"))
        for a, n in ((base, "B"), (other, "C"))
    ]
    assert build_message(two, link=link, include_users=False).subject == (
        "SEMOSS cost: 2 budgets need attention"
    )


def test_message_text_is_one_clean_line_per_name_and_money_is_readable() -> None:
    assert clean("a\x00b\nc\td") == "a b c d" and len(clean("x" * 500)) == 80
    assert money(Decimal("0.014454")) == "$0.0145" and money(Decimal("1234.5")) == "$1,234.50"
    assert money(None) == "unavailable"


def test_due_alerts_exclude_noise_resolved_and_acknowledged() -> None:
    base = one_alert()
    quiet = [
        base.model_copy(update={"kind": "missing_price"}),
        base.model_copy(update={"kind": "insufficient_data"}),
        base.model_copy(update={"acknowledged": True}),
        base.model_copy(update={"resolved": True}),
    ]
    assert due([*quiet, base]) == [base]
    one = delivery_key(base, "w")
    assert one == delivery_key(base.model_copy(update={"controls_version": 9}), "w")
    assert one != delivery_key(base.model_copy(update={"kind": "threshold"}), "w")


# --- delivery channels ---


class Hook:
    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return httpx.Response(self.status, headers={"Location": "https://elsewhere.example/"})

    @property
    def bodies(self) -> list[dict[str, Any]]:
        return [json.loads(item.content) for item in self.requests]


def test_webhook_posts_escaped_text_and_structured_alerts_without_following_redirects() -> None:
    hook = Hook()
    notifier = AlertNotifier(AlertSettings(webhook_url=HOOK), transport=httpx.MockTransport(hook))
    items = [AlertItem(alert=one_alert(), budget_name="<!channel> R&D", limit_usd=Decimal("1"))]
    message = build_message(items, link="https://cost.example.com/admin", include_users=False)
    result = notifier.send("webhook", message)
    assert result.ok and result.detail == "HTTP 200"
    body = hook.bodies[0]
    assert "&lt;!channel&gt; R&amp;D" in body["text"] and "<!channel>" not in body["text"]
    assert body["alerts"][0]["budget_name"] == "<!channel> R&D"
    assert notifier.destinations() == {"webhook": "chat.example.com"}
    redirected = AlertNotifier(
        AlertSettings(webhook_url=HOOK), transport=httpx.MockTransport(Hook(302))
    ).send("webhook", message)
    assert not redirected.ok and redirected.detail == "Rejected (HTTP 302)"
    assert len(hook.requests) == 1


def test_failures_report_the_class_not_the_url() -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"cannot reach {request.url}")

    failed = AlertNotifier(
        AlertSettings(webhook_url=HOOK), transport=httpx.MockTransport(refuse)
    ).send(
        "webhook",
        build_message(
            [AlertItem(alert=one_alert(), budget_name="B", limit_usd=Decimal("1"))],
            link="x",
            include_users=False,
        ),
    )
    assert not failed.ok and failed.detail == "Failed (ConnectError)"
    assert SECRET_PATH not in failed.detail


class FakeSmtp:
    sent: list["FakeSmtp"] = []

    def __init__(self, settings: AlertSettings, fail: bool = False) -> None:
        self.settings = settings
        self.calls: list[str] = []
        self.message: Any = None
        self.fail = fail

    def __enter__(self) -> "FakeSmtp":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def starttls(self, *, context: object) -> None:
        self.calls.append("starttls")

    def login(self, user: str, password: str) -> None:
        self.calls.append(f"login:{user}:{password}")

    def send_message(self, message: Any) -> None:
        if self.fail:
            raise OSError("smtp down at smtp.example.com")
        self.calls.append("send")
        self.message = message

    def close(self) -> None:
        self.calls.append("close")


def email_settings(**changes: object) -> AlertSettings:
    return AlertSettings.model_validate(
        {
            "smtp_host": "smtp.example.com",
            "mail_from": "cost@example.com",
            "mail_to": ["a@example.com", "b@example.com"],
            "smtp_user": "u",
            "smtp_password": "pw",
        }
        | changes
    )


def test_email_uses_starttls_login_and_a_plain_text_body() -> None:
    made: list[FakeSmtp] = []

    def connect(settings: AlertSettings) -> FakeSmtp:
        made.append(FakeSmtp(settings))
        return made[-1]

    notifier = AlertNotifier(email_settings(), smtp=connect)  # type: ignore[arg-type]
    message = build_message(
        [AlertItem(alert=one_alert(), budget_name="B", limit_usd=Decimal("1"))],
        link="https://cost.example.com/admin",
        include_users=False,
    )
    result = notifier.send("email", message)
    assert result.ok and result.detail == "Sent"
    assert made[0].calls == ["starttls", "login:u:pw", "send"]
    sent = made[0].message
    assert sent["To"] == "a@example.com, b@example.com" and sent["From"] == "cost@example.com"
    assert sent["Subject"] == "SEMOSS cost: 1 budget needs attention"
    assert "Open the cost center" in sent.get_content()
    assert notifier.destinations() == {"email": "smtp.example.com (2 recipients)"}
    no_tls = AlertNotifier(
        email_settings(smtp_security="ssl", smtp_user=None, smtp_password=None), smtp=connect
    )  # type: ignore[arg-type]
    assert no_tls.send("email", message).ok and made[1].calls == ["send"]


def test_real_smtp_connections_are_timed_out_and_verify_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    def record(kind: str) -> Any:
        def make(*args: Any, **kwargs: Any) -> str:
            seen.append((kind, args, kwargs))
            return kind

        return make

    monkeypatch.setattr(smtplib, "SMTP", record("plain"))
    monkeypatch.setattr(smtplib, "SMTP_SSL", record("ssl"))
    assert connect_smtp(email_settings(smtp_port=587)) == "plain"  # type: ignore[comparison-overlap]
    assert connect_smtp(email_settings(smtp_security="ssl", smtp_port=465)) == "ssl"  # type: ignore[comparison-overlap]
    assert seen[0] == ("plain", ("smtp.example.com", 587), {"timeout": 10.0})
    assert seen[1][0] == "ssl" and seen[1][2]["timeout"] == 10.0
    assert seen[1][2]["context"].verify_mode.name == "CERT_REQUIRED"


def test_email_failure_is_reported_without_the_host_or_password() -> None:
    notifier = AlertNotifier(
        email_settings(),
        smtp=lambda s: FakeSmtp(s, fail=True),  # type: ignore[arg-type,return-value]
    )
    result = notifier.send(
        "email",
        build_message(
            [AlertItem(alert=one_alert(), budget_name="B", limit_usd=Decimal("1"))],
            link="x",
            include_users=False,
        ),
    )
    assert not result.ok and result.detail == "Failed (OSError)"


# --- end to end through the app ---


def alert_app(
    path: Path,
    upstream: FakeSemoss,
    hook: Hook | None,
    smtp: Any = None,
    **settings: object,
) -> Any:
    options: dict[str, Any] = {"include_users": False} | settings
    if hook is not None:
        options["webhook_url"] = HOOK
    if smtp is not None:
        options |= {
            "smtp_host": "smtp.example.com",
            "mail_from": "cost@example.com",
            "mail_to": ["a@example.com"],
        }
    return create_platform_app(
        enabled=True,
        database_path=path,
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(upstream),
        now=lambda: NOW,
        spawn=lambda job: job(),
        alert_settings=AlertSettings(**options),
        alert_transport=httpx.MockTransport(hook) if hook is not None else None,
        **({"alert_smtp": smtp} if smtp is not None else {}),
    )


def two_budgets() -> dict[str, Any]:
    return controls(
        budgets=[
            budget("0.0015", id="tight", name="Tight", basis="semoss_recorded_model_cost"),
            budget("0.01", id="pace", name="Paced", basis="semoss_recorded_model_cost"),
        ]
    ).definition.model_dump(mode="json")


def sync_all(client: TestClient, auth: dict[str, str]) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    for kind in ("model", "database"):
        response = client.post(f"/platform/sync/{kind}", json={"window": window}, headers=auth)
        assert response.status_code == 200


def test_a_sync_announces_new_alerts_once_and_names_the_drivers(tmp_path: Path) -> None:
    upstream = named_usage_upstream()
    hook = Hook()
    with TestClient(alert_app(tmp_path / "a.db", upstream, hook), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        assert client.put("/platform/controls", json=two_budgets(), headers=auth).status_code == 200
        assert hook.requests == []
        sync_all(client, auth)
        assert len(hook.requests) == 1
        text = hook.bodies[0]["text"]
        assert "Tight is over its limit." in text and "Paced is on pace to run out" in text
        # An over-limit budget is one block, not one per condition.
        assert text.count("Tight") == 1 and text.count("Top resources") == 2
        assert "Top resources: Demo model $0.0020 (100.0%)" in text
        assert "First app" in text and "Second app" in text
        assert "bob" not in text and "alice" not in text
        runs_out = {a["budget_name"]: a["runs_out_on"] for a in hook.bodies[0]["alerts"]}
        assert runs_out["Paced"] == "2026-12-11"
        # Another sync with the same conditions says nothing new.
        sync_all(client, auth)
        assert client.post("/platform/budgets/evaluate", headers=auth).status_code == 200
        assert len(hook.requests) == 1
        # The secret path never appears in anything the API returns.
        status = client.get("/platform/alerts/delivery")
        assert status.status_code == 200
        assert SECRET_PATH not in status.text and "hooks" not in status.text
        body = status.json()
        assert body["channels"] == [
            {
                "channel": "webhook",
                "destination": "chat.example.com",
                "last": {**body["channels"][0]["last"], "ok": True, "detail": "HTTP 200"},
            }
        ]
        assert body["includes_users"] is False
        assert "over_budget" in body["sends"]


def test_a_failed_send_is_retried_and_then_stays_quiet(tmp_path: Path) -> None:
    upstream = named_usage_upstream()
    hook = Hook(500)
    with TestClient(alert_app(tmp_path / "b.db", upstream, hook), base_url=ORIGIN) as client:
        auth = login(client, "alice")
        client.put("/platform/controls", json=two_budgets(), headers=auth)
        sync_all(client, auth)
        # The model sync and the query sync each looked, and each retried the failed message.
        assert len(hook.requests) == 2
        failed = client.get("/platform/alerts/delivery").json()["channels"][0]["last"]
        assert failed["ok"] is False and failed["detail"] == "Rejected (HTTP 500)"
        hook.status = 204
        assert client.post("/platform/budgets/evaluate", headers=auth).status_code == 200
        assert len(hook.requests) == 3
        sent = client.get("/platform/alerts/delivery").json()["channels"][0]["last"]
        assert sent["ok"] is True
        client.post("/platform/budgets/evaluate", headers=auth)
        sync_all(client, auth)
        assert len(hook.requests) == 3


def test_alerts_listed_in_the_app_show_names_and_never_user_drivers_to_a_user(
    tmp_path: Path,
) -> None:
    upstream = named_usage_upstream()
    definition = controls(
        budgets=[
            budget(
                "0.0001",
                id="bobs",
                name="Bob personal",
                scope={"kind": "user", "id": "bob", "login_type": "NATIVE"},
                basis="semoss_recorded_model_cost",
            ),
            budget("0.0001", id="all", name="Everyone", basis="semoss_recorded_model_cost"),
        ]
    ).definition.model_dump(mode="json")
    upstream.grants[("app-one", "bob", "NATIVE")] = "READ_ONLY"
    with TestClient(alert_app(tmp_path / "c.db", upstream, None), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        client.put("/platform/controls", json=definition, headers=admin)
        sync_all(client, admin)
        assert client.post("/platform/budgets/evaluate", headers=admin).status_code == 200
        everyone = client.get("/platform/alerts?scope=shared").json()
        names = {
            (d["dimension"], d["name"])
            for a in everyone
            if a["budget_id"] == "all"
            for d in a["drivers"]
        }
        assert ("resource", "Demo model") in names and ("application", "First app") in names
        assert ("application", "Second app") in names and ("user", "bob (NATIVE)") in names
        reader = login(client, "bob")
        mine = client.get("/platform/alerts", headers=reader).json()
        assert {a["budget_id"] for a in mine} == {"bobs"}
        drivers = [d for a in mine for d in a["drivers"]]
        assert drivers and all(d["dimension"] != "user" for d in drivers)
        # An application the user cannot open is not named for them.
        assert "Second app" not in str(mine)
        workspace = client.post(
            "/platform/workspace",
            json={"window": {"start": "2026-12-01", "end": "2026-12-02"}},
            headers=reader,
        ).json()
        card = workspace["budgets"][0]
        assert card["pace"] == "over_budget" and card["id"] == "bobs"
        assert {d["name"] for d in card["drivers"]} >= {"Demo model", "First app"}
        assert "Second app" not in str(card)


def test_the_test_message_reaches_every_channel_and_is_admin_only(tmp_path: Path) -> None:
    upstream = named_usage_upstream()
    hook = Hook()
    made: list[FakeSmtp] = []

    def connect(settings: AlertSettings) -> FakeSmtp:
        made.append(FakeSmtp(settings))
        return made[-1]

    app = alert_app(tmp_path / "d.db", upstream, hook, smtp=connect)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        results = client.post("/platform/alerts/delivery/test", headers=admin).json()["results"]
        assert [(r["channel"], r["ok"]) for r in results] == [("webhook", True), ("email", True)]
        assert "test of SEMOSS cost alert delivery" in hook.bodies[0]["text"]
        assert "alerts" not in hook.bodies[0] and made[0].calls[-1] == "send"
        status = client.get("/platform/alerts/delivery").json()
        assert [c["channel"] for c in status["channels"]] == ["webhook", "email"]
        assert status["channels"][1]["destination"] == "smtp.example.com (1 recipient)"
        reader = login(client, "bob")
        assert client.post("/platform/alerts/delivery/test", headers=reader).status_code == 403
        assert client.get("/platform/alerts/delivery").status_code == 403
        assert len(hook.requests) == 1


def test_without_delivery_configured_nothing_is_sent_and_the_test_is_unavailable(
    tmp_path: Path,
) -> None:
    upstream = named_usage_upstream()
    with TestClient(alert_app(tmp_path / "e.db", upstream, None), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert client.post("/platform/alerts/delivery/test", headers=admin).status_code == 404
        status = client.get("/platform/alerts/delivery").json()
        assert status["channels"] == []
        client.put("/platform/controls", json=two_budgets(), headers=admin)
        sync_all(client, admin)
        # No automatic evaluation happens after a sync when nothing would be sent.
        assert client.get("/platform/alerts?scope=shared").json() == []


# --- hostile names, slow receivers ---

HOSTILE = "@here [click me](https://evil.example/x) *bold* `code` ~gone~ <b>"


def test_names_cannot_ping_a_channel_hide_a_link_or_restyle_the_message() -> None:
    from semoss_cost.alert_delivery import chat_safe

    safe = chat_safe(HOSTILE)
    assert "@here" not in safe and "@\u200bhere" in safe
    assert "[" not in safe and "]" not in safe
    assert "(click me)(https://evil.example/x)" in safe  # no longer a markdown link
    assert not any(mark in safe for mark in "*`~")
    assert chat_safe("snake_case_budget") == "snake_case_budget"
    assert chat_safe("R&D\nQ4") == "R&D Q4"

    drivers = [
        Driver(
            dimension="application",
            id="app-1",
            name=HOSTILE,
            amount_usd=Decimal("2"),
            share_percent=Decimal("100"),
        )
    ]
    alert = one_alert(drivers=drivers)
    hook = Hook()
    notifier = AlertNotifier(AlertSettings(webhook_url=HOOK), transport=httpx.MockTransport(hook))
    message = build_message(
        [AlertItem(alert=alert, budget_name=HOSTILE, limit_usd=Decimal("1"))],
        link="https://cost.example.com/admin",
        include_users=False,
    )
    assert notifier.send("webhook", message).ok
    text = hook.bodies[0]["text"]
    assert "@here" not in text and "[click me]" not in text and "*bold*" not in text
    assert "https://cost.example.com/admin" in text  # our own link stays clickable
    # The machine-readable copy keeps the name as it is (control characters aside).
    assert hook.bodies[0]["alerts"][0]["budget_name"] == HOSTILE


class Slow:
    """A receiver that takes a while, so a test can tell who waited for it."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self.calls = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        time.sleep(self.seconds)
        return httpx.Response(200)


def test_evaluate_answers_before_a_slow_receiver_and_still_delivers(tmp_path: Path) -> None:
    upstream = named_usage_upstream()
    slow = Slow(0.6)
    jobs: list[Any] = []
    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "s.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(upstream),
        now=lambda: NOW,
        spawn=jobs.append,
        alert_settings=AlertSettings(webhook_url=HOOK, include_users=False),
        alert_transport=httpx.MockTransport(slow),
    )
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        assert client.put("/platform/controls", json=two_budgets(), headers=auth).status_code == 200
        sync_all(client, auth)
        jobs.clear()  # the checks queued by the sync stay unrun; nothing has been delivered
        assert slow.calls == 0
        started = time.monotonic()
        response = client.post("/platform/budgets/evaluate", headers=auth)
        assert response.status_code == 200
        assert time.monotonic() - started < 0.4  # did not wait for the receiver
        assert slow.calls == 0 and len(jobs) == 1
        jobs[0]()  # the queued delivery runs in the background and takes its time
        assert slow.calls == 1


def test_the_test_message_tries_every_channel_at_once(tmp_path: Path) -> None:
    upstream = named_usage_upstream()
    slow = Slow(0.5)

    def connect(settings: AlertSettings) -> FakeSmtp:
        time.sleep(0.5)
        return FakeSmtp(settings)

    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "p.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(upstream),
        now=lambda: NOW,
        spawn=lambda job: job(),
        alert_settings=AlertSettings(
            webhook_url=HOOK,
            smtp_host="smtp.example.com",
            mail_from="cost@example.com",
            mail_to=["a@example.com"],
        ),
        alert_transport=httpx.MockTransport(slow),
        alert_smtp=connect,
    )
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        started = time.monotonic()
        results = client.post("/platform/alerts/delivery/test", headers=admin).json()["results"]
        elapsed = time.monotonic() - started
        assert [(r["channel"], r["ok"]) for r in results] == [("webhook", True), ("email", True)]
        assert elapsed < 0.95  # two half-second waits overlapped, not added


class StallingSmtp(FakeSmtp):
    """Answers every step, but each one takes a while: no single step is slow enough to hit a
    per-step timeout, yet together they are."""

    def __init__(self, settings: AlertSettings, step: float) -> None:
        super().__init__(settings)
        self.step = step
        self.closed = threading.Event()

    def starttls(self, *, context: object) -> None:
        time.sleep(self.step)

    def login(self, user: str, password: str) -> None:
        time.sleep(self.step)

    def send_message(self, message: Any) -> None:
        time.sleep(self.step)
        self.calls.append("send")

    def close(self) -> None:
        self.closed.set()


def test_one_channels_whole_attempt_is_bounded_not_each_of_its_steps() -> None:
    settings = email_settings(smtp_user="user", smtp_password="pw")
    stalling = StallingSmtp(settings, 0.3)
    notifier = AlertNotifier(settings, smtp=lambda _: stalling, deadline=0.4)  # type: ignore[arg-type, return-value]
    started = time.monotonic()
    result = notifier.send("email", probe_message("https://cost.example.com/admin"))
    assert time.monotonic() - started < 0.7  # three 0.3 s steps would be 0.9 s
    assert not result.ok and result.detail == "Failed (TimeoutError)"
    assert stalling.closed.wait(2)  # the abandoned connection was closed
    # A server that is quick enough is unaffected.
    quick = StallingSmtp(settings, 0.01)
    fine = AlertNotifier(settings, smtp=lambda _: quick, deadline=0.4)  # type: ignore[arg-type, return-value]
    assert fine.send("email", probe_message("https://cost.example.com/admin")).ok


def test_a_webhook_that_never_answers_is_given_up_on_at_the_deadline() -> None:
    release = threading.Event()

    def hang(request: httpx.Request) -> httpx.Response:
        release.wait(5)
        return httpx.Response(200)

    notifier = AlertNotifier(
        AlertSettings(webhook_url=HOOK), transport=httpx.MockTransport(hang), deadline=0.3
    )
    started = time.monotonic()
    result = notifier.send("webhook", probe_message("https://cost.example.com/admin"))
    assert time.monotonic() - started < 0.8
    assert not result.ok and result.detail == "Failed (TimeoutError)"
    assert HOOK not in result.detail and SECRET_PATH not in result.detail
    release.set()


def test_the_test_message_with_both_channels_hanging_costs_one_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(alert_delivery, "DEADLINE_SECONDS", 0.4)
    release = threading.Event()

    def hang(request: httpx.Request) -> httpx.Response:
        release.wait(5)
        return httpx.Response(200)

    def connect(settings: AlertSettings) -> FakeSmtp:
        return StallingSmtp(settings, 0.3)

    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "h.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(named_usage_upstream()),
        now=lambda: NOW,
        spawn=lambda job: job(),
        alert_settings=AlertSettings(
            webhook_url=HOOK,
            smtp_host="smtp.example.com",
            mail_from="cost@example.com",
            mail_to=["a@example.com"],
            smtp_user="user",
            smtp_password="pw",
        ),
        alert_transport=httpx.MockTransport(hang),
        alert_smtp=connect,
    )
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        started = time.monotonic()
        results = client.post("/platform/alerts/delivery/test", headers=admin).json()["results"]
        assert time.monotonic() - started < 0.9
        assert [(r["channel"], r["ok"], r["detail"]) for r in results] == [
            ("webhook", False, "Failed (TimeoutError)"),
            ("email", False, "Failed (TimeoutError)"),
        ]
        release.set()


def hanging_alert_app(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Any, threading.Event]:
    """An app whose webhook and mail server both stall, and whose background jobs really run
    in the background, as they do when a sync or a budget check announces an alert."""
    monkeypatch.setattr(alert_delivery, "DEADLINE_SECONDS", 0.4)
    release = threading.Event()

    def hang(request: httpx.Request) -> httpx.Response:
        release.wait(5)
        return httpx.Response(200)

    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "hang.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(named_usage_upstream()),
        now=lambda: NOW,
        spawn=lambda job: threading.Thread(target=job, daemon=True).start(),
        alert_settings=AlertSettings(
            webhook_url=HOOK,
            smtp_host="smtp.example.com",
            mail_from="cost@example.com",
            mail_to=["a@example.com"],
            smtp_user="user",
            smtp_password="pw",
        ),
        alert_transport=httpx.MockTransport(hang),
        alert_smtp=lambda settings: StallingSmtp(settings, 0.3),  # type: ignore[arg-type, return-value]
    )
    return app, release


def attempts(client: TestClient, admin: dict[str, str]) -> list[Any]:
    channels = client.get("/platform/alerts/delivery", headers=admin).json()["channels"]
    return [channel["last"] for channel in channels]


def test_the_test_message_does_not_wait_for_a_background_send_stuck_on_a_receiver(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, release = hanging_alert_app(tmp_path, monkeypatch)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        client.put("/platform/controls", json=two_budgets(), headers=admin)
        sync_all(client, admin)  # announces in the background, to receivers that hang
        started = time.monotonic()
        results = client.post("/platform/alerts/delivery/test", headers=admin).json()["results"]
        # One deadline of its own: not the background send's first, then its own.
        assert time.monotonic() - started < 0.7
        assert [(r["channel"], r["detail"]) for r in results] == [
            ("webhook", "Failed (TimeoutError)"),
            ("email", "Failed (TimeoutError)"),
        ]
        release.set()


def test_a_background_send_to_two_hanging_receivers_costs_one_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, release = hanging_alert_app(tmp_path, monkeypatch)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        client.put("/platform/controls", json=two_budgets(), headers=admin)
        started = time.monotonic()
        sync_all(client, admin)
        seen = attempts(client, admin)
        while None in seen and time.monotonic() - started < 3:
            time.sleep(0.02)
            seen = attempts(client, admin)
        elapsed = time.monotonic() - started
        assert None not in seen, "both channels should have been tried"
        assert [a["detail"] for a in seen] == ["Failed (TimeoutError)", "Failed (TimeoutError)"]
        # In turn they would take two deadlines (0.8 s) or more.
        assert elapsed < 0.7
        release.set()
