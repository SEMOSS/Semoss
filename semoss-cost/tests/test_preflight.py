import importlib.util
import os
import stat
from pathlib import Path

import httpx
import pytest
from aws_fakes import FakeClient, FakeSession
from pydantic import BaseModel, ValidationError

import semoss_cost.preflight as preflight
from semoss_cost.__main__ import main
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.preflight import (
    ConfigurationError,
    Finding,
    reason,
    render,
    require_valid_environment,
    run_checks,
)

ACCOUNT = "123456789012"
SECRET = "sk-very-secret-value"


needs_boto3 = pytest.mark.skipif(
    importlib.util.find_spec("boto3") is None,
    reason="needs the aws extra: uv sync --extra aws",
)


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name in list(os.environ):
        if name.startswith("SEMOSS_COST_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("SEMOSS_COST_DB", str(tmp_path / "data" / "platform.db"))


def working(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEMOSS_COST_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_URL", "https://semoss.example.com/Monolith")


def by_area(findings: list[Finding], area: str) -> list[Finding]:
    return [item for item in findings if item.area == area]


def errors(findings: list[Finding]) -> list[Finding]:
    return [item for item in findings if item.level == "error"]


def test_a_working_setup_reports_ready_and_every_provider_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    working(monkeypatch)
    findings = run_checks()
    assert errors(findings) == []
    assert by_area(findings, "SEMOSS")[0].message.startswith(
        "address is https://semoss.example.com/Monolith (not contacted"
    )
    assert {item.message for item in by_area(findings, "AWS")} == {"off"}
    text = render(findings)
    assert text.endswith("Ready to start.")
    require_valid_environment()  # does not raise


def test_a_missing_semoss_address_is_named_not_a_key_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEMOSS_COST_ENABLED", "true")
    found = errors(run_checks())
    assert [item.area for item in found] == ["SEMOSS"]
    assert "SEMOSS_COST_PLATFORM_URL" in found[0].message
    with pytest.raises(ConfigurationError) as raised:
        require_valid_environment()
    assert "SEMOSS_COST_PLATFORM_URL" in str(raised.value)
    assert "python -m semoss_cost check" in str(raised.value)
    assert "Traceback" not in str(raised.value)


def test_starting_the_service_with_a_bad_environment_lists_every_problem(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("SEMOSS_COST_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_GCP_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_AUTOSYNC_DAYS", "abc")
    with pytest.raises(ConfigurationError) as raised:
        create_platform_app(database_path=tmp_path / "x.db")
    text = str(raised.value)
    assert "3 setting problem(s)" in text
    assert "SEMOSS_COST_PLATFORM_URL" in text
    assert "SEMOSS_COST_GCP_PROJECTS" in text
    assert "SEMOSS_COST_AUTOSYNC_DAYS" in text


def test_a_switched_off_add_on_only_warns_because_it_never_reads_the_rest() -> None:
    findings = run_checks()
    assert errors(findings) == []
    warned = [item for item in findings if item.level == "warn"]
    assert [item.area for item in warned] == ["SEMOSS"]
    assert "this would stop it starting" in warned[0].message
    assert by_area(findings, "Switch")[0].level == "note"
    assert render(findings).endswith("Ready to start (1 warning(s)).")


def test_a_bad_switch_value_is_still_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEMOSS_COST_ENABLED", "maybe")
    assert [item.area for item in errors(run_checks())][0] == "Switch"


def test_every_problem_is_reported_at_once_and_no_value_is_printed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    working(monkeypatch)
    monkeypatch.setenv("SEMOSS_COST_AWS_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_AWS_REGIONS", "us-east-1,us-gov-west-1")
    monkeypatch.setenv("SEMOSS_COST_AZURE_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_AZURE_SUBSCRIPTIONS", f"not-a-guid-{SECRET}")
    monkeypatch.setenv("SEMOSS_COST_OPENAI_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_OPENAI_ADMIN_KEY", SECRET)
    monkeypatch.setenv("SEMOSS_COST_OPENAI_ADMIN_KEY_FILE", str(tmp_path / "key"))
    monkeypatch.setenv("SEMOSS_COST_DATABRICKS_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_DATABRICKS_TOKEN", SECRET)
    monkeypatch.setenv("SEMOSS_COST_ALERT_SMTP_PORT", f"x{SECRET}")
    monkeypatch.setenv("SEMOSS_COST_MAX_HEAVY_READS", "0")
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_TIMEZONE", "Not/AZone")
    findings = run_checks()
    areas = {item.area for item in errors(findings)}
    assert {"AWS", "Azure", "OpenAI", "Databricks", "Alerts", "Limits", "SEMOSS"} <= areas
    assert SECRET not in render(findings)
    assert render(findings).endswith("fix before the add-on will start.")


def test_a_database_path_that_cannot_work_is_named(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    working(monkeypatch)
    folder = tmp_path / "folder"
    folder.mkdir()
    monkeypatch.setenv("SEMOSS_COST_DB", str(folder))
    assert "is a folder" in errors(run_checks())[0].message
    file = tmp_path / "ledger.db"
    file.write_text("")
    monkeypatch.setenv("SEMOSS_COST_DB", str(file))
    assert by_area(run_checks(), "Database")[0].message.endswith("exists and is writable")
    if os.geteuid() != 0:
        file.chmod(stat.S_IRUSR)
        assert "is not writable" in errors(run_checks())[0].message
        locked = tmp_path / "locked"
        locked.mkdir()
        locked.chmod(stat.S_IRUSR | stat.S_IXUSR)
        monkeypatch.setenv("SEMOSS_COST_DB", str(locked / "deeper" / "x.db"))
        try:
            assert "is not a writable folder" in errors(run_checks())[0].message
        finally:
            locked.chmod(stat.S_IRWXU)
            file.chmod(stat.S_IRUSR | stat.S_IWUSR)


def test_the_database_folder_is_not_created_by_the_check(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    working(monkeypatch)
    findings = run_checks()
    assert "will be created on first start" in by_area(findings, "Database")[0].message
    assert not (tmp_path / "data").exists()


def test_a_certificate_file_that_is_not_one_is_an_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    working(monkeypatch)
    bad = tmp_path / "ca.pem"
    bad.write_text("not a certificate")
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_CA", str(bad))
    assert (
        "SEMOSS_COST_PLATFORM_CA is not a usable certificate file"
        in errors(run_checks())[0].message
    )
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_CA", str(tmp_path / "missing.pem"))
    assert (
        "SEMOSS_COST_PLATFORM_CA is not a usable certificate file"
        in errors(run_checks())[0].message
    )


def test_embedding_settings_are_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    working(monkeypatch)
    monkeypatch.setenv("SEMOSS_COST_FRAME_ANCESTORS", "https://semoss.example.com")
    assert "1 origin(s) may frame" in by_area(run_checks(), "Embedding")[0].message
    monkeypatch.setenv("SEMOSS_COST_COOKIE_SAMESITE", "none")
    monkeypatch.setenv("SEMOSS_COST_USE_SEMOSS_SESSION", "false")
    notes = [item for item in by_area(run_checks(), "Embedding") if item.level == "warn"]
    assert errors(run_checks()) == []
    assert len(notes) == 2 and all("no longer used" in item.message for item in notes)
    assert any("SEMOSS_COST_COOKIE_SAMESITE" in item.message for item in notes)
    assert any("SEMOSS_COST_USE_SEMOSS_SESSION" in item.message for item in notes)


def test_a_bad_sign_in_address_is_an_error_and_a_good_one_is_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    working(monkeypatch)
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_LOGIN_URL", "https://semoss.example.com/login")
    assert errors(run_checks()) == []
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_LOGIN_URL", "http://semoss.example.com/login")
    assert "sign-in address" in errors(run_checks())[0].message


def test_a_base_path_is_reported_and_a_bad_one_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    working(monkeypatch)
    monkeypatch.setenv("SEMOSS_COST_BASE_PATH", "/cost/")
    found = [item.message for item in by_area(run_checks(), "Embedding")]
    assert any("served under /cost" in text and "remove that prefix" in text for text in found)
    monkeypatch.setenv("SEMOSS_COST_BASE_PATH", "/a/../b")
    assert "SEMOSS_COST_BASE_PATH" in errors(run_checks())[0].message


def test_an_enabled_provider_needs_its_package(monkeypatch: pytest.MonkeyPatch) -> None:
    working(monkeypatch)
    monkeypatch.setenv("SEMOSS_COST_AWS_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_AWS_REGIONS", "us-east-1")
    monkeypatch.setenv("SEMOSS_COST_AWS_PRICE_API", "true")
    monkeypatch.setenv("SEMOSS_COST_BIGQUERY_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_BIGQUERY_ADC", "true")
    monkeypatch.setenv("SEMOSS_COST_BIGQUERY_PROJECTS", "my-project")
    monkeypatch.setattr(preflight, "_missing_module", lambda name: True)
    found = [item.message for item in errors(run_checks())]
    assert any("boto3" in text and "--extra aws" in text for text in found)
    assert any("ijson" in text for text in found)
    assert any("google.auth" in text and "--extra gcp" in text for text in found)
    monkeypatch.setattr(preflight, "_missing_module", lambda name: False)
    assert errors(run_checks()) == []


def test_a_missing_module_check_never_raises() -> None:
    assert preflight._missing_module("no_such_package_anywhere.sub") is True
    assert preflight._missing_module("os") is False


@needs_boto3
def test_government_regions_say_what_that_partition_leaves_out(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    working(monkeypatch)
    monkeypatch.setenv("SEMOSS_COST_AWS_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_AWS_REGIONS", "us-gov-west-1")
    found = by_area(run_checks(), "AWS")
    assert [item.level for item in found] == ["ok", "ok", "warn", "note"]
    assert "Price List API is not served in this partition" in found[2].message
    assert "SEMOSS_COST_AWS_PRICE_FILE" in found[2].message
    assert "no Cost Explorer or Price List API" in found[3].message
    prices = tmp_path / "prices.json"
    prices.write_text("{}")
    monkeypatch.setenv("SEMOSS_COST_AWS_PRICE_FILE", str(prices))
    assert [item.level for item in by_area(run_checks(), "AWS")] == ["ok", "ok", "note"]
    monkeypatch.delenv("SEMOSS_COST_AWS_PRICE_FILE")
    monkeypatch.setenv("SEMOSS_COST_AWS_PRICE_API", "true")
    # turning the API on does not help where it is not served
    assert "warn" in [item.level for item in by_area(run_checks(), "AWS")]
    monkeypatch.delenv("SEMOSS_COST_AWS_PRICE_API")
    monkeypatch.setenv("SEMOSS_COST_AWS_REGIONS", "us-east-1")
    found = by_area(run_checks(), "AWS")
    assert [item.level for item in found] == ["ok", "ok", "warn"]
    assert (
        "neither SEMOSS_COST_AWS_PRICE_FILE nor SEMOSS_COST_AWS_PRICE_API=true" in found[2].message
    )
    monkeypatch.setenv("SEMOSS_COST_AWS_PRICE_API", "true")
    assert [item.level for item in by_area(run_checks(), "AWS")] == ["ok", "ok"]


@needs_boto3
def test_a_price_file_that_is_not_there_is_an_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    aws_on(monkeypatch, "us-east-1")
    monkeypatch.setenv("SEMOSS_COST_AWS_PRICE_FILE", str(tmp_path / "missing.json"))
    [problem] = [item for item in errors(run_checks()) if item.area == "AWS"]
    assert "does not exist or cannot be read" in problem.message


def reply(status: int) -> httpx.MockTransport:
    return httpx.MockTransport(lambda request: httpx.Response(status))


def test_online_reaches_semoss_and_reports_what_it_could_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    working(monkeypatch)
    found = by_area(run_checks(online=True, transport=reply(302)), "SEMOSS")
    assert found[-1].level == "ok"
    assert found[-1].message.startswith("reached the SEMOSS address (HTTP 302 ")
    sick = by_area(run_checks(online=True, transport=reply(502)), "SEMOSS")
    assert sick[-1].level == "error" and "HTTP 502" in sick[-1].message

    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("[SSL: CERTIFICATE_VERIFY_FAILED] self signed")

    down = by_area(run_checks(online=True, transport=httpx.MockTransport(refuse)), "SEMOSS")
    assert down[-1].level == "error"
    assert "SEMOSS_COST_PLATFORM_CA" in down[-1].message
    assert "self signed" not in down[-1].message

    def reset(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    plain = by_area(run_checks(online=True, transport=httpx.MockTransport(reset)), "SEMOSS")
    assert plain[-1].message == (
        "cannot reach SEMOSS: the connection was refused or the host could not be reached"
    )
    assert "ConnectError" not in plain[-1].message
    assert by_area(run_checks(online=True, transport=reply(200)), "Online")[0].level == "note"


def test_online_offline_runs_make_no_network_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    working(monkeypatch)

    def boom(request: httpx.Request) -> httpx.Response:
        raise AssertionError("no network call is allowed")

    assert errors(run_checks(transport=httpx.MockTransport(boom))) == []


def sts(arn: str) -> FakeSession:
    return FakeSession(
        sts=FakeClient(get_caller_identity={"Account": ACCOUNT, "Arn": arn, "UserId": "AIDA"})
    )


def aws_on(monkeypatch: pytest.MonkeyPatch, regions: str) -> None:
    working(monkeypatch)
    monkeypatch.setenv("SEMOSS_COST_AWS_ENABLED", "true")
    monkeypatch.setenv("SEMOSS_COST_AWS_REGIONS", regions)


@needs_boto3
def test_online_confirms_the_partition_with_the_credentials_and_prints_no_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    aws_on(monkeypatch, "us-east-1")
    good = run_checks(
        online=True, transport=reply(200), session=sts(f"arn:aws:iam::{ACCOUNT}:role/semoss")
    )
    assert "credentials work and are in" in by_area(good, "AWS")[-1].message
    assert ACCOUNT not in render(good)
    assert errors(good) == []

    wrong = run_checks(
        online=True,
        transport=reply(200),
        session=sts(f"arn:aws-us-gov:iam::{ACCOUNT}:role/semoss"),
    )
    assert "calls to those regions will be refused" in errors(wrong)[0].message.lower()
    assert ACCOUNT not in render(wrong)


@needs_boto3
def test_online_says_when_the_credentials_could_not_be_confirmed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    aws_on(monkeypatch, "us-east-1")
    broken = FakeSession(sts=RuntimeError("expired token " + SECRET))
    out = run_checks(online=True, transport=reply(200), session=broken)
    assert "Could not confirm the partition" in errors(out)[0].message
    assert "RuntimeError" not in render(out)
    assert SECRET not in render(out)
    unknown = FakeSession(sts=FakeClient(get_caller_identity={"Arn": "nonsense"}))
    out = run_checks(online=True, transport=reply(200), session=unknown)
    assert "did not name a partition" in errors(out)[0].message


@needs_boto3
def test_online_reports_a_session_that_cannot_start(monkeypatch: pytest.MonkeyPatch) -> None:
    aws_on(monkeypatch, "us-east-1")

    def fail() -> None:
        raise RuntimeError("Install the aws extra: uv sync --extra aws")

    monkeypatch.setattr(preflight, "default_session", fail)
    out = run_checks(online=True, transport=reply(200))
    assert "cannot start an AWS session" in errors(out)[0].message


class Sample(BaseModel):
    count: int


def test_reasons_never_repeat_a_value() -> None:
    with pytest.raises(ValidationError) as raised:
        Sample.model_validate({"count": SECRET})
    assert SECRET not in reason(raised.value)
    assert reason(raised.value).startswith("count:")
    assert reason(FileNotFoundError(2, "No such file or directory", "/x/key")) == (
        "cannot read /x/key: No such file or directory"
    )
    assert reason(OSError()) == "cannot read: the file cannot be read"
    assert reason(ValueError("SEMOSS_COST_X must be 1-4")) == "SEMOSS_COST_X must be 1-4"
    assert reason(ValueError(f"invalid literal for int(): '{SECRET}'")) == (
        "a value is not a valid number"
    )
    assert reason(KeyError(SECRET)) == "the call failed"
    assert "profile" in reason(type("ProfileNotFound", (Exception,), {})(SECRET))


def test_platform_settings_read_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_URL", "https://semoss.example.com/Monolith/")
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_LOGIN_URL", "https://semoss.example.com/")
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_COOKIE_NAME", "session")
    settings = PlatformSettings.from_env()
    assert settings.base_url == "https://semoss.example.com/Monolith"
    assert (settings.login_url, settings.session_cookie_name) == (
        "https://semoss.example.com/",
        "session",
    )
    assert settings.ca_file is None
    with pytest.raises(ValueError, match="SEMOSS_COST_PLATFORM_URL"):
        PlatformSettings.from_env({})


def test_the_check_command_prints_the_report_and_exits_by_the_result(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    working(monkeypatch)
    assert main(["check"]) == 0
    assert "Ready to start." in capsys.readouterr().out
    monkeypatch.delenv("SEMOSS_COST_PLATFORM_URL")
    assert main(["check"]) == 1
    assert "SEMOSS_COST_PLATFORM_URL" in capsys.readouterr().out


def test_serve_refuses_a_bad_setup_without_a_traceback_and_starts_a_good_one(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    started: list[dict[str, object]] = []

    def fake_run(app: object, **options: object) -> None:
        started.append({"app": app, **options})

    import uvicorn

    monkeypatch.setattr(uvicorn, "run", fake_run)
    monkeypatch.setenv("SEMOSS_COST_ENABLED", "true")
    assert main(["serve"]) == 1
    captured = capsys.readouterr()
    assert "SEMOSS_COST_PLATFORM_URL" in captured.err
    assert captured.out == ""
    assert started == []
    working(monkeypatch)
    assert main(["serve", "--port", "9000"]) == 0
    assert started[0]["factory"] is True
    assert (started[0]["host"], started[0]["port"], started[0]["workers"]) == (
        "127.0.0.1",
        9000,
        1,
    )


def test_a_bad_certificate_file_is_one_problem_not_two(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    working(monkeypatch)
    bad = tmp_path / "ca.pem"
    bad.write_text("not a certificate")
    monkeypatch.setenv("SEMOSS_COST_PLATFORM_CA", str(bad))

    def boom(request: httpx.Request) -> httpx.Response:
        raise AssertionError("SEMOSS must not be probed with a certificate file that cannot load")

    found = errors(run_checks(online=True, transport=httpx.MockTransport(boom)))
    assert [item.area for item in found] == ["SEMOSS"]
    assert "ConnectError" not in found[0].message and "SSLError" not in found[0].message


def test_a_mixed_partition_message_appears_once_even_when_checked_online(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    aws_on(monkeypatch, "us-east-1,us-gov-west-1")
    out = run_checks(
        online=True, transport=reply(200), session=sts(f"arn:aws:iam::{ACCOUNT}:role/semoss")
    )
    mixed = [item for item in errors(out) if "different partitions" in item.message]
    assert len(mixed) == 1


@needs_boto3
def test_credentials_from_the_other_partition_are_called_that_online(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from test_failures import TwoPartitions

    aws_on(monkeypatch, "us-gov-west-1")
    out = run_checks(online=True, transport=reply(200), session=TwoPartitions("aws"))
    [problem] = [item for item in errors(out) if item.area == "AWS"]
    assert "credentials are in aws but the configured regions are in aws-us-gov" in problem.message
    assert "ClientError" not in problem.message and ACCOUNT not in render(out)


@needs_boto3
def test_a_missing_profile_is_said_in_words(monkeypatch: pytest.MonkeyPatch) -> None:
    aws_on(monkeypatch, "us-east-1")

    def fail() -> None:
        raise type("ProfileNotFound", (Exception,), {})("secret " + SECRET)

    monkeypatch.setattr(preflight, "default_session", fail)
    [problem] = [item for item in errors(run_checks(online=True, transport=reply(200)))]
    assert problem.message == (
        "cannot start an AWS session: the AWS profile named in the environment was not found"
    )


def test_nothing_online_is_reported_unless_asked(monkeypatch: pytest.MonkeyPatch) -> None:
    aws_on(monkeypatch, "us-east-1")
    assert by_area(run_checks(), "Online") == []
    assert by_area(
        run_checks(
            online=True, transport=reply(200), session=sts(f"arn:aws:iam::{ACCOUNT}:role/x")
        ),
        "Online",
    )
