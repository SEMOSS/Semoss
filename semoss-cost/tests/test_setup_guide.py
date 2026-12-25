"""The setup page says, per value, whether it works and what exactly is missing.

It is built only from what the syncs recorded, so each rule is tested from facts, and one test
walks the whole app from a fresh install to a refused sync to a working one.
"""

from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from test_platform_api import NOW, ORIGIN, FakeSemoss, app_at, login, named_usage_upstream

from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings
from semoss_cost.setup_guide import (
    NEEDS,
    CloudFacts,
    SemossFacts,
    SetupFacts,
    SetupReport,
    SetupRow,
    build_setup,
    fix_for,
)

WINDOW = {"start": "2026-12-01", "end": "2026-12-02"}
DONE = {"completed_at": "2026-12-02T00:00:00+00:00", "window": WINDOW, "result": {}}


def semoss(**changes: Any) -> SemossFacts:
    base: dict[str, Any] = {
        "login_url_set": True,
        "autosync_days": 7,
        "last_sync": {"model": None, "database": None},
        "failures": {},
        "overview": {"model": [], "database": []},
        "rated": frozenset(),
    }
    return SemossFacts(**{**base, **changes})


def rows(facts: SemossFacts, clouds: list[CloudFacts] | None = None) -> dict[str, SetupRow]:
    report = build_setup(SetupFacts(semoss=facts, clouds=clouds or [], others={}))
    return {row.id: row for row in report.rows}


def test_a_fresh_install_waits_for_a_first_sync_and_lists_what_each_value_needs() -> None:
    found = rows(semoss())
    assert found["semoss-model"].state == "waiting"
    assert "administrator" in found["semoss-model"].fix[0]
    assert any("MODEL_INFERENCE_LOGS_ENABLED" in need for need in found["semoss-model"].needs)
    assert any("USER_TRACKING_ENABLED" in need for need in found["semoss-queries"].needs)
    assert found["semoss-autosync"].state == "working"


def test_a_refused_read_names_the_reason_and_the_fix() -> None:
    failure = {
        "failed_at": "2026-12-02T01:00:00+00:00",
        "code": "pixel_rejected",
        "message": "SEMOSS rejected the usage read.",
    }
    row = rows(semoss(failures={"model": failure}))["semoss-model"]
    assert row.state == "action" and "SEMOSS rejected the usage read." in row.why
    assert any("MODEL_INFERENCE_LOGS_ENABLED=true" in step for step in row.fix)
    queries = rows(semoss(failures={"database": {**failure}}))["semoss-queries"]
    assert any("USER_TRACKING_ENABLED=true" in step for step in queries.fix)


def test_a_read_that_returned_nothing_is_not_called_working() -> None:
    row = rows(semoss(last_sync={"model": DONE, "database": None}))["semoss-model"]
    assert row.state == "action" and "not recording" in row.why
    assert any("MODEL_INFERENCE_LOGS_ENABLED=true" in step for step in row.fix)


def usage(**changes: Any) -> dict[str, Any]:
    return {"resource": "gpt", "events": 10, "recorded": 0, "in_application": 0, **changes}


def test_dollars_need_a_rate_unless_semoss_recorded_the_cost() -> None:
    sync = {"model": DONE, "database": None}
    base = semoss(last_sync=sync, overview={"model": [usage()], "database": []})
    row = rows(base)["model-dollars"]
    assert row.state == "action" and "gpt" in row.why and "Unavailable" in row.why
    assert any("Rates" in step for step in row.fix)
    rated = rows(semoss(**{**vars(base), "rated": frozenset({("model", "gpt")})}))
    assert rated["model-dollars"].state == "working"
    recorded = rows(
        semoss(last_sync=sync, overview={"model": [usage(recorded=10)], "database": []})
    )
    assert recorded["model-dollars"].state == "working"
    assert "recorded" in recorded["model-dollars"].why


def test_names_are_used_for_models_when_known() -> None:
    base = semoss(
        last_sync={"model": DONE, "database": None},
        overview={"model": [usage()], "database": []},
        names={"gpt": "Team model"},
    )
    assert "Team model" in rows(base)["model-dollars"].why


def test_application_usage_and_names_are_judged_separately() -> None:
    none = rows(
        semoss(
            last_sync={"model": DONE, "database": None},
            overview={"model": [usage()], "database": []},
        )
    )
    assert none["semoss-applications"].state == "action"
    assert none["semoss-names"].state == "action"
    some = rows(
        semoss(
            last_sync={"model": DONE, "database": None},
            overview={"model": [usage(in_application=4)], "database": []},
            application_names=2,
            engine_names=1,
        )
    )
    assert some["semoss-applications"].state == "working"
    assert "4 of 10" in some["semoss-applications"].why
    assert some["semoss-names"].state == "working"


def test_optional_conveniences_are_off_with_the_setting_that_turns_them_on() -> None:
    found = rows(semoss(login_url_set=False, autosync_days=0))
    assert found["semoss-autosync"].state == "off"
    assert "SEMOSS_COST_AUTOSYNC_DAYS" in found["semoss-autosync"].fix[0]
    assert found["semoss-signin-link"].state == "off"
    assert "SEMOSS_COST_PLATFORM_LOGIN_URL" in found["semoss-signin-link"].fix[0]


def step(name: str, scope: str, state: str, reason: str | None = None) -> dict[str, str]:
    return {"step": name, "scope": scope, "state": state, **({"reason": reason} if reason else {})}


def cloud(cloud_id: str, steps: list[dict[str, str]], **status: Any) -> list[CloudFacts]:
    result = {"lines": 3, "priced_lines": 3, "steps": steps}
    return [
        CloudFacts(
            id=cloud_id,
            label={"aws": "AWS", "azure": "Azure", "gcp": "GCP"}[cloud_id],
            enabled=True,
            status={"last_sync_at": "2026-12-02T00:00:00+00:00", "last_result": result, **status},
        )
    ]


def test_a_cloud_service_is_judged_from_what_each_step_reported() -> None:
    steps = [
        step("EC2 and EBS", "us-east-1", "read"),
        step("EC2 and EBS", "us-west-2", "denied"),
        step("RDS", "us-east-1", "refused", "AWS rejected the credentials"),
        step("S3", "us-east-1", "unreachable"),
        step("Fargate", "us-east-1", "timed_out"),
        step("EFS", "us-east-1", "failed", "AWS answered Internal"),
        step("Bedrock", "us-east-1", "read"),
    ]
    found = rows(semoss(), cloud("aws", steps, prices={"entries": 1}))
    assert found["aws-ec2-and-ebs"].state == "action"
    assert (
        "us-west-2" in found["aws-ec2-and-ebs"].why
        and "us-east-1" not in found["aws-ec2-and-ebs"].why
    )
    assert "ec2:DescribeInstances" in found["aws-ec2-and-ebs"].fix[0]
    assert "rejected the credentials" in found["aws-rds"].why and "kept" in found["aws-rds"].why
    assert "outbound HTTPS" in found["aws-s3"].fix[0]
    assert "SEMOSS_COST_AWS_SYNC_SECONDS" in found["aws-fargate"].fix[0]
    assert "AWS answered Internal" in found["aws-efs"].why
    assert found["aws-bedrock"].state == "working"
    # a service the sync never reported is waiting, with what it will need
    assert found["aws-athena"].state == "waiting"
    assert "athena:ListWorkGroups" in found["aws-athena"].needs


@pytest.mark.parametrize("cloud_id", ["aws", "azure", "gcp"])
def test_every_service_of_an_enabled_cloud_has_a_row_with_its_needs(cloud_id: str) -> None:
    found = rows(semoss(), cloud(cloud_id, [], prices={"entries": 1}))
    shown = {row.value for row in found.values() if row.id.startswith(cloud_id)}
    assert set(NEEDS[cloud_id]) <= shown
    services = [
        row
        for row in found.values()
        if row.id.startswith(f"{cloud_id}-") and row.value in NEEDS[cloud_id]
    ]
    assert len(services) == len(NEEDS[cloud_id]) and all(row.needs for row in services)


def test_a_cloud_that_is_not_turned_on_says_how() -> None:
    off = [CloudFacts(id="azure", label="Azure", enabled=False, status={})]
    row = rows(semoss(), off)["azure-off"]
    assert row.state == "off" and "SEMOSS_COST_AZURE_ENABLED=true" in row.fix[0]


def test_prices_are_judged_from_the_catalog_and_the_priced_lines() -> None:
    steps = [step("Virtual machines", "subscription ...5555", "read")]
    none = cloud("azure", steps)
    none[0].status["last_result"]["priced_lines"] = 0
    assert rows(semoss(), none)["azure-prices"].state == "action"
    some = cloud("azure", steps)
    some[0].status["last_result"]["priced_lines"] = 1
    assert "1 of 3" in rows(semoss(), some)["azure-prices"].why
    assert rows(semoss(), cloud("azure", steps))["azure-prices"].state == "working"
    aws_without = rows(semoss(), cloud("aws", steps, prices=None, price_api=False))
    assert aws_without["aws-prices"].state == "action"
    assert "SEMOSS_COST_AWS_PRICE_FILE" in aws_without["aws-prices"].fix[0]
    aws_fetching = rows(semoss(), cloud("aws", steps, prices=None, price_api=True))
    assert aws_fetching["aws-prices"].state == "waiting"


def test_prices_are_judged_from_what_is_stored_not_from_a_sync_that_read_nothing() -> None:
    steps = [step("Virtual machines", "subscription ...5555", "refused", "rejected")]
    # the last sync was refused and read nothing, but 140 of 437 stored lines have no price
    refused = cloud("aws", steps, prices={"entries": 1}, stored_lines=437, stored_priced=297)
    refused[0].status["last_result"].update(lines=0, priced_lines=0)
    row = rows(semoss(), refused)["aws-prices"]
    assert row.state == "working" and "297 of 437 stored lines" in row.why
    # with nothing stored at all there is nothing to judge, whatever the last sync said
    empty = cloud("aws", steps, prices={"entries": 1}, stored_lines=0, stored_priced=0)
    empty[0].status["last_result"].update(lines=0, priced_lines=0)
    row = rows(semoss(), empty)["aws-prices"]
    assert row.state == "waiting" and "nothing to price" in row.why
    none = cloud("aws", steps, prices={"entries": 1}, stored_lines=5, stored_priced=0)
    assert rows(semoss(), none)["aws-prices"].state == "action"


def test_a_service_that_was_read_and_found_nothing_says_so() -> None:
    found = [{**step("RDS", "us-east-1", "read"), "lines": 0}]
    counted = [{**step("S3", "us-east-1", "read"), "lines": 4}]
    old = [step("EFS", "us-east-1", "read")]  # a sync recorded before steps counted their lines
    mixed = [
        {**step("EC2 and EBS", "us-east-1", "read"), "lines": 0},
        {**step("EC2 and EBS", "us-west-2", "read"), "lines": 2},
    ]
    shown = rows(semoss(), cloud("aws", found + counted + old + mixed, prices={"entries": 1}))
    assert shown["aws-rds"].state == "working" and "found nothing" in shown["aws-rds"].why
    assert "found nothing" not in shown["aws-s3"].why and shown["aws-s3"].why.startswith("Read in")
    assert "found nothing" not in shown["aws-efs"].why
    assert "found nothing" not in shown["aws-ec2-and-ebs"].why


def test_a_failed_functions_read_is_not_shown_as_waiting() -> None:
    failure = {
        "failed_at": "2026-12-02T00:00:00+00:00",
        "code": "pixel_rejected",
        "message": "the FUNCTION_TRACKING read was rejected",
    }
    facts = SetupFacts(
        semoss=semoss(),
        clouds=[],
        others={"functions": {"enabled": True, "last_sync_at": None, "last_failure": failure}},
    )
    row = {item.id: item for item in build_setup(facts).rows}["functions-read"]
    assert row.state == "action" and "FUNCTION_TRACKING read was rejected" in row.why
    text = " ".join(row.fix)
    assert "USER_TRACKING_ENABLED=true" in text and "FUNCTION_TRACKING table" in text
    assert "MODEL_INFERENCE_LOGS_ENABLED" not in text


def test_other_integrations_are_off_waiting_or_working() -> None:
    facts = SetupFacts(
        semoss=semoss(),
        clouds=[],
        others={
            "databricks": {"enabled": True, "last_sync_at": None},
            "snowflake": {"enabled": True, "last_sync_at": "2026-12-02T00:00:00+00:00"},
            "providers": {
                "enabled": True,
                "providers": {"openai": {"label": "OpenAI", "last_sync_at": None}},
            },
        },
    )
    found = {row.id: row for row in build_setup(facts).rows}
    assert found["databricks-read"].state == "waiting"
    assert found["snowflake-read"].state == "working"
    assert found["bigquery-off"].state == "off"
    assert found["provider-openai"].state == "waiting"


def test_counts_add_up_and_fix_text_names_no_secret_or_path() -> None:
    report = build_setup(SetupFacts(semoss=semoss(), clouds=[], others={}))
    assert sum(report.counts.values()) == len(report.rows)
    text = report.model_dump_json()
    assert "Users/" not in text and "secret" not in text.lower()


def test_fixes_exist_for_the_failures_semoss_can_give() -> None:
    for code in (
        "access_denied",
        "csrf_unavailable",
        "network_failure",
        "upstream_failure",
        "invalid_response",
        "window_too_large",
        "open_window",
        "pixel_rejected",
    ):
        assert fix_for(code, "model"), code
    assert fix_for("something_new") == [] and fix_for(None) == []


# ---------------------------------------------------------------------------------- the app


def setup_of(client: TestClient, admin: dict[str, str]) -> dict[str, SetupRow]:
    response = client.get("/platform/setup", headers=admin)
    assert response.status_code == 200, response.text
    report = SetupReport.model_validate(response.json())
    return {row.id: row for row in report.rows}


def test_a_fresh_install_waits_and_an_empty_read_is_not_called_working(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    with TestClient(app_at(tmp_path / "cost.db", upstream), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert setup_of(client, admin)["semoss-model"].state == "waiting"
        done = client.post("/platform/sync/model", json={"window": WINDOW}, headers=admin)
        assert done.status_code == 200
        row = setup_of(client, admin)["semoss-model"]
        assert row.state == "action" and "not recording" in row.why


def test_a_failed_sync_is_remembered_and_cleared_by_the_next_good_one(tmp_path: Path) -> None:
    upstream = named_usage_upstream()
    with TestClient(app_at(tmp_path / "cost.db", upstream), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        # the day is not closed yet: refused before SEMOSS is asked
        refused = client.post(
            "/platform/sync/model",
            json={"window": {"start": "2026-12-03", "end": "2026-12-04"}},
            headers=admin,
        )
        assert refused.status_code == 422
        body = refused.json()
        assert body["code"] == "open_window" and body["fix"] and "completed days" in body["fix"][0]
        row = setup_of(client, admin)["semoss-model"]
        assert row.state == "action" and "Sync completed days only" in row.why

        ok = client.post("/platform/sync/model", json={"window": WINDOW}, headers=admin)
        assert ok.status_code == 200
        row = setup_of(client, admin)["semoss-model"]
        assert row.state == "working" and "imported" in row.why


def test_the_dollar_row_asks_for_the_rate_the_models_lack(tmp_path: Path) -> None:
    upstream = named_usage_upstream()
    for item in upstream.model_rows:
        item.pop("COST_MICROS")
    with TestClient(app_at(tmp_path / "cost.db", upstream), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert (
            client.post("/platform/sync/model", json={"window": WINDOW}, headers=admin).status_code
            == 200
        )
        found = setup_of(client, admin)
        assert found["model-dollars"].state == "action"
        assert "Demo model" in found["model-dollars"].why
        assert found["semoss-applications"].state == "working"
        assert found["semoss-names"].state == "working"


def test_only_an_administrator_may_open_the_setup_page(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    with TestClient(app_at(tmp_path / "cost.db", upstream), base_url=ORIGIN) as client:
        login(client, "bob")
        assert client.get("/platform/setup").status_code == 403
        client.cookies.clear()
        assert client.get("/platform/setup").status_code == 401


def test_a_rejected_database_read_names_user_tracking_not_the_model_log_setting(
    tmp_path: Path,
) -> None:
    upstream = FakeSemoss()
    real = upstream.__call__

    def rejecting(request: Any) -> Any:
        if b"AdminSqlQuery" in request.content:
            return httpx.Response(
                200, json={"pixelReturn": [{"operationType": ["ERROR"], "output": "no table"}]}
            )
        return real(request)

    app = create_platform_app(
        enabled=True,
        database_path=tmp_path / "cost.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(rejecting),
        now=lambda: NOW,
    )
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        refused = client.post("/platform/sync/database", json={"window": WINDOW}, headers=admin)
        assert refused.status_code == 502 and refused.json()["code"] == "pixel_rejected"
        assert any("USER_TRACKING_ENABLED=true" in step for step in refused.json()["fix"])
        assert not any("MODEL_INFERENCE_LOGS_ENABLED" in step for step in refused.json()["fix"])
        row = setup_of(client, admin)["semoss-queries"]
        assert row.state == "action"
        assert any("USER_TRACKING_ENABLED=true" in step for step in row.fix)
