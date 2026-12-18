from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from test_semoss_connector import PERSONAL, SYNC, WINDOW, FakeSemoss, api_client, row

from semoss_cost.demo import create_demo_app, demo_report_rows
from semoss_cost.reports import ReportDefinition, build_report


def definition(**changes: object) -> dict[str, object]:
    return {
        "name": "My app costs",
        "source_id": "local",
        "window": WINDOW.model_dump(mode="json"),
        "group_by": "application",
        "metrics": ["recorded_cost_usd", "input_rows", "unpriced_response_rows"],
        "sort_by": "recorded_cost_usd",
        **changes,
    }


@pytest.mark.parametrize(
    "changes",
    [
        {"metrics": []},
        {"metrics": ["unsupported"]},
        {"group_by": "database"},
        {"metrics": ["input_rows"]},
        {"limit": 0},
        {"metrics": ["input_rows", "input_rows"]},
    ],
)
def test_invalid_report_definitions(changes: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        ReportDefinition.model_validate(definition(**changes))


@pytest.mark.parametrize("grouping,count", [("model", 2), ("day", 3), ("user", 2)])
def test_custom_grouping_and_filter_intersection(grouping: str, count: int) -> None:
    settings = ReportDefinition.model_validate(
        definition(
            source_id="synthetic",
            window={"start": "2026-12-01", "end": "2026-12-15"},
            group_by=grouping,
            descending=False,
        )
    )
    result = build_report(settings, demo_report_rows(), synthetic=True)
    assert result.total_groups == count
    settings.application_ids = ["assistant"]
    settings.model_ids = ["embedding-model"]
    empty = build_report(settings, demo_report_rows(), synthetic=True)
    assert empty.matched_rows == 0
    assert empty.totals["recorded_cost_usd"] is None


def test_filter_group_limit_and_personal_scope(tmp_path: Path) -> None:
    fake = FakeSemoss()
    fake.rows += [
        row("RESPONSE", MESSAGE_ID="second-app", APP_ID="app-2", COST_MICROS=None),
        row("RESPONSE", MESSAGE_ID="other", USER_TYPE="MICROSOFT", COST_MICROS=18000),
    ]
    with api_client(tmp_path / "reports.db", fake) as client:
        client.post(SYNC, json=WINDOW.model_dump(mode="json"))
        result = client.post("/reports/run", json=definition(limit=1)).json()
        assert result["total_groups"] == 2 and len(result["groups"]) == 1
        assert result["totals"]["recorded_cost_usd"] == "0.024"
        assert result["coverage"]["unpriced_response_rows"] == 1
        personal = {"Authorization": f"Bearer {PERSONAL}"}
        own = client.post("/me/reports/run", json=definition(), headers=personal)
        assert own.status_code == 200
        assert own.json()["totals"]["recorded_cost_usd"] == "0.006"
        assert own.headers["cache-control"] == "private, no-store"
        filtered = client.post("/reports/run", json=definition(application_ids=["app-2"])).json()
        assert filtered["totals"]["recorded_cost_usd"] is None
        assert filtered["matched_rows"] == 1
        assert client.post("/reports/run", json=definition(), headers=personal).status_code == 401
        assert (
            client.post(
                "/me/reports/run",
                json=definition(source_id="ungranted"),
                headers=personal,
            ).status_code
            == 403
        )


def test_saved_views_have_revisions_permissions_and_persistence(tmp_path: Path) -> None:
    path = tmp_path / "views.db"
    fake = FakeSemoss()
    personal = {"Authorization": f"Bearer {PERSONAL}"}
    with api_client(path, fake) as client:
        shared = client.put("/report-views/shared", json=definition())
        assert shared.status_code == 200, shared.text
        assert shared.json()["version"] == 1
        assert (
            client.put("/report-views/no", json=definition(), headers=personal).status_code == 401
        )
        own = client.put("/me/report-views/mine", json=definition(), headers=personal)
        assert own.status_code == 200, own.text
        available = client.get("/me/report-views", headers=personal).json()
        assert {view["visibility"] for view in available} == {"personal", "shared"}
        assert (
            client.put("/me/report-views/mine", json=definition(), headers=personal).status_code
            == 409
        )
        assert (
            client.put(
                "/me/report-views/mine?expected_version=1",
                json=definition(group_by="model"),
                headers=personal,
            ).json()["version"]
            == 2
        )
    with api_client(path, fake) as client:
        available = client.get("/me/report-views", headers=personal).json()
        assert next(view for view in available if view["id"] == "mine")["version"] == 2
        assert (
            client.delete("/me/report-views/mine?expected_version=1", headers=personal).status_code
            == 409
        )
        assert (
            client.delete("/me/report-views/mine?expected_version=2", headers=personal).status_code
            == 200
        )


def test_demo_report_builder_is_synthetic_and_views_are_personal(tmp_path: Path) -> None:
    with TestClient(create_demo_app(database_path=tmp_path / "demo.db")) as client:
        assert client.get("/reports").status_code == 200
        assert client.get("/reports.js").status_code == 200
        settings = definition(
            source_id="synthetic", window={"start": "2026-12-01", "end": "2026-12-15"}
        )
        assert client.post("/demo/reports/run", json=settings).status_code == 401
        client.post("/demo/persona/alice")
        response = client.post("/demo/reports/run", json=settings)
        assert response.status_code == 200, response.text
        assert response.json()["synthetic"] is True
        assert response.json()["matched_rows"] > 0
        assert client.put("/demo/report-views/personal/one", json=settings).status_code == 200
        assert client.put("/demo/report-views/shared/team", json=settings).status_code == 401
        client.post("/demo/pricing/session")
        assert client.put("/demo/report-views/shared/team", json=settings).status_code == 200
        client.post("/demo/persona/bob")
        views = client.get("/demo/report-views").json()
        assert [view["id"] for view in views] == ["team"]
        assert (
            client.delete("/demo/report-views/personal/one?expected_version=1").status_code == 404
        )
        assert client.post("/demo/reports/run", json=definition()).status_code == 422
