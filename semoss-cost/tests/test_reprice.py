from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from test_cost_controls import WINDOW, event, rate
from test_platform_api import ORIGIN, FakeSemoss, app_at, login

from semoss_cost.costing import ControlSettings, ResourceRate, StoredControls
from semoss_cost.ledger import ImportConflict
from semoss_cost.operations_ledger import OperationsLedger

SOURCE = "local"
PIXEL = "https://example/engine/runPixel"
DAY = type(WINDOW)(start="2026-12-01", end="2026-12-02")


def ledger_with(
    tmp_path: Path, rates: list[ResourceRate]
) -> tuple[OperationsLedger, StoredControls]:
    ledger = OperationsLedger(tmp_path / "cost.db")
    ledger.initialize()
    saved = ledger.save_controls(ControlSettings(change_note="Initial", rates=rates), 0, "admin")
    return ledger, saved


def import_db_events(
    ledger: OperationsLedger, controls: StoredControls, *ids: str, **more: Any
) -> None:
    ledger.import_events(
        SOURCE, PIXEL, "UTC", "database", DAY, [event(i, **more) for i in ids], controls
    )


def save_rates(ledger: OperationsLedger, version: int, *rates: ResourceRate) -> StoredControls:
    return ledger.save_controls(
        ControlSettings(change_note="Rates", rates=list(rates)), version, "admin"
    )


def amounts(ledger: OperationsLedger) -> dict[str, Decimal | None]:
    return {
        item.event.event_id: item.valuation.amount_usd
        for item in ledger.cost_events(SOURCE, WINDOW)
    }


def test_rates_saved_after_the_first_import_do_not_reach_old_events_by_a_resync(
    tmp_path: Path,
) -> None:
    # The day-one mistake: import first, set rates afterwards. A re-sync reports "unchanged".
    ledger, first = ledger_with(tmp_path, [])
    import_db_events(ledger, first, "a", "b")
    second = save_rates(ledger, 1, rate("0.05"))
    again = ledger.import_events(
        SOURCE, PIXEL, "UTC", "database", DAY, [event("a"), event("b")], second
    )
    assert again["unchanged"] == 2
    assert amounts(ledger) == {"a": None, "b": None}


def test_a_preview_changes_nothing_and_says_what_applying_would_do(tmp_path: Path) -> None:
    ledger, first = ledger_with(tmp_path, [])
    import_db_events(ledger, first, "a", "b")
    second = save_rates(ledger, 1, rate("0.05"))
    preview = ledger.reprice(SOURCE, WINDOW, None, "unpriced", second, apply=False, run_by="admin")
    assert (preview.applied, preview.changed, preview.run_id) == (False, False, None)
    assert (
        preview.events_in_window == 2 and preview.events_changed == 2 and preview.newly_priced == 2
    )
    assert preview.estimated_usd_before == 0 and preview.estimated_usd_after == Decimal("0.10")
    assert preview.still_unpriced == 0
    assert amounts(ledger) == {"a": None, "b": None}
    assert ledger.reprice_runs(SOURCE) == []


def test_applying_prices_the_events_keeps_the_old_valuation_and_records_the_run(
    tmp_path: Path,
) -> None:
    ledger, first = ledger_with(tmp_path, [])
    import_db_events(ledger, first, "a", "b")
    second = save_rates(ledger, 1, rate("0.05"))
    done = ledger.reprice(SOURCE, WINDOW, None, "unpriced", second, apply=True, run_by="alice")
    assert done.applied and done.changed and done.run_id and done.newly_priced == 2
    assert amounts(ledger) == {"a": Decimal("0.05"), "b": Decimal("0.05")}
    stored = ledger.cost_events(SOURCE, WINDOW)[0]
    assert stored.valuation.controls_version == 2 and stored.valuation.rate is not None
    # The earlier (unpriced) valuation of each event is kept under the run id.
    with ledger._db() as db:
        kept = db.execute(
            "SELECT payload FROM cost_event_revisions WHERE sync_id=?", (done.run_id,)
        ).fetchall()
    assert len(kept) == 2 and all('"unavailable"' in row["payload"] for row in kept)
    runs = ledger.reprice_runs(SOURCE)
    assert len(runs) == 1
    assert runs[0]["run_by"] == "alice" and runs[0]["controls_version"] == 2
    assert runs[0]["mode"] == "unpriced" and runs[0]["run_id"] == done.run_id
    # A second run has nothing left to do.
    again = ledger.reprice(SOURCE, WINDOW, None, "unpriced", second, apply=True, run_by="alice")
    # ...and applying again with nothing to change writes nothing and records no run
    assert again.events_changed == 0 and again.run_id is None and again.applied
    assert not again.changed
    assert len(ledger.reprice_runs(SOURCE)) == 1


def test_the_default_mode_leaves_events_that_already_have_a_price_alone(tmp_path: Path) -> None:
    ledger, first = ledger_with(tmp_path, [rate("0.01")])
    import_db_events(ledger, first, "old")
    second = save_rates(ledger, 1, rate("0.50"))
    import_db_events(ledger, second, "new")
    ledger.reprice(SOURCE, WINDOW, None, "unpriced", second, apply=True, run_by="admin")
    assert amounts(ledger) == {"new": Decimal("0.50"), "old": Decimal("0.01")}
    changed = ledger.reprice(SOURCE, WINDOW, None, "all", second, apply=True, run_by="admin")
    assert changed.repriced == 1 and changed.newly_priced == 0
    assert changed.estimated_usd_before == Decimal("0.51")
    assert changed.estimated_usd_after == Decimal("1.00")
    assert amounts(ledger) == {"new": Decimal("0.50"), "old": Decimal("0.50")}


def test_a_removed_rate_never_turns_a_priced_event_back_into_unpriced(tmp_path: Path) -> None:
    ledger, first = ledger_with(tmp_path, [rate("0.01")])
    import_db_events(ledger, first, "a")
    removed = save_rates(ledger, 1)
    result = ledger.reprice(SOURCE, WINDOW, None, "all", removed, apply=True, run_by="admin")
    assert result.events_changed == 0 and result.kept_without_rate == 1
    assert result.still_unpriced == 0
    assert amounts(ledger) == {"a": Decimal("0.01")}


def test_a_cost_semoss_recorded_is_never_repriced(tmp_path: Path) -> None:
    ledger, first = ledger_with(tmp_path, [])
    ledger.import_events(
        SOURCE,
        PIXEL,
        "UTC",
        "model",
        DAY,
        [event("m", kind="model", resource_id="gpt", duration_ms=None, recorded_usd="0.25")],
        first,
    )
    second = save_rates(ledger, 1, rate("9.00", kind="model", resource_id="gpt", unit="request"))
    result = ledger.reprice(SOURCE, WINDOW, None, "all", second, apply=True, run_by="admin")
    assert result.events_changed == 0
    assert amounts(ledger) == {"m": Decimal("0.25")}
    assert ledger.cost_events(SOURCE, WINDOW)[0].valuation.basis == "semoss_recorded_model_cost"


def test_events_with_no_rate_are_listed_by_resource_and_stay_unavailable(tmp_path: Path) -> None:
    ledger, first = ledger_with(tmp_path, [])
    import_db_events(ledger, first, "a", "b")
    ledger.import_events(
        SOURCE, PIXEL, "UTC", "database", DAY, [event("c", resource_id="other-db")], first
    )
    second = save_rates(ledger, 1, rate("0.05"))
    result = ledger.reprice(SOURCE, WINDOW, None, "unpriced", second, apply=False, run_by="admin")
    assert result.newly_priced == 2 and result.still_unpriced == 1
    assert [(r.kind, r.resource_id, r.events) for r in result.still_unpriced_resources] == [
        ("database", "other-db", 1)
    ]


def test_the_kind_and_window_limit_what_is_touched(tmp_path: Path) -> None:
    ledger, first = ledger_with(tmp_path, [])
    import_db_events(ledger, first, "a")
    second = save_rates(ledger, 1, rate("0.05"))
    other_day = type(WINDOW)(start="2026-12-05", end="2026-12-06")
    assert (
        ledger.reprice(
            SOURCE, other_day, None, "unpriced", second, apply=True, run_by="admin"
        ).events_in_window
        == 0
    )
    assert (
        ledger.reprice(
            SOURCE, WINDOW, "model", "unpriced", second, apply=True, run_by="admin"
        ).events_in_window
        == 0
    )
    assert amounts(ledger) == {"a": None}


def test_a_large_window_is_read_in_chunks_and_every_event_is_seen(tmp_path: Path) -> None:
    ledger, first = ledger_with(tmp_path, [])
    ledger.REPRICE_CHUNK = 3
    ids = [f"e{n:02d}" for n in range(10)]
    import_db_events(ledger, first, *ids)
    second = save_rates(ledger, 1, rate("0.05"))
    result = ledger.reprice(SOURCE, WINDOW, None, "unpriced", second, apply=True, run_by="admin")
    assert result.events_in_window == 10 and result.newly_priced == 10
    assert set(amounts(ledger).values()) == {Decimal("0.05")}


def test_applying_against_rates_that_changed_meanwhile_is_refused_and_writes_nothing(
    tmp_path: Path,
) -> None:
    ledger, first = ledger_with(tmp_path, [])
    import_db_events(ledger, first, "a")
    stale = save_rates(ledger, 1, rate("0.05"))
    save_rates(ledger, 2, rate("0.07"))
    with pytest.raises(ImportConflict):
        ledger.reprice(SOURCE, WINDOW, None, "unpriced", stale, apply=True, run_by="admin")
    assert amounts(ledger) == {"a": None} and ledger.reprice_runs(SOURCE) == []


def test_applying_resolves_old_budget_alerts_so_they_are_judged_again(tmp_path: Path) -> None:
    ledger, first = ledger_with(tmp_path, [])
    import_db_events(ledger, first, "a")
    second = save_rates(ledger, 1, rate("0.05"))
    with ledger._db() as db:
        db.execute("INSERT INTO budget_alerts VALUES ('x', 'scope', '{}', 0, 2, 0)")
    ledger.reprice(SOURCE, WINDOW, None, "unpriced", second, apply=False, run_by="admin")
    with ledger._db() as db:
        assert db.execute("SELECT resolved FROM budget_alerts").fetchone()[0] == 0
    ledger.reprice(SOURCE, WINDOW, None, "unpriced", second, apply=True, run_by="admin")
    with ledger._db() as db:
        assert db.execute("SELECT resolved FROM budget_alerts").fetchone()[0] == 1


# --- over HTTP ---------------------------------------------------------------------------


def unpriced_model_rows() -> FakeSemoss:
    upstream = FakeSemoss()
    upstream.model_rows = [
        {
            "MESSAGE_ID": name,
            "MESSAGE_TYPE": "RESPONSE",
            "MODEL_ID": "model",
            "TIME": "2026-12-01 01:00:00",
            "USER_ID": "bob",
            "USER_TYPE": "NATIVE",
            "APP_ID": "app-one",
            "TOKENS": 10,
        }
        for name in ("one", "two")
    ]
    return upstream


def put_rates(client: TestClient, auth: dict[str, str], version: int, price: str) -> None:
    definition = ControlSettings(
        change_note="Rates after the first sync",
        rates=[rate(price, kind="model", resource_id="model", unit="request")],
    ).model_dump(mode="json")
    response = client.put(
        f"/platform/controls?expected_version={version}", json=definition, headers=auth
    )
    assert response.status_code == 200, response.text


def test_the_route_previews_then_applies_against_the_previewed_version(tmp_path: Path) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    app = app_at(tmp_path / "ledger.db", unpriced_model_rows())
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        sync = client.post("/platform/sync/model", json={"window": window}, headers=auth)
        assert sync.status_code == 200 and sync.json()["inserted"] == 2
        put_rates(client, auth, 0, "0.05")
        # The day-one case: syncing again changes nothing.
        resync = client.post("/platform/sync/model", json={"window": window}, headers=auth)
        assert resync.json()["unchanged"] == 2
        usage = {"window": window, "group_by": "kind"}
        before = client.post("/platform/usage?scope=shared", json=usage, headers=auth).json()
        assert before["totals"]["unpriced_events"] == 2

        preview = client.post("/platform/reprice", json={"window": window}, headers=auth)
        assert preview.status_code == 200, preview.text
        body = preview.json()
        assert body["applied"] is False and body["changed"] is False
        assert body["controls_version"] == 1
        assert body["newly_priced"] == 2 and body["estimated_usd_after"] == "0.100000"
        unchanged = client.post("/platform/usage?scope=shared", json=usage, headers=auth).json()
        assert unchanged["totals"]["unpriced_events"] == 2

        # Applying needs the version that was previewed.
        missing = client.post(
            "/platform/reprice", json={"window": window, "apply": True}, headers=auth
        )
        assert missing.status_code == 422
        stale = client.post(
            "/platform/reprice",
            json={"window": window, "apply": True, "controls_version": 0},
            headers=auth,
        )
        assert stale.status_code == 409 and "preview again" in stale.text
        put_rates(client, auth, 1, "0.06")
        moved = client.post(
            "/platform/reprice",
            json={"window": window, "apply": True, "controls_version": 1},
            headers=auth,
        )
        assert moved.status_code == 409 and "version 2" in moved.text

        done = client.post(
            "/platform/reprice",
            json={"window": window, "apply": True, "controls_version": 2},
            headers=auth,
        )
        assert done.status_code == 200, done.text
        assert done.json()["applied"] and done.json()["changed"] and done.json()["run_id"]
        assert done.json()["newly_priced"] == 2
        assert any("evaluate budgets again" in note for note in done.json()["notes"])
        after = client.post("/platform/usage?scope=shared", json=usage, headers=auth).json()
        assert after["totals"]["unpriced_events"] == 0
        assert Decimal(after["totals"]["estimated_usd"]) == Decimal("0.12")

        nothing = client.post(
            "/platform/reprice",
            json={"window": window, "apply": True, "controls_version": 2},
            headers=auth,
        ).json()
        assert nothing["events_changed"] == 0 and nothing["run_id"] is None
        assert nothing["applied"] is True and nothing["changed"] is False
        assert nothing["notes"] == [
            "Nothing needed changing, so nothing was written and no run was recorded."
        ]

        runs = client.get("/platform/reprice/runs", headers=auth).json()
        assert len(runs) == 1 and runs[0]["run_by"] == "alice (NATIVE)"
        assert runs[0]["result"]["newly_priced"] == 2


def test_only_an_administrator_can_reprice_or_read_the_runs(tmp_path: Path) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    app = app_at(tmp_path / "ledger.db", unpriced_model_rows())
    with TestClient(app, base_url=ORIGIN) as client:
        bob = login(client, "bob")
        post = client.post("/platform/reprice", json={"window": window}, headers=bob)
        assert post.status_code == 403
        assert client.get("/platform/reprice/runs", headers=bob).status_code == 403
        assert client.post("/platform/reprice", json={"window": window}).status_code in (401, 403)


def test_the_route_says_when_no_rates_exist_or_some_resources_still_have_none(
    tmp_path: Path,
) -> None:
    window = {"start": "2026-12-01", "end": "2026-12-02"}
    app = app_at(tmp_path / "ledger.db", unpriced_model_rows())
    with TestClient(app, base_url=ORIGIN) as client:
        auth = login(client, "alice")
        client.post("/platform/sync/model", json={"window": window}, headers=auth)
        none = client.post("/platform/reprice", json={"window": window}, headers=auth).json()
        assert none["newly_priced"] == 0 and none["still_unpriced"] == 2
        assert any("No rates are saved" in note for note in none["notes"])
        assert none["still_unpriced_resources"] == [
            {"kind": "model", "resource_id": "model", "events": 2}
        ]
        assert any("still have no rate" in note for note in none["notes"])
        # A window longer than 31 days, or an unknown mode, is refused.
        long = {"start": "2026-10-01", "end": "2026-12-02"}
        assert (
            client.post("/platform/reprice", json={"window": long}, headers=auth).status_code == 422
        )
        bad = client.post(
            "/platform/reprice", json={"window": window, "mode": "everything"}, headers=auth
        )
        assert bad.status_code == 422
