"""Exercise the six connected workflows using private local test-account files."""

import argparse
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from pydantic import SecretStr

from semoss_cost.platform_client import PlatformClient, PlatformSettings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8767")
    parser.add_argument("--runtime", type=Path, default=Path("data/instance"))
    parser.add_argument("--seed-validation-controls", action="store_true")
    args = parser.parse_args()
    parsed = urlsplit(args.url)
    if (
        parsed.scheme != "http"
        or parsed.hostname != "127.0.0.1"
        or not parsed.port
        or parsed.username
        or parsed.password
        or parsed.path
        or parsed.query
        or parsed.fragment
    ):
        parser.error("This local acceptance script only permits http://127.0.0.1:<port>")
    accounts = {
        name: json.loads((args.runtime / f"{name}.json").read_text())
        for name in ("admin", "reader")
    }
    engines = json.loads((args.runtime / "smoke-engines.json").read_text())
    today = datetime.now(UTC).date()
    window = {
        "start": today.replace(day=1).isoformat(),
        "end": (today + timedelta(days=1)).isoformat(),
    }
    month_end = (today.replace(day=28) + timedelta(days=4)).replace(day=1)
    clients: dict[str, httpx.Client] = {}
    identities: dict[str, dict[str, str]] = {}
    try:
        for name, credentials in accounts.items():
            client = httpx.Client(
                base_url=args.url, trust_env=False, follow_redirects=False, timeout=90
            )
            clients[name] = client
            login = client.post(
                "/platform/login",
                json={
                    "username": credentials["username"],
                    "password": credentials["password"],
                },
            )
            login.raise_for_status()
            session = login.json()
            identities[name] = session["identity"]
            client.headers.update({"X-Cost-CSRF": session["csrf"], "Origin": args.url})
            assert session["is_admin"] == (name == "admin")
        admin, reader = clients["admin"], clients["reader"]
        configured = admin.get("/platform/controls")
        configured.raise_for_status()
        if args.seed_validation_controls:
            if configured.json()["version"] != 0:
                raise RuntimeError(
                    "Refusing to overwrite existing controls; rerun without the seed flag"
                )
            definition = {
                "change_note": "LOCAL VALIDATION ASSUMPTIONS ONLY - replace before financial use",
                "rates": [
                    {
                        "resource_id": engine,
                        "kind": "database",
                        "unit": "request",
                        "price": "0.01",
                        "note": "VALIDATION ONLY: variable per-query fee, excluding fixed hosting",
                    }
                    for engine in engines.values()
                ],
                "pools": [
                    {
                        "id": "validation-host",
                        "name": "VALIDATION ONLY: fixed hosting",
                        "monthly_usd": "31",
                        "method": "requests",
                        "group_by": "user",
                    }
                ],
                "budgets": [
                    {
                        "id": "validation-reader",
                        "name": "VALIDATION ONLY: personal query budget",
                        "scope": {
                            "kind": "user",
                            "id": identities["reader"]["user_id"],
                            "login_type": identities["reader"]["login_type"],
                        },
                        "window": {"start": window["start"], "end": month_end.isoformat()},
                        "amount_usd": "0.02",
                        "basis": "usage_estimate",
                    }
                ],
            }
            saved = admin.put("/platform/controls?expected_version=0", json=definition)
            saved.raise_for_status()
        for name, credentials in accounts.items():
            native = PlatformClient(
                PlatformSettings(
                    base_url="https://localhost:8443/Monolith",
                    ca_file=args.runtime / "readiness-ca.pem",
                )
            )
            try:
                native.login(credentials["username"], SecretStr(credentials["password"]))
                native.pixel(
                    f"SqlQuery(database=[{json.dumps(engines[name])}],"
                    'query=["SELECT 1 AS COST_FRAMEWORK_ACCEPTANCE"],limit=[1]);'
                )
                native.logout()
            finally:
                native.close()
        for kind in ("model", "database"):
            imported = admin.post(
                f"/platform/sync/{kind}",
                json={
                    "window": window,
                    "include_open_day": True,
                },
            )
            imported.raise_for_status()
        all_usage = admin.post("/platform/usage?scope=shared", json={"window": window})
        all_usage.raise_for_status()
        mine = reader.post("/platform/usage", json={"window": window})
        mine.raise_for_status()
        events = mine.json()["events"]
        assert events and all(
            row["event"]["user_id"] == identities["reader"]["user_id"]
            and row["event"]["login_type"] == identities["reader"]["login_type"]
            for row in events
        )
        assert (
            reader.post("/platform/usage?scope=shared", json={"window": window}).status_code == 403
        )
        assert reader.get("/platform/controls").status_code == 403
        other = next(
            row
            for row in all_usage.json()["events"]
            if row["event"]["user_id"] == identities["admin"]["user_id"]
        )["event"]
        assert reader.get(f"/platform/trace/{other['kind']}/{other['event_id']}").status_code == 404
        trace = reader.get(f"/platform/trace/database/{events[0]['event']['event_id']}")
        trace.raise_for_status()
        assert trace.json()["valuation"]["basis"] == "usage_estimate"
        assert (
            trace.json()["valuation"]["rate"] and trace.json()["valuation"]["controls_version"] > 0
        )
        print("PASS 1-3: real identities, isolated reports, cost traces and actual query metadata")
        allocation = admin.post("/platform/allocations?scope=shared", json=window)
        allocation.raise_for_status()
        result = allocation.json()
        assert sum((Decimal(row["amount_usd"]) for row in result["shares"]), Decimal(0)) + Decimal(
            result["unallocated_usd"]
        ) == Decimal(result["pool_total_usd"])
        assert admin.get(f"/platform/allocation-runs/{result['run_id']}").status_code == 200
        own_allocation = reader.post("/platform/allocations", json=window)
        own_allocation.raise_for_status()
        assert "pool_total_usd" not in own_allocation.json()
        print("PASS 4: shared-cost conservation, persisted audit and personal allocation scoping")
        evaluation = admin.post("/platform/budgets/evaluate")
        evaluation.raise_for_status()
        before = reader.get("/platform/alerts").json()
        admin.post("/platform/budgets/evaluate").raise_for_status()
        after = reader.get("/platform/alerts").json()
        assert before and {item["id"] for item in before} == {item["id"] for item in after}
        assert all(item["scope"]["id"] == identities["reader"]["user_id"] for item in after)
        print("PASS 5: persisted, scoped, deduplicated in-app budget alerts")
        forecast = admin.post(
            "/platform/forecast",
            json={
                "start": today.isoformat(),
                "days": 30,
                "users": 2,
                "future_users": 4,
                "usage_growth_percent": "25",
                "pool_ids": ["validation-host"],
                "lines": [
                    {
                        "kind": "database",
                        "resource_id": engines["reader"],
                        "requests_per_user_day": "10",
                    }
                ],
            },
        )
        forecast.raise_for_status()
        projected = forecast.json()["projection"]
        assert projected["prediction_interval"] is None
        assert Decimal(projected["scenario_variable_usd"]) == Decimal("15")
        assert Decimal(projected["baseline_variable_usd"]) == Decimal("6")
        assert forecast.json()["backtest"]["status"] == "insufficient_history"
        print("PASS 6: workload growth, separate fixed costs and insufficient-history backtest")
        repeated = admin.post(
            "/platform/sync/database",
            json={
                "window": window,
                "include_open_day": True,
            },
        )
        repeated.raise_for_status()
        assert repeated.json()["updated"] == 0
        assert repeated.json()["unchanged"] >= 6
        print("PASS: repeat sync preserves valuations; no model-provider calls or invoices used")
        print(
            "Validation pricing is illustrative, not measured cloud or local infrastructure cost."
        )
        for client in clients.values():
            client.delete("/platform/session").raise_for_status()
            assert client.get("/platform/session").status_code == 401
        print("PASS: both cost-workspace sessions signed out")
    finally:
        for client in clients.values():
            client.close()


if __name__ == "__main__":
    main()
