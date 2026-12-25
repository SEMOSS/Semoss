import json
from pathlib import Path
from typing import Any

import httpx
from aws_fakes import REGION, FakeClient, FakeSession, hourly, utc
from fastapi.testclient import TestClient
from test_platform_api import NOW, ORIGIN, FakeSemoss, login

from semoss_cost.aws_prices import PriceCatalog, save_catalog
from semoss_cost.aws_usage import AwsSettings
from semoss_cost.platform import create_platform_app
from semoss_cost.platform_client import PlatformSettings

WINDOW = {"start": "2026-12-01", "end": "2026-12-02"}


def catalog(*entries: dict[str, Any]) -> PriceCatalog:
    return PriceCatalog.model_validate({"retrieved_at": "2026-12-01T00:00:00Z", "entries": entries})


def price(service: str, key: str, unit: str, usd: str) -> dict[str, Any]:
    return {
        "offer": "AmazonEC2",
        "service": service,
        "key": key,
        "region": REGION,
        "unit": unit,
        "tiers": [{"from_quantity": "0", "usd": usd}],
    }


def aws_session(hours: int = 24) -> FakeSession:
    return FakeSession(
        ec2=FakeClient(
            describe_instances=[
                {
                    "Reservations": [
                        {"Instances": [{"InstanceId": "i-1", "InstanceType": "m5.large"}]}
                    ]
                }
            ],
            describe_volumes=[],
        ),
        cloudwatch=FakeClient(
            get_metric_statistics=lambda **request: {"Datapoints": hourly(utc(2026, 12, 1), hours)}
        ),
    )


def app_with(
    tmp_path: Path,
    *,
    aws: AwsSettings | None,
    session: FakeSession | None = None,
    upstream: FakeSemoss | None = None,
) -> Any:
    return create_platform_app(
        enabled=True,
        database_path=tmp_path / "ledger.db",
        settings=PlatformSettings(base_url="https://semoss.example/Monolith"),
        transport=httpx.MockTransport(upstream or FakeSemoss()),
        now=lambda: NOW,
        aws=aws,
        aws_session=session,
    )


def enabled(tmp_path: Path, **changes: Any) -> AwsSettings:
    file = tmp_path / "prices.json"
    save_catalog(catalog(price("ec2", "m5.large|linux", "hour", "0.25")), file)
    return AwsSettings(enabled=True, regions=[REGION], price_file=file, **changes)


def test_aws_is_off_unless_enabled_and_admin_only(tmp_path: Path) -> None:
    with TestClient(app_with(tmp_path, aws=AwsSettings()), base_url=ORIGIN) as client:
        assert client.get("/platform/aws/status").status_code == 401
        admin = login(client, "alice")
        assert (
            client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).status_code
            == 404
        )
        assert client.post("/platform/aws/estimates", json=WINDOW, headers=admin).status_code == 404
        prices = catalog().model_dump(mode="json")
        assert client.post("/platform/aws/prices", json=prices, headers=admin).status_code == 404
        assert client.get("/platform/aws/status").json() == {"enabled": False}
        reader = login(client, "bob")
        assert client.get("/platform/aws/status").status_code == 403
        assert (
            client.post("/platform/aws/sync", json={"window": WINDOW}, headers=reader).status_code
            == 403
        )


def test_sync_estimate_and_allocate_aws_usage_across_users(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    upstream.model_rows = [
        {
            "MESSAGE_ID": f"m-{user}-{index}",
            "MESSAGE_TYPE": "RESPONSE",
            "MODEL_ID": "model",
            "TIME": "2026-12-01 01:00:00",
            "USER_ID": user,
            "USER_TYPE": "NATIVE",
            "TOKENS": 10,
        }
        for user, count in (("alice", 1), ("bob", 3))
        for index in range(count)
    ]
    app = app_with(tmp_path, aws=enabled(tmp_path), session=aws_session(), upstream=upstream)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        status = client.get("/platform/aws/status").json()
        assert status["enabled"] is True and status["regions"] == [REGION]
        assert status["prices"]["entries"] == 1 and status["last_sync_at"] is None
        synced = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin)
        assert synced.status_code == 200, synced.text
        body = synced.json()
        steps = body.pop("steps")
        assert body == {
            "lines": 1,
            "priced_lines": 1,
            "unpriced_lines": 0,
            "complete": True,
            "not_reached": [],
            "notes": [],
        }
        assert steps and {item["state"] for item in steps} == {"read"}
        estimate = client.post("/platform/aws/estimates", json=WINDOW, headers=admin).json()
        assert estimate["totals"] == {"ec2": {"known_usd": "6.000000", "unpriced_lines": 0}}
        assert estimate["days_with_estimates"] == 1 and estimate["days_in_window"] == 1
        assert "not an invoice" in estimate["notes"][0]
        assert any("Savings Plan or reservation" in note for note in estimate["notes"])
        assert not any("Bedrock is estimated" in note for note in estimate["notes"])
        [line] = estimate["lines"]
        assert line["resource_id"] == "i-1" and "24 running hours" in line["formula"]
        assert client.get("/platform/aws/status").json()["days_covered"] == ["2026-12-01"] * 2

        for kind in ("model", "database"):
            assert (
                client.post(
                    f"/platform/sync/{kind}", json={"window": WINDOW}, headers=admin
                ).status_code
                == 200
            )
        shared = client.post(
            "/platform/allocations?scope=shared", json=WINDOW, headers=admin
        ).json()
        assert shared["pool_total_usd"] == "6.000000" and shared["unallocated_usd"] == "0"
        amounts = {
            (share["scope"]["id"], share["pool_id"]): share["amount_usd"]
            for share in shared["shares"]
        }
        # By request count: alice has 1 model + 1 database event, bob has 3 + 1.
        assert amounts == {("alice", "aws-ec2"): "2.000000", ("bob", "aws-ec2"): "4.000000"}
        assert shared["warnings"] == []

        reader = login(client, "bob")
        mine = client.post("/platform/allocations", json=WINDOW, headers=reader).json()
        assert [share["scope"]["id"] for share in mine["shares"]] == ["bob"]
        assert "pool_total_usd" not in mine


def test_partial_coverage_and_unpriced_lines_are_called_out(tmp_path: Path) -> None:
    upstream = FakeSemoss()
    upstream.model_rows = [
        {
            "MESSAGE_ID": "m-1",
            "MESSAGE_TYPE": "RESPONSE",
            "MODEL_ID": "model",
            "TIME": "2026-12-01 01:00:00",
            "USER_ID": "bob",
            "USER_TYPE": "NATIVE",
            "TOKENS": 10,
        }
    ]
    two_days = {"start": "2026-12-01", "end": "2026-12-03"}
    app = app_with(tmp_path, aws=enabled(tmp_path), session=aws_session(5), upstream=upstream)
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert (
            client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).status_code
            == 200
        )
        client.post("/platform/sync/model", json={"window": two_days}, headers=admin)
        run = client.post("/platform/allocations?scope=shared", json=two_days, headers=admin).json()
        assert run["warnings"] == [
            "AWS usage estimates cover 1 of 2 days in this window; "
            "sync AWS usage for the remaining days."
        ]
        assert run["pool_total_usd"] == "1.250000"


def test_sync_refuses_without_prices_or_for_an_open_window(tmp_path: Path) -> None:
    bare = AwsSettings(enabled=True, regions=[REGION])
    with TestClient(app_with(tmp_path, aws=bare, session=aws_session()), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        none = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin)
        assert none.status_code == 409 and "price catalog" in none.json()["detail"]
        uploaded = catalog(price("ec2", "m5.large|linux", "hour", "0.5")).model_dump(mode="json")
        assert client.post("/platform/aws/prices", json=uploaded, headers=admin).json() == {
            "entries": 1,
            "sources": 0,
        }
        assert (
            client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).status_code
            == 200
        )
        estimate = client.post("/platform/aws/estimates", json=WINDOW, headers=admin).json()
        assert estimate["totals"]["ec2"]["known_usd"] == "12.000000"
        open_window = {"start": "2026-12-03", "end": "2026-12-04"}
        refused = client.post("/platform/aws/sync", json={"window": open_window}, headers=admin)
        assert refused.status_code == 422


def test_price_api_refresh_merges_prices_and_reports_failures(tmp_path: Path) -> None:
    document = {
        "product": {
            "sku": "s3std",
            "productFamily": "Storage",
            "attributes": {
                "regionCode": REGION,
                "volumeType": "Standard",
                "usagetype": "UGW1-TimedStorage-ByteHrs",
            },
        },
        "terms": {
            "OnDemand": {
                "s3std.T": {
                    "priceDimensions": {
                        "r": {
                            "unit": "GB-Mo",
                            "beginRange": "0",
                            "pricePerUnit": {"USD": "0.039"},
                        }
                    }
                }
            }
        },
    }

    def get_products(**request: Any) -> dict[str, Any]:
        if request["ServiceCode"] == "AmazonS3":
            return {"PriceList": [json.dumps(document)]}
        if request["ServiceCode"] == "AmazonRDS":
            raise RuntimeError("endpoint unreachable")
        return {"PriceList": []}

    session = aws_session()
    session.clients["pricing"] = FakeClient(get_products=get_products)
    settings = enabled(tmp_path, price_api=True)
    with TestClient(app_with(tmp_path, aws=settings, session=session), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        synced = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()
        assert synced["notes"] == [
            f"Price List API for AmazonRDS in {REGION} failed: the call failed"
        ]
        status = client.get("/platform/aws/status").json()
        assert status["prices"]["entries"] == 2  # file price plus the refreshed S3 price
        assert ("pricing", "us-east-1") in session.requested


def test_unreachable_price_api_keeps_the_stored_catalog(tmp_path: Path) -> None:
    session = aws_session()
    session.clients["pricing"] = RuntimeError("no route")
    settings = enabled(tmp_path, price_api=True)
    with TestClient(app_with(tmp_path, aws=settings, session=session), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        synced = client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()
        assert synced["notes"] == ["Price List API unavailable: the call failed"]
        assert synced["priced_lines"] == 1


def many_instances(count: int) -> FakeSession:
    instances = [{"InstanceId": f"i-{n:04d}", "InstanceType": "m5.large"} for n in range(count)]
    return FakeSession(
        ec2=FakeClient(
            describe_instances=[{"Reservations": [{"Instances": instances}]}], describe_volumes=[]
        ),
        cloudwatch=FakeClient(
            get_metric_statistics=lambda **request: {"Datapoints": hourly(utc(2026, 12, 1), 24)}
        ),
    )


def test_a_long_list_of_lines_says_it_was_cut_and_the_next_page_can_be_read(
    tmp_path: Path,
) -> None:
    app = app_with(tmp_path, aws=enabled(tmp_path), session=many_instances(620))
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        assert (
            client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin).json()[
                "lines"
            ]
            == 620
        )
        first = client.post("/platform/aws/estimates", json=WINDOW, headers=admin).json()
        assert (first["total_lines"], first["returned_lines"], first["offset"]) == (620, 500, 0)
        assert first["truncated"] is True and first["next_offset"] == 500
        assert "lines 1-500 of 620" in first["page_note"]
        assert first["totals"]["ec2"]["known_usd"] == "3720.000000"  # all 620, not the first 500
        second = client.post(
            "/platform/aws/estimates", json={**WINDOW, "offset": 500}, headers=admin
        ).json()
        assert (second["returned_lines"], second["truncated"], second["next_offset"]) == (
            120,
            False,
            None,
        )
        assert "lines 501-620 of 620" in second["page_note"]
        assert {line["resource_id"] for line in first["lines"] + second["lines"]} == {
            f"i-{n:04d}" for n in range(620)
        }
        assert (
            client.post(
                "/platform/aws/estimates", json={**WINDOW, "offset": -1}, headers=admin
            ).status_code
            == 422
        )


def test_a_short_list_of_lines_is_not_marked_cut(tmp_path: Path) -> None:
    app = app_with(tmp_path, aws=enabled(tmp_path), session=aws_session())
    with TestClient(app, base_url=ORIGIN) as client:
        admin = login(client, "alice")
        client.post("/platform/aws/sync", json={"window": WINDOW}, headers=admin)
        reply = client.post("/platform/aws/estimates", json=WINDOW, headers=admin).json()
        assert (reply["truncated"], reply["next_offset"], reply["page_note"]) == (False, None, None)
        assert (reply["total_lines"], reply["returned_lines"]) == (1, 1)


def test_call_matching_without_a_log_group_names_the_setting_that_turns_it_on(
    tmp_path: Path,
) -> None:
    body = {"window": WINDOW}
    with TestClient(app_with(tmp_path, aws=AwsSettings()), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        off = client.post("/platform/aws/bedrock-calls", json=body, headers=admin)
        assert off.status_code == 404 and "SEMOSS_COST_AWS_ENABLED=true" in off.json()["detail"]
    other = tmp_path / "on"
    other.mkdir()
    with TestClient(app_with(other, aws=enabled(other)), base_url=ORIGIN) as client:
        admin = login(client, "alice")
        missing = client.post("/platform/aws/bedrock-calls", json=body, headers=admin)
        assert missing.status_code == 404
        assert "SEMOSS_COST_AWS_BEDROCK_LOG_GROUP" in missing.json()["detail"]
