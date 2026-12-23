import sqlite3
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from semoss_cost.aws_prices import PriceCatalog
from semoss_cost.aws_usage import AwsCollection, AwsDayLine
from semoss_cost.cloud import (
    CloudCollection,
    CloudDayLine,
    CloudId,
    estimate_pools,
    totals_by_service,
)
from semoss_cost.operations_ledger import OperationsLedger
from semoss_cost.semoss_usage import SyncWindow

WINDOW = SyncWindow(start=date(2026, 12, 1), end=date(2026, 12, 2))


def aws_line(service: str, resource: str, usd: str | None) -> AwsDayLine:
    return AwsDayLine(
        day=date(2026, 12, 1),
        service=service,
        component="c",
        resource_id=resource,
        region="us-east-1",
        quantity=Decimal(1),
        unit="u",
        amount_usd=None if usd is None else Decimal(usd),
        formula="f",
    )


def other_line(cloud: CloudId, service: str, resource: str, usd: str) -> CloudDayLine:
    return CloudDayLine(
        cloud=cloud,
        day=date(2026, 12, 1),
        service=service,
        component="c",
        resource_id=resource,
        region="somewhere",
        quantity=Decimal(1),
        unit="u",
        amount_usd=Decimal(usd),
        formula="f",
    )


def test_each_cloud_keeps_its_own_lines_even_when_the_keys_are_the_same(tmp_path: Path) -> None:
    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    ledger.save_cloud_lines(
        "aws", WINDOW, CloudCollection(lines=[other_line("aws", "vm", "r1", "1")])
    )
    ledger.save_cloud_lines(
        "azure", WINDOW, CloudCollection(lines=[other_line("azure", "vm", "r1", "2")])
    )
    assert [line.amount_usd for line in ledger.cloud_lines("aws", WINDOW, CloudDayLine)] == [
        Decimal(1)
    ]
    assert [line.amount_usd for line in ledger.cloud_lines("azure", WINDOW, CloudDayLine)] == [
        Decimal(2)
    ]
    # syncing one cloud again never touches the other's days
    ledger.save_cloud_lines("aws", WINDOW, CloudCollection(lines=[]))
    assert ledger.cloud_lines("aws", WINDOW, CloudDayLine) == []
    assert len(ledger.cloud_lines("azure", WINDOW, CloudDayLine)) == 1
    assert ledger.cloud_status("gcp")["last_sync_at"] is None
    assert ledger.cloud_status("azure")["days_covered"] == ["2026-12-01", "2026-12-01"]


def test_a_catalog_is_stored_per_cloud(tmp_path: Path) -> None:
    ledger = OperationsLedger(tmp_path / "ledger.db")
    ledger.initialize()
    assert ledger.cloud_catalog_json("aws") is None
    ledger.save_cloud_catalog_json("azure", '{"x": 1}')
    assert ledger.cloud_catalog_json("azure") == '{"x": 1}'
    assert ledger.cloud_catalog_json("aws") is None and ledger.aws_catalog() is None
    ledger.save_aws_catalog(PriceCatalog(retrieved_at=datetime(2026, 12, 1, tzinfo=UTC)))
    assert ledger.aws_catalog() is not None
    assert ledger.cloud_catalog_json("azure") == '{"x": 1}'


def test_rows_an_earlier_version_kept_in_the_aws_tables_are_adopted_once(tmp_path: Path) -> None:
    path = tmp_path / "ledger.db"
    OperationsLedger(path).initialize()  # made by this version, then given the old tables
    old = aws_line("ec2", "i-1", "3")
    legacy = old.model_dump_json(exclude={"cloud"})  # rows written before a line had a cloud
    with sqlite3.connect(path) as db:
        db.executescript(
            """
            CREATE TABLE aws_price_catalog (
                id INTEGER PRIMARY KEY CHECK (id = 1), payload TEXT NOT NULL,
                updated_at TEXT NOT NULL);
            CREATE TABLE aws_lines (
                day TEXT NOT NULL, service TEXT NOT NULL, component TEXT NOT NULL,
                resource_id TEXT NOT NULL, region TEXT NOT NULL, payload TEXT NOT NULL,
                PRIMARY KEY (day, service, component, resource_id, region));
            CREATE TABLE aws_syncs (
                id TEXT PRIMARY KEY, completed_at TEXT NOT NULL, window TEXT NOT NULL,
                result TEXT NOT NULL);
            """
        )
        db.execute("INSERT INTO aws_lines VALUES (?,?,?,?,?,?)", (*old.key, legacy))
        db.execute(
            "INSERT INTO aws_syncs VALUES ('s1', '2026-12-01T00:00:00+00:00', ?, "
            '\'{"lines": 1, "complete": true, "notes": []}\')',
            (WINDOW.model_dump_json(),),
        )
        db.execute(
            "INSERT INTO aws_price_catalog VALUES (1, ?, '2026-12-01T00:00:00+00:00')",
            (PriceCatalog(retrieved_at=datetime(2026, 12, 1, tzinfo=UTC)).model_dump_json(),),
        )
    ledger = OperationsLedger(path)
    ledger.initialize()
    assert [(line.service, line.resource_id, line.cloud) for line in ledger.aws_lines(WINDOW)] == [
        ("ec2", "i-1", "aws")
    ]
    assert ledger.aws_status()["last_result"] == {"lines": 1, "complete": True, "notes": []}
    assert ledger.aws_catalog() is not None
    # the next sync replaces the day; opening the ledger again must not bring the old row back
    ledger.save_aws_lines(WINDOW, AwsCollection(lines=[aws_line("ec2", "i-2", "4")]))
    again = OperationsLedger(path)
    again.initialize()
    assert [line.resource_id for line in again.aws_lines(WINDOW)] == ["i-2"]
    with sqlite3.connect(path) as db:
        # the old tables are left as they were
        assert db.execute("SELECT COUNT(*) FROM aws_lines").fetchone()[0] == 1


def test_pools_are_named_for_their_cloud_and_skip_excluded_services() -> None:
    lines = [
        other_line("azure", "vm", "r1", "5"),
        other_line("azure", "openai", "r2", "7"),
        CloudDayLine(
            cloud="azure",
            day=date(2026, 12, 1),
            service="disk",
            component="c",
            resource_id="d1",
            region="somewhere",
            quantity=Decimal(1),
            unit="u",
            formula="f",
        ),
    ]
    pools, warnings = estimate_pools(lines, "azure", "Azure", frozenset({"openai"}))
    assert [(pool.id, pool.name, amount) for pool, amount in pools] == [
        ("azure-vm", "Azure vm usage estimate", Decimal("5.000000"))
    ]
    assert warnings == ["azure-disk: 1 estimate lines have no price and are excluded."]
    assert totals_by_service(lines)["openai"] == (Decimal(7), 0)


def test_an_aws_line_keeps_its_cloud_and_still_reads_a_row_stored_without_one() -> None:
    line = aws_line("s3", "bucket", "1")
    assert line.cloud == "aws"
    assert AwsDayLine.model_validate_json(line.model_dump_json(exclude={"cloud"})).cloud == "aws"
