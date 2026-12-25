import json
from collections import Counter
from collections.abc import Generator
from datetime import UTC, datetime
from decimal import Decimal
from typing import TypeVar
from uuid import uuid4
from zoneinfo import ZoneInfo

from semoss_cost.allocation import AllocationResult, ExtraPool
from semoss_cost.aws_prices import PriceCatalog
from semoss_cost.aws_usage import AwsCollection, AwsDayLine
from semoss_cost.bigquery_usage import BigQueryCollection, BigQueryDayLine
from semoss_cost.budgets import BudgetAlert
from semoss_cost.cloud import CloudCollection, CloudDayLine, CloudId, cap_notes
from semoss_cost.costing import (
    ControlSettings,
    CostedEvent,
    CostEvent,
    Kind,
    RepriceMode,
    RepriceResult,
    Scope,
    StoredControls,
    UnpricedResource,
    price_event,
    stable_id,
)
from semoss_cost.databricks_usage import DatabricksCollection, DatabricksDayLine
from semoss_cost.days import local_day
from semoss_cost.function_usage import FunctionCollection, FunctionLine
from semoss_cost.ledger import ImportConflict, Ledger, MissingEntity
from semoss_cost.provider_usage import Provider, ProviderCollection, ProviderLine
from semoss_cost.semoss_usage import SyncWindow
from semoss_cost.snowflake_usage import SnowflakeCollection, SnowflakeDayLine

Line = TypeVar("Line", bound=CloudDayLine)


class OperationsLedger(Ledger):
    def initialize(self) -> None:
        super().initialize()
        with self._db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS cost_controls (
                    version INTEGER PRIMARY KEY, payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cost_events (
                    source_id TEXT NOT NULL REFERENCES semoss_sources(id),
                    kind TEXT NOT NULL, event_id TEXT NOT NULL, usage_date TEXT NOT NULL,
                    user_id TEXT, login_type TEXT, payload TEXT NOT NULL,
                    PRIMARY KEY (source_id, kind, event_id)
                );
                CREATE INDEX IF NOT EXISTS cost_event_period
                    ON cost_events(source_id, usage_date, user_id, login_type);
                CREATE TABLE IF NOT EXISTS cost_event_revisions (
                    sync_id TEXT NOT NULL, source_id TEXT NOT NULL, kind TEXT NOT NULL,
                    event_id TEXT NOT NULL, payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS operations_syncs (
                    id TEXT PRIMARY KEY, source_id TEXT NOT NULL, kind TEXT NOT NULL,
                    completed_at TEXT NOT NULL, window TEXT NOT NULL, result TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS sync_failures (
                    source_id TEXT NOT NULL, kind TEXT NOT NULL, failed_at TEXT NOT NULL,
                    code TEXT NOT NULL, message TEXT NOT NULL,
                    PRIMARY KEY (source_id, kind)
                );
                CREATE TABLE IF NOT EXISTS budget_alerts (
                    id TEXT PRIMARY KEY, scope TEXT NOT NULL, payload TEXT NOT NULL,
                    acknowledged INTEGER NOT NULL DEFAULT 0,
                    controls_version INTEGER NOT NULL,
                    resolved INTEGER NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS budget_alert_scope ON budget_alerts(scope);
                CREATE TABLE IF NOT EXISTS alert_deliveries (
                    delivery_key TEXT NOT NULL, channel TEXT NOT NULL,
                    delivered_at TEXT NOT NULL,
                    PRIMARY KEY (delivery_key, channel)
                );
                CREATE TABLE IF NOT EXISTS alert_delivery_attempts (
                    channel TEXT PRIMARY KEY, attempted_at TEXT NOT NULL,
                    ok INTEGER NOT NULL, detail TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS entity_names (
                    source_id TEXT NOT NULL, dimension TEXT NOT NULL, entity_id TEXT NOT NULL,
                    name TEXT NOT NULL, updated_at TEXT NOT NULL,
                    PRIMARY KEY (source_id, dimension, entity_id)
                );
                CREATE TABLE IF NOT EXISTS cloud_price_catalog (
                    cloud TEXT PRIMARY KEY, payload TEXT NOT NULL, updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cloud_lines (
                    cloud TEXT NOT NULL, day TEXT NOT NULL, service TEXT NOT NULL,
                    component TEXT NOT NULL, resource_id TEXT NOT NULL, region TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (cloud, day, service, component, resource_id, region)
                );
                CREATE TABLE IF NOT EXISTS cloud_syncs (
                    id TEXT PRIMARY KEY, cloud TEXT NOT NULL, completed_at TEXT NOT NULL,
                    window TEXT NOT NULL, result TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS databricks_lines (
                    day TEXT NOT NULL, workspace_id TEXT NOT NULL, sku_name TEXT NOT NULL,
                    product TEXT NOT NULL, warehouse_id TEXT NOT NULL,
                    endpoint_name TEXT NOT NULL, payload TEXT NOT NULL,
                    PRIMARY KEY (day, workspace_id, sku_name, product, warehouse_id, endpoint_name)
                );
                CREATE TABLE IF NOT EXISTS databricks_syncs (
                    id TEXT PRIMARY KEY, completed_at TEXT NOT NULL, window TEXT NOT NULL,
                    result TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS snowflake_lines (
                    day TEXT NOT NULL, warehouse TEXT NOT NULL, payload TEXT NOT NULL,
                    PRIMARY KEY (day, warehouse)
                );
                CREATE TABLE IF NOT EXISTS snowflake_syncs (
                    id TEXT PRIMARY KEY, completed_at TEXT NOT NULL, window TEXT NOT NULL,
                    result TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS bigquery_lines (
                    day TEXT NOT NULL, project TEXT NOT NULL, location TEXT NOT NULL,
                    payload TEXT NOT NULL, PRIMARY KEY (day, project, location)
                );
                CREATE TABLE IF NOT EXISTS bigquery_syncs (
                    id TEXT PRIMARY KEY, completed_at TEXT NOT NULL, window TEXT NOT NULL,
                    result TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS provider_lines (
                    provider TEXT NOT NULL, day TEXT NOT NULL, kind TEXT NOT NULL,
                    model TEXT NOT NULL, item TEXT NOT NULL, scope TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (provider, day, kind, model, item, scope)
                );
                CREATE TABLE IF NOT EXISTS provider_syncs (
                    id TEXT PRIMARY KEY, provider TEXT NOT NULL, completed_at TEXT NOT NULL,
                    window TEXT NOT NULL, result TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS function_lines (
                    day TEXT NOT NULL, engine_id TEXT NOT NULL, kind TEXT NOT NULL,
                    detail TEXT NOT NULL, region TEXT NOT NULL, payload TEXT NOT NULL,
                    PRIMARY KEY (day, engine_id, kind, detail, region)
                );
                CREATE TABLE IF NOT EXISTS function_syncs (
                    id TEXT PRIMARY KEY, completed_at TEXT NOT NULL, window TEXT NOT NULL,
                    result TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS reprice_runs (
                    id TEXT PRIMARY KEY, source_id TEXT NOT NULL, run_at TEXT NOT NULL,
                    run_by TEXT NOT NULL, controls_version INTEGER NOT NULL,
                    window TEXT NOT NULL, kind TEXT, mode TEXT NOT NULL, result TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS allocation_runs (
                    id TEXT PRIMARY KEY, controls_version INTEGER NOT NULL,
                    window TEXT NOT NULL, input_digest TEXT NOT NULL, result TEXT NOT NULL
                );
            """)
        self._localize_days()
        self._adopt_cloud_tables()

    def controls(self, version: int | None = None) -> StoredControls:
        with self._db() as db:
            row = (
                db.execute(
                    "SELECT payload FROM cost_controls ORDER BY version DESC LIMIT 1"
                ).fetchone()
                if version is None
                else db.execute(
                    "SELECT payload FROM cost_controls WHERE version=?", (version,)
                ).fetchone()
            )
        if row is None:
            if version not in (None, 0):
                raise MissingEntity("Cost controls version not found")
            return StoredControls(
                version=0,
                definition=ControlSettings(
                    change_note="Unconfigured: no cost assumptions supplied"
                ),
            )
        return StoredControls.model_validate_json(row["payload"])

    def save_controls(
        self, definition: ControlSettings, expected_version: int, saved_by: str
    ) -> StoredControls:
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            version = db.execute("SELECT COALESCE(MAX(version), 0) FROM cost_controls").fetchone()[
                0
            ]
            if version != expected_version:
                raise ImportConflict("Cost controls changed; reload before saving")
            result = StoredControls(
                version=version + 1,
                definition=definition,
                saved_at=datetime.now(UTC),
                saved_by=saved_by,
            )
            db.execute(
                "INSERT INTO cost_controls VALUES (?, ?)",
                (result.version, result.model_dump_json()),
            )
            db.execute("UPDATE budget_alerts SET resolved=1")
        return result

    def save_names(self, source_id: str, dimension: str, names: dict[str, str]) -> None:
        """Remember display names SEMOSS reported; a later read replaces an earlier one."""
        stamp = datetime.now(UTC).isoformat()
        with self._db() as db:
            db.executemany(
                "INSERT INTO entity_names(source_id, dimension, entity_id, name, updated_at) "
                "VALUES (?,?,?,?,?) ON CONFLICT(source_id, dimension, entity_id) "
                "DO UPDATE SET name=excluded.name, updated_at=excluded.updated_at",
                [(source_id, dimension, key, name, stamp) for key, name in names.items()],
            )

    def names(self, source_id: str, dimension: str, ids: set[str]) -> dict[str, str]:
        found: dict[str, str] = {}
        wanted = sorted(ids)
        with self._db() as db:
            for start in range(0, len(wanted), 500):
                chunk = wanted[start : start + 500]
                marks = ",".join("?" * len(chunk))
                rows = db.execute(
                    "SELECT entity_id, name FROM entity_names "
                    f"WHERE source_id=? AND dimension=? AND entity_id IN ({marks})",
                    (source_id, dimension, *chunk),
                ).fetchall()
                found.update({str(row["entity_id"]): str(row["name"]) for row in rows})
        return found

    def _adopt_cloud_tables(self) -> None:
        """One time: AWS estimates were kept in their own tables; they now share the cloud tables.

        Copies each stored AWS row into the matching cloud table, once (a marker). The old
        tables are left as they are, so a ledger can still be opened by the earlier version."""
        copies = (
            (
                "aws_price_catalog",
                "INSERT OR IGNORE INTO cloud_price_catalog(cloud, payload, updated_at) "
                "SELECT 'aws', payload, updated_at FROM aws_price_catalog",
            ),
            (
                "aws_lines",
                "INSERT OR IGNORE INTO cloud_lines SELECT 'aws', day, service, component, "
                "resource_id, region, payload FROM aws_lines",
            ),
            (
                "aws_syncs",
                "INSERT OR IGNORE INTO cloud_syncs SELECT id, 'aws', completed_at, window, "
                "result FROM aws_syncs",
            ),
        )
        with self._db() as db:
            for table, statement in copies:
                marker = f"cloud_tables:{table}"
                if (
                    db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
                    ).fetchone()
                    is None
                    or db.execute("SELECT 1 FROM ledger_meta WHERE key=?", (marker,)).fetchone()
                ):
                    continue
                db.execute(statement)
                db.execute("INSERT INTO ledger_meta VALUES (?, 'copied')", (marker,))

    def save_cloud_catalog_json(self, cloud: CloudId, payload: str) -> None:
        with self._db() as db:
            db.execute(
                "INSERT INTO cloud_price_catalog(cloud, payload, updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(cloud) DO UPDATE SET payload=excluded.payload, "
                "updated_at=excluded.updated_at",
                (cloud, payload, datetime.now(UTC).isoformat()),
            )

    def cloud_catalog_json(self, cloud: CloudId) -> str | None:
        with self._db() as db:
            row = db.execute(
                "SELECT payload FROM cloud_price_catalog WHERE cloud=?", (cloud,)
            ).fetchone()
        return str(row["payload"]) if row else None

    def save_cloud_lines(
        self, cloud: CloudId, window: SyncWindow, collection: CloudCollection
    ) -> str:
        """Replace the stored lines for the window's days with a fresh estimate."""
        sync_id = stable_id(
            cloud, window.model_dump_json(), datetime.now(UTC).isoformat(), uuid4().hex
        )
        with self._db() as db:
            # a service the sync ran out of time for keeps its earlier lines
            kept = collection.kept_services
            db.execute(
                "DELETE FROM cloud_lines WHERE cloud = ? AND day >= ? AND day < ?"
                + (f" AND service NOT IN ({','.join('?' * len(kept))})" if kept else ""),
                (cloud, window.start.isoformat(), window.end.isoformat(), *kept),
            )
            db.executemany(
                "INSERT OR REPLACE INTO cloud_lines VALUES (?,?,?,?,?,?,?)",
                [(cloud, *line.key, line.model_dump_json()) for line in collection.lines],
            )
            db.execute(
                "INSERT INTO cloud_syncs VALUES (?,?,?,?,?)",
                (
                    sync_id,
                    cloud,
                    datetime.now(UTC).isoformat(),
                    window.model_dump_json(),
                    json.dumps(
                        {
                            "lines": len(collection.lines),
                            "priced_lines": sum(
                                line.amount_usd is not None for line in collection.lines
                            ),
                            "complete": collection.complete,
                            "not_reached": [item[:200] for item in collection.not_reached[:50]],
                            "steps": [
                                item.model_dump(mode="json", exclude_none=True)
                                for item in collection.steps[:300]
                            ],
                            "notes": cap_notes(collection.notes),
                        }
                    ),
                ),
            )
        return sync_id

    def cloud_lines(self, cloud: CloudId, window: SyncWindow, line_type: type[Line]) -> list[Line]:
        with self._db() as db:
            rows = db.execute(
                "SELECT payload FROM cloud_lines WHERE cloud = ? AND day >= ? AND day < ? "
                "ORDER BY day, service, component, resource_id",
                (cloud, window.start.isoformat(), window.end.isoformat()),
            ).fetchall()
        return [line_type.model_validate_json(row["payload"]) for row in rows]

    def line_totals(self, cloud: CloudId) -> tuple[int, int]:
        """How many lines of this cloud are stored, and how many of them carry a price. The setup
        page judges prices from this, not from the last sync, which may have read nothing."""
        with self._db() as db:
            row = db.execute(
                "SELECT COUNT(*) AS total, "
                "COALESCE(SUM(json_extract(payload, '$.amount_usd') IS NOT NULL), 0) AS priced "
                "FROM cloud_lines WHERE cloud = ?",
                (cloud,),
            ).fetchone()
        return int(row["total"]), int(row["priced"])

    def cloud_status(self, cloud: CloudId) -> dict[str, object]:
        with self._db() as db:
            last = db.execute(
                "SELECT completed_at, window, result FROM cloud_syncs WHERE cloud = ? "
                "ORDER BY rowid DESC LIMIT 1",
                (cloud,),
            ).fetchone()
            span = db.execute(
                "SELECT MIN(day) AS first, MAX(day) AS last FROM cloud_lines WHERE cloud = ?",
                (cloud,),
            ).fetchone()
        return {
            "last_sync_at": last["completed_at"] if last else None,
            "last_window": json.loads(last["window"]) if last else None,
            "last_result": json.loads(last["result"]) if last else None,
            "days_covered": [span["first"], span["last"]] if span and span["first"] else None,
        }

    # Typed conveniences for the AWS-only features (Bedrock, Athena) that read AWS rows.

    def save_aws_catalog(self, catalog: PriceCatalog) -> None:
        self.save_cloud_catalog_json("aws", catalog.model_dump_json())

    def aws_catalog(self) -> PriceCatalog | None:
        payload = self.cloud_catalog_json("aws")
        return PriceCatalog.model_validate_json(payload) if payload else None

    def save_aws_lines(self, window: SyncWindow, collection: AwsCollection) -> str:
        return self.save_cloud_lines("aws", window, collection)

    def aws_lines(self, window: SyncWindow) -> list[AwsDayLine]:
        return self.cloud_lines("aws", window, AwsDayLine)

    def save_databricks_lines(self, window: SyncWindow, collection: DatabricksCollection) -> str:
        """Replace the stored lines for the window's days with a fresh read."""
        sync_id = stable_id(window.model_dump_json(), datetime.now(UTC).isoformat(), uuid4().hex)
        with self._db() as db:
            db.execute(
                "DELETE FROM databricks_lines WHERE day >= ? AND day < ?",
                (window.start.isoformat(), window.end.isoformat()),
            )
            db.executemany(
                "INSERT OR REPLACE INTO databricks_lines VALUES (?,?,?,?,?,?,?)",
                [(*line.key, line.model_dump_json()) for line in collection.lines],
            )
            db.execute(
                "INSERT INTO databricks_syncs VALUES (?,?,?,?)",
                (
                    sync_id,
                    datetime.now(UTC).isoformat(),
                    window.model_dump_json(),
                    json.dumps(
                        {"lines": len(collection.lines), "notes": cap_notes(collection.notes)}
                    ),
                ),
            )
        return sync_id

    def databricks_lines(self, window: SyncWindow) -> list[DatabricksDayLine]:
        with self._db() as db:
            rows = db.execute(
                "SELECT payload FROM databricks_lines WHERE day >= ? AND day < ? "
                "ORDER BY day, product, workspace_id, sku_name, warehouse_id, endpoint_name",
                (window.start.isoformat(), window.end.isoformat()),
            ).fetchall()
        return [DatabricksDayLine.model_validate_json(row["payload"]) for row in rows]

    def databricks_status(self) -> dict[str, object]:
        with self._db() as db:
            last = db.execute(
                "SELECT completed_at, window, result FROM databricks_syncs "
                "ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            span = db.execute(
                "SELECT MIN(day) AS first, MAX(day) AS last FROM databricks_lines"
            ).fetchone()
        return {
            "last_sync_at": last["completed_at"] if last else None,
            "last_window": json.loads(last["window"]) if last else None,
            "last_result": json.loads(last["result"]) if last else None,
            "days_covered": [span["first"], span["last"]] if span and span["first"] else None,
        }

    def save_snowflake_lines(self, window: SyncWindow, collection: SnowflakeCollection) -> str:
        """Replace the stored lines for the window's days with a fresh read."""
        sync_id = stable_id(window.model_dump_json(), datetime.now(UTC).isoformat(), uuid4().hex)
        with self._db() as db:
            db.execute(
                "DELETE FROM snowflake_lines WHERE day >= ? AND day < ?",
                (window.start.isoformat(), window.end.isoformat()),
            )
            db.executemany(
                "INSERT OR REPLACE INTO snowflake_lines VALUES (?,?,?)",
                [(*line.key, line.model_dump_json()) for line in collection.lines],
            )
            db.execute(
                "INSERT INTO snowflake_syncs VALUES (?,?,?,?)",
                (
                    sync_id,
                    datetime.now(UTC).isoformat(),
                    window.model_dump_json(),
                    json.dumps(
                        {"lines": len(collection.lines), "notes": cap_notes(collection.notes)}
                    ),
                ),
            )
        return sync_id

    def snowflake_lines(self, window: SyncWindow) -> list[SnowflakeDayLine]:
        with self._db() as db:
            rows = db.execute(
                "SELECT payload FROM snowflake_lines WHERE day >= ? AND day < ? "
                "ORDER BY day, warehouse",
                (window.start.isoformat(), window.end.isoformat()),
            ).fetchall()
        return [SnowflakeDayLine.model_validate_json(row["payload"]) for row in rows]

    def snowflake_status(self) -> dict[str, object]:
        with self._db() as db:
            last = db.execute(
                "SELECT completed_at, window, result FROM snowflake_syncs "
                "ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            span = db.execute(
                "SELECT MIN(day) AS first, MAX(day) AS last FROM snowflake_lines"
            ).fetchone()
        return {
            "last_sync_at": last["completed_at"] if last else None,
            "last_window": json.loads(last["window"]) if last else None,
            "last_result": json.loads(last["result"]) if last else None,
            "days_covered": [span["first"], span["last"]] if span and span["first"] else None,
        }

    def save_bigquery_lines(self, window: SyncWindow, collection: BigQueryCollection) -> str:
        """Replace the stored lines for the window's days with a fresh read."""
        sync_id = stable_id(window.model_dump_json(), datetime.now(UTC).isoformat(), uuid4().hex)
        with self._db() as db:
            db.execute(
                "DELETE FROM bigquery_lines WHERE day >= ? AND day < ?",
                (window.start.isoformat(), window.end.isoformat()),
            )
            db.executemany(
                "INSERT OR REPLACE INTO bigquery_lines VALUES (?,?,?,?)",
                [(*line.key, line.model_dump_json()) for line in collection.lines],
            )
            db.execute(
                "INSERT INTO bigquery_syncs VALUES (?,?,?,?)",
                (
                    sync_id,
                    datetime.now(UTC).isoformat(),
                    window.model_dump_json(),
                    json.dumps(
                        {"lines": len(collection.lines), "notes": cap_notes(collection.notes)}
                    ),
                ),
            )
        return sync_id

    def bigquery_lines(self, window: SyncWindow) -> list[BigQueryDayLine]:
        with self._db() as db:
            rows = db.execute(
                "SELECT payload FROM bigquery_lines WHERE day >= ? AND day < ? "
                "ORDER BY day, project, location",
                (window.start.isoformat(), window.end.isoformat()),
            ).fetchall()
        return [BigQueryDayLine.model_validate_json(row["payload"]) for row in rows]

    def bigquery_status(self) -> dict[str, object]:
        with self._db() as db:
            last = db.execute(
                "SELECT completed_at, window, result FROM bigquery_syncs "
                "ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            span = db.execute(
                "SELECT MIN(day) AS first, MAX(day) AS last FROM bigquery_lines"
            ).fetchone()
        return {
            "last_sync_at": last["completed_at"] if last else None,
            "last_window": json.loads(last["window"]) if last else None,
            "last_result": json.loads(last["result"]) if last else None,
            "days_covered": [span["first"], span["last"]] if span and span["first"] else None,
        }

    def save_provider_lines(self, window: SyncWindow, collection: ProviderCollection) -> str:
        """Replace one provider's stored lines for the window's days with a fresh read."""
        sync_id = stable_id(
            collection.provider,
            window.model_dump_json(),
            datetime.now(UTC).isoformat(),
            uuid4().hex,
        )
        with self._db() as db:
            db.execute(
                "DELETE FROM provider_lines WHERE provider = ? AND day >= ? AND day < ?",
                (collection.provider, window.start.isoformat(), window.end.isoformat()),
            )
            db.executemany(
                "INSERT OR REPLACE INTO provider_lines VALUES (?,?,?,?,?,?,?)",
                [(*line.key, line.model_dump_json()) for line in collection.lines],
            )
            db.execute(
                "INSERT INTO provider_syncs VALUES (?,?,?,?,?)",
                (
                    sync_id,
                    collection.provider,
                    datetime.now(UTC).isoformat(),
                    window.model_dump_json(),
                    json.dumps(
                        {"lines": len(collection.lines), "notes": cap_notes(collection.notes)}
                    ),
                ),
            )
        return sync_id

    def provider_lines(self, window: SyncWindow, provider: Provider) -> list[ProviderLine]:
        with self._db() as db:
            rows = db.execute(
                "SELECT payload FROM provider_lines WHERE provider = ? AND day >= ? AND day < ? "
                "ORDER BY day, kind, model, item, scope",
                (provider, window.start.isoformat(), window.end.isoformat()),
            ).fetchall()
        return [ProviderLine.model_validate_json(row["payload"]) for row in rows]

    def provider_status(self, provider: Provider) -> dict[str, object]:
        with self._db() as db:
            last = db.execute(
                "SELECT completed_at, window, result FROM provider_syncs WHERE provider = ? "
                "ORDER BY rowid DESC LIMIT 1",
                (provider,),
            ).fetchone()
            span = db.execute(
                "SELECT MIN(day) AS first, MAX(day) AS last FROM provider_lines WHERE provider = ?",
                (provider,),
            ).fetchone()
        return {
            "last_sync_at": last["completed_at"] if last else None,
            "last_window": json.loads(last["window"]) if last else None,
            "last_result": json.loads(last["result"]) if last else None,
            "days_covered": [span["first"], span["last"]] if span and span["first"] else None,
        }

    def save_function_lines(self, window: SyncWindow, collection: FunctionCollection) -> str:
        """Replace the stored Textract and Transcribe lines for the window's days."""
        sync_id = stable_id(
            "function",
            window.model_dump_json(),
            datetime.now(UTC).isoformat(),
            uuid4().hex,
        )
        with self._db() as db:
            db.execute(
                "DELETE FROM function_lines WHERE day >= ? AND day < ?",
                (window.start.isoformat(), window.end.isoformat()),
            )
            db.executemany(
                "INSERT OR REPLACE INTO function_lines VALUES (?,?,?,?,?,?)",
                [(*line.key, line.model_dump_json()) for line in collection.lines],
            )
            db.execute(
                "INSERT INTO function_syncs VALUES (?,?,?,?)",
                (
                    sync_id,
                    datetime.now(UTC).isoformat(),
                    window.model_dump_json(),
                    json.dumps(
                        {
                            "lines": len(collection.lines),
                            "calls": collection.calls_read,
                            "notes": cap_notes(collection.notes),
                        }
                    ),
                ),
            )
        return sync_id

    def function_lines(self, window: SyncWindow) -> list[FunctionLine]:
        with self._db() as db:
            rows = db.execute(
                "SELECT payload FROM function_lines WHERE day >= ? AND day < ? "
                "ORDER BY day, engine_id, kind, detail, region",
                (window.start.isoformat(), window.end.isoformat()),
            ).fetchall()
        return [FunctionLine.model_validate_json(row["payload"]) for row in rows]

    def function_status(self) -> dict[str, object]:
        with self._db() as db:
            last = db.execute(
                "SELECT completed_at, window, result FROM function_syncs "
                "ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            span = db.execute(
                "SELECT MIN(day) AS first, MAX(day) AS last FROM function_lines"
            ).fetchone()
        return {
            "last_sync_at": last["completed_at"] if last else None,
            "last_window": json.loads(last["window"]) if last else None,
            "last_result": json.loads(last["result"]) if last else None,
            "days_covered": [span["first"], span["last"]] if span and span["first"] else None,
        }

    def aws_status(self) -> dict[str, object]:
        catalog = self.aws_catalog()
        return {
            **self.cloud_status("aws"),
            "prices": None
            if catalog is None
            else {
                "retrieved_at": catalog.retrieved_at.isoformat(),
                "entries": len(catalog.entries),
                "sources": [item.model_dump(mode="json") for item in catalog.sources],
            },
        }

    def operation_revision(self, source_id: str, kind: Kind) -> str:
        with self._db() as db:
            row = db.execute(
                "SELECT id FROM operations_syncs WHERE source_id=? AND kind=? "
                "ORDER BY rowid DESC LIMIT 1",
                (source_id, kind),
            ).fetchone()
        return str(row["id"]) if row else "0"

    def sync_windows(self, source_id: str, kind: Kind) -> list[tuple[SyncWindow, datetime]]:
        with self._db() as db:
            rows = db.execute(
                "SELECT window, completed_at FROM operations_syncs WHERE source_id=? AND kind=?",
                (source_id, kind),
            ).fetchall()
        return [
            (
                SyncWindow.model_validate_json(row["window"]),
                datetime.fromisoformat(row["completed_at"]),
            )
            for row in rows
        ]

    def record_sync_failure(self, source_id: str, kind: str, code: str, message: str) -> None:
        """Remember why the latest read of SEMOSS failed, until a read succeeds."""
        with self._db() as db:
            db.execute(
                "INSERT OR REPLACE INTO sync_failures VALUES (?,?,?,?,?)",
                (source_id, kind, datetime.now(UTC).isoformat(), code[:80], message[:400]),
            )

    def clear_sync_failure(self, source_id: str, kind: str) -> None:
        with self._db() as db:
            db.execute("DELETE FROM sync_failures WHERE source_id=? AND kind=?", (source_id, kind))

    def sync_failures(self, source_id: str) -> dict[str, dict[str, str]]:
        with self._db() as db:
            rows = db.execute(
                "SELECT kind, failed_at, code, message FROM sync_failures WHERE source_id=?",
                (source_id,),
            ).fetchall()
        return {
            str(row["kind"]): {
                "failed_at": str(row["failed_at"]),
                "code": str(row["code"]),
                "message": str(row["message"]),
            }
            for row in rows
        }

    def last_sync_result(self, source_id: str, kind: Kind) -> dict[str, object] | None:
        with self._db() as db:
            row = db.execute(
                "SELECT completed_at, window, result FROM operations_syncs "
                "WHERE source_id=? AND kind=? ORDER BY rowid DESC LIMIT 1",
                (source_id, kind),
            ).fetchone()
        if row is None:
            return None
        return {
            "completed_at": str(row["completed_at"]),
            "window": json.loads(row["window"]),
            "result": json.loads(row["result"]),
        }

    def resource_overview(self, source_id: str, kind: Kind) -> list[dict[str, object]]:
        """For each model or database seen: how many operations, and how many of them carry a
        recorded cost or an application. This is all the setup page needs to say what is missing."""
        with self._db() as db:
            rows = db.execute(
                "SELECT json_extract(payload, '$.event.resource_id') AS resource, "
                "COUNT(*) AS events, "
                "SUM(json_extract(payload, '$.event.recorded_usd') IS NOT NULL) AS recorded, "
                "SUM(json_extract(payload, '$.event.application_id') IS NOT NULL) "
                "AS in_application "
                "FROM cost_events WHERE source_id=? AND kind=? GROUP BY resource",
                (source_id, kind),
            ).fetchall()
        return [
            {
                "resource": str(row["resource"]),
                "events": int(row["events"]),
                "recorded": int(row["recorded"] or 0),
                "in_application": int(row["in_application"] or 0),
            }
            for row in rows
        ]

    def name_count(self, source_id: str, dimension: str) -> int:
        with self._db() as db:
            row = db.execute(
                "SELECT COUNT(*) AS n FROM entity_names WHERE source_id=? AND dimension=?",
                (source_id, dimension),
            ).fetchone()
        return int(row["n"])

    def sync_status(self, source_id: str) -> dict[str, object]:
        with self._db() as db:
            rows = db.execute(
                "SELECT kind, MAX(completed_at) AS completed_at FROM operations_syncs "
                "WHERE source_id=? GROUP BY kind",
                (source_id,),
            ).fetchall()
        return {
            str(row["kind"]): {"last_sync_at": row["completed_at"], "completeness": "unknown"}
            for row in rows
        }

    def import_events(
        self,
        source_id: str,
        pixel_url: str,
        timezone: str,
        kind: Kind,
        window: SyncWindow,
        events: list[CostEvent],
        controls: StoredControls,
        *,
        expected_revision: str | None = None,
    ) -> dict[str, int | str]:
        zone = ZoneInfo(timezone)
        if (
            len(events) > 10_000
            or len({event.event_id for event in events}) != len(events)
            or any(
                event.kind != kind
                or not window.start <= event.occurred_at.astimezone(zone).date() < window.end
                for event in events
            )
        ):
            raise ImportConflict("Invalid, duplicate or out-of-window events; nothing imported")
        sync_id = str(uuid4())
        result: dict[str, int | str] = {
            "inserted": 0,
            "updated": 0,
            "unchanged": 0,
            "sync_id": sync_id,
        }
        counts = {"inserted": 0, "updated": 0, "unchanged": 0}
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            self._check_semoss_binding(db, source_id, pixel_url, timezone)
            revision = db.execute(
                "SELECT id FROM operations_syncs WHERE source_id=? AND kind=? "
                "ORDER BY rowid DESC LIMIT 1",
                (source_id, kind),
            ).fetchone()
            if expected_revision is not None and expected_revision != (
                str(revision["id"]) if revision else "0"
            ):
                raise ImportConflict("Another sync changed these events; retry the window")
            db.execute(
                "INSERT OR IGNORE INTO semoss_sources VALUES (?, ?, ?)",
                (source_id, pixel_url, timezone),
            )
            for event in events:
                old = db.execute(
                    "SELECT payload FROM cost_events WHERE source_id=? AND kind=? AND event_id=?",
                    (source_id, kind, event.event_id),
                ).fetchone()
                previous = CostedEvent.model_validate_json(old["payload"]) if old else None
                if previous and previous.event == event:
                    counts["unchanged"] += 1
                    continue
                snapshot = controls
                if previous is not None:
                    counts["updated"] += 1
                    db.execute(
                        "INSERT INTO cost_event_revisions VALUES (?, ?, ?, ?, ?)",
                        (sync_id, source_id, kind, event.event_id, previous.model_dump_json()),
                    )
                    snapshot = StoredControls(
                        version=previous.valuation.controls_version,
                        definition=ControlSettings(
                            change_note="Preserved original import rate snapshot",
                            rates=[previous.valuation.rate] if previous.valuation.rate else [],
                        ),
                    )
                else:
                    counts["inserted"] += 1
                priced = price_event(event, snapshot)
                db.execute(
                    """INSERT INTO cost_events VALUES (?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(source_id, kind, event_id) DO UPDATE SET
                       usage_date=excluded.usage_date, user_id=excluded.user_id,
                       login_type=excluded.login_type, payload=excluded.payload""",
                    (
                        source_id,
                        kind,
                        event.event_id,
                        local_day(event.occurred_at, zone).isoformat(),
                        event.user_id,
                        event.login_type,
                        priced.model_dump_json(),
                    ),
                )
            result.update(counts)
            db.execute(
                "INSERT INTO operations_syncs VALUES (?, ?, ?, ?, ?, ?)",
                (
                    sync_id,
                    source_id,
                    kind,
                    datetime.now(UTC).isoformat(),
                    window.model_dump_json(),
                    json.dumps(result),
                ),
            )
        return result

    def iter_cost_events(
        self, source_id: str, window: SyncWindow, scope: Scope | None = None
    ) -> Generator[CostedEvent, None, None]:
        """Yield matching events one at a time so a large window is never held whole."""
        query = (
            "SELECT payload FROM cost_events WHERE source_id=? AND usage_date>=? AND usage_date<?"
        )
        params = [source_id, window.start.isoformat(), window.end.isoformat()]
        if scope is not None and scope.kind == "user":
            query += " AND user_id=? AND login_type=?"
            params.extend([str(scope.id), str(scope.login_type)])
        with self._db() as db:
            for row in db.execute(query + " ORDER BY usage_date, event_id", params):
                item = CostedEvent.model_validate_json(row["payload"])
                if scope is None or scope.matches(item.event):
                    yield item

    def count_cost_events(
        self, source_id: str, window: SyncWindow, scope: Scope | None = None
    ) -> int:
        """How many stored events a read of this window may load (an upper bound for scopes
        that are narrowed after loading). Cheap: it reads an index, not the payloads."""
        query = (
            "SELECT COUNT(*) AS n FROM cost_events "
            "WHERE source_id=? AND usage_date>=? AND usage_date<?"
        )
        params = [source_id, window.start.isoformat(), window.end.isoformat()]
        if scope is not None and scope.kind == "user":
            query += " AND user_id=? AND login_type=?"
            params.extend([str(scope.id), str(scope.login_type)])
        with self._db() as db:
            return int(db.execute(query, params).fetchone()["n"])

    def cost_events(
        self, source_id: str, window: SyncWindow, scope: Scope | None = None
    ) -> list[CostedEvent]:
        return list(self.iter_cost_events(source_id, window, scope))

    def trace(self, source_id: str, kind: Kind, event_id: str) -> CostedEvent:
        with self._db() as db:
            row = db.execute(
                "SELECT payload FROM cost_events WHERE source_id=? AND kind=? AND event_id=?",
                (source_id, kind, event_id),
            ).fetchone()
        if row is None:
            raise MissingEntity("Cost event not found")
        return CostedEvent.model_validate_json(row["payload"])

    REPRICE_CHUNK = 500

    def reprice(
        self,
        source_id: str,
        window: SyncWindow,
        kind: Kind | None,
        mode: RepriceMode,
        controls: StoredControls,
        *,
        apply: bool,
        run_by: str,
    ) -> RepriceResult:
        """Price stored events again with the saved rates, or report what that would do.

        `unpriced` touches only events that have no price; `all` also refreshes events that
        have a usage estimate. A cost SEMOSS recorded is never touched, and an event that has
        a price never becomes unpriced because a rate was removed. Applying keeps each changed
        event's earlier valuation in `cost_event_revisions` under the run id and records who
        ran it, so a change can be traced; the whole run is one transaction."""
        run_id = str(uuid4())
        zero = Decimal(0)
        counts = {"in_window": 0, "changed": 0, "newly": 0, "repriced": 0, "kept": 0}
        before = after = zero
        missing: Counter[tuple[Kind, str]] = Counter()
        base = (
            "SELECT usage_date, kind, event_id, payload FROM cost_events "
            "WHERE source_id=? AND usage_date>=? AND usage_date<?"
        )
        params: list[object] = [source_id, window.start.isoformat(), window.end.isoformat()]
        if kind is not None:
            base += " AND kind=?"
            params.append(kind)
        with self._db() as db:
            if apply:
                db.execute("BEGIN IMMEDIATE")
                latest = db.execute(
                    "SELECT COALESCE(MAX(version), 0) FROM cost_controls"
                ).fetchone()
                if latest[0] != controls.version:
                    raise ImportConflict("Cost controls changed; preview again before applying")
            else:
                db.execute("BEGIN")  # one consistent view of the window while it is read
            cursor: tuple[str, str, str] | None = None
            while True:
                if cursor is None:
                    rows = db.execute(
                        base + " ORDER BY usage_date, kind, event_id LIMIT ?",
                        [*params, self.REPRICE_CHUNK],
                    ).fetchall()
                else:
                    rows = db.execute(
                        base + " AND (usage_date, kind, event_id) > (?, ?, ?) "
                        "ORDER BY usage_date, kind, event_id LIMIT ?",
                        [*params, *cursor, self.REPRICE_CHUNK],
                    ).fetchall()
                if not rows:
                    break
                for row in rows:
                    counts["in_window"] += 1
                    previous = CostedEvent.model_validate_json(row["payload"])
                    current = previous
                    was = previous.valuation
                    if was.basis == "usage_estimate" and was.amount_usd is not None:
                        before += was.amount_usd
                    if mode == "all" or was.basis == "unavailable":
                        fresh = price_event(previous.event, controls)
                        now = fresh.valuation
                        if now.basis == "unavailable" and was.basis != "unavailable":
                            counts["kept"] += 1
                        elif (now.basis, now.amount_usd, now.rate) != (
                            was.basis,
                            was.amount_usd,
                            was.rate,
                        ):
                            current = fresh
                            counts["changed"] += 1
                            counts["newly" if was.basis == "unavailable" else "repriced"] += 1
                    now = current.valuation
                    if now.basis == "unavailable":
                        missing[(current.event.kind, current.event.resource_id)] += 1
                    elif now.basis == "usage_estimate" and now.amount_usd is not None:
                        after += now.amount_usd
                    if apply and current is not previous:
                        db.execute(
                            "INSERT INTO cost_event_revisions VALUES (?, ?, ?, ?, ?)",
                            (
                                run_id,
                                source_id,
                                row["kind"],
                                row["event_id"],
                                previous.model_dump_json(),
                            ),
                        )
                        db.execute(
                            "UPDATE cost_events SET payload=? "
                            "WHERE source_id=? AND kind=? AND event_id=?",
                            (current.model_dump_json(), source_id, row["kind"], row["event_id"]),
                        )
                last = rows[-1]
                cursor = (last["usage_date"], last["kind"], last["event_id"])
            result = RepriceResult(
                applied=apply,
                changed=bool(apply and counts["changed"]),
                run_id=run_id if apply and counts["changed"] else None,
                controls_version=controls.version,
                window=window,
                kind=kind,
                mode=mode,
                events_in_window=counts["in_window"],
                events_changed=counts["changed"],
                newly_priced=counts["newly"],
                repriced=counts["repriced"],
                kept_without_rate=counts["kept"],
                still_unpriced=sum(missing.values()),
                estimated_usd_before=before,
                estimated_usd_after=after,
                still_unpriced_resources=[
                    UnpricedResource(kind=key[0], resource_id=key[1], events=count)
                    for key, count in sorted(missing.items(), key=lambda item: (-item[1], item[0]))[
                        :20
                    ]
                ],
                notes=[],
            )
            if apply and counts["changed"]:
                db.execute(
                    "INSERT INTO reprice_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        run_id,
                        source_id,
                        datetime.now(UTC).isoformat(),
                        run_by,
                        controls.version,
                        window.model_dump_json(),
                        kind,
                        mode,
                        result.model_dump_json(),
                    ),
                )
                # Spend changed, so budget alerts must be judged again, as when rates change.
                db.execute("UPDATE budget_alerts SET resolved=1")
        return result

    def reprice_runs(self, source_id: str, limit: int = 50) -> list[dict[str, object]]:
        with self._db() as db:
            rows = db.execute(
                "SELECT id, run_at, run_by, controls_version, window, kind, mode, result "
                "FROM reprice_runs WHERE source_id=? ORDER BY rowid DESC LIMIT ?",
                (source_id, limit),
            ).fetchall()
        return [
            {
                "run_id": row["id"],
                "run_at": row["run_at"],
                "run_by": row["run_by"],
                "controls_version": row["controls_version"],
                "window": json.loads(row["window"]),
                "kind": row["kind"],
                "mode": row["mode"],
                "result": json.loads(row["result"]),
            }
            for row in rows
        ]

    def save_allocation(
        self,
        controls: StoredControls,
        window: SyncWindow,
        events: list[CostEvent],
        result: AllocationResult,
        extra: tuple[ExtraPool, ...] | list[ExtraPool] = (),
    ) -> str:
        digest = stable_id(
            *(
                row.model_dump_json()
                for row in sorted(events, key=lambda event: (event.kind, event.event_id))
            ),
            *(f"{pool.id}={amount}" for pool, amount in extra),
        )
        run_id = stable_id(str(controls.version), window.model_dump_json(), digest)
        with self._db() as db:
            db.execute(
                "INSERT OR IGNORE INTO allocation_runs VALUES (?, ?, ?, ?, ?)",
                (
                    run_id,
                    controls.version,
                    window.model_dump_json(),
                    digest,
                    result.model_dump_json(),
                ),
            )
        return run_id

    def allocation_run(self, run_id: str) -> dict[str, object]:
        with self._db() as db:
            row = db.execute(
                "SELECT controls_version, window, input_digest, result "
                "FROM allocation_runs WHERE id=?",
                (run_id,),
            ).fetchone()
        if row is None:
            raise MissingEntity("Allocation run not found")
        return {
            "id": run_id,
            "controls_version": row["controls_version"],
            "window": SyncWindow.model_validate_json(row["window"]).model_dump(mode="json"),
            "input_digest": row["input_digest"],
            "result": AllocationResult.model_validate_json(row["result"]).model_dump(mode="json"),
        }

    def save_alerts(
        self, alerts: list[BudgetAlert], *, evaluated_version: int | None = None
    ) -> None:
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if evaluated_version is not None:
                version = db.execute(
                    "SELECT COALESCE(MAX(version), 0) FROM cost_controls"
                ).fetchone()[0]
                if version != evaluated_version:
                    raise ImportConflict("Cost controls changed during budget evaluation; retry")
                db.execute(
                    "UPDATE budget_alerts SET resolved=1 WHERE controls_version=?",
                    (evaluated_version,),
                )
            db.executemany(
                "INSERT INTO budget_alerts(id, scope, payload, controls_version) "
                "VALUES (?, ?, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET payload=excluded.payload, resolved=0",
                [
                    (alert.id, alert.scope.key, alert.model_dump_json(), alert.controls_version)
                    for alert in alerts
                ],
            )

    def alerts(self, scope: Scope | None = None) -> list[BudgetAlert]:
        with self._db() as db:
            query = "SELECT payload, acknowledged, resolved FROM budget_alerts"
            params: tuple[str, ...] = ()
            if scope is not None:
                query += " WHERE scope=?"
                params = (scope.key,)
            rows = db.execute(query + " ORDER BY rowid DESC LIMIT 1000", params).fetchall()
        return [
            BudgetAlert.model_validate_json(row["payload"]).model_copy(
                update={
                    "acknowledged": bool(row["acknowledged"]),
                    "resolved": bool(row["resolved"]),
                }
            )
            for row in rows
        ]

    def delivered_keys(self, channel: str) -> set[str]:
        with self._db() as db:
            rows = db.execute(
                "SELECT delivery_key FROM alert_deliveries WHERE channel=?", (channel,)
            ).fetchall()
        return {str(row["delivery_key"]) for row in rows}

    def record_delivery(
        self, channel: str, keys: list[str], *, ok: bool, detail: str, at: datetime
    ) -> None:
        """Remember an attempt; only a successful one marks its alerts as announced."""
        stamp = at.isoformat()
        with self._db() as db:
            db.execute(
                "INSERT INTO alert_delivery_attempts(channel, attempted_at, ok, detail) "
                "VALUES (?,?,?,?) ON CONFLICT(channel) DO UPDATE SET "
                "attempted_at=excluded.attempted_at, ok=excluded.ok, detail=excluded.detail",
                (channel, stamp, int(ok), detail),
            )
            if ok:
                db.executemany(
                    "INSERT OR IGNORE INTO alert_deliveries(delivery_key, channel, delivered_at) "
                    "VALUES (?,?,?)",
                    [(key, channel, stamp) for key in keys],
                )

    def last_delivery_attempts(self) -> dict[str, dict[str, object]]:
        with self._db() as db:
            rows = db.execute("SELECT * FROM alert_delivery_attempts").fetchall()
        return {
            str(row["channel"]): {
                "attempted_at": str(row["attempted_at"]),
                "ok": bool(row["ok"]),
                "detail": str(row["detail"]),
            }
            for row in rows
        }

    def acknowledge_alert(self, alert_id: str) -> None:
        with self._db() as db:
            cursor = db.execute("UPDATE budget_alerts SET acknowledged=1 WHERE id=?", (alert_id,))
            if not cursor.rowcount:
                raise MissingEntity("Alert not found")
