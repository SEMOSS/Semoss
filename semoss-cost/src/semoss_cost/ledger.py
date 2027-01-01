import contextlib
import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from semoss_cost.days import local_day
from semoss_cost.models import (
    BillingBatch,
    BillingRecord,
    Connection,
    Deployment,
    ImportResult,
    SourceStatus,
    StoredConnection,
    StoredDeployment,
)
from semoss_cost.pricing import PricedUsage, PricingProfile, StoredPricingProfile, price_usage
from semoss_cost.reports import ReportDefinition, StoredReportView
from semoss_cost.semoss_usage import (
    FetchedUsage,
    NativeSyncResult,
    NativeUsageReport,
    NativeUsageRow,
    SemossIdentity,
    SyncWindow,
    summarize_native_usage,
)
from semoss_cost.usage import UsageEstimate


class MissingEntity(Exception):
    pass


class ImportConflict(Exception):
    pass


class Ledger:
    def __init__(self, path: Path) -> None:
        self.path = path

    @contextmanager
    def _db(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        try:
            with db:
                yield db
        finally:
            db.close()

    def initialize(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Usage metadata (who used what) is for the owner only: create the file private and
        # tighten one made earlier by an older version.
        os.close(os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600))
        with contextlib.suppress(OSError):
            os.chmod(self.path, 0o600)
        with self._db() as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS connections (
                    id TEXT PRIMARY KEY,
                    definition TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS deployments (
                    id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    definition TEXT NOT NULL,
                    PRIMARY KEY (id, version)
                );
                CREATE TABLE IF NOT EXISTS imports (
                    id TEXT PRIMARY KEY,
                    connection_id TEXT NOT NULL REFERENCES connections(id),
                    imported_at TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    result TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS billing_records (
                    connection_id TEXT NOT NULL REFERENCES connections(id),
                    record_id TEXT NOT NULL,
                    billing_date TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    import_id TEXT NOT NULL REFERENCES imports(id),
                    PRIMARY KEY (connection_id, record_id)
                );
                CREATE INDEX IF NOT EXISTS billing_period
                    ON billing_records(connection_id, billing_date);
                CREATE TABLE IF NOT EXISTS deleted_records (
                    connection_id TEXT NOT NULL REFERENCES connections(id),
                    record_id TEXT NOT NULL,
                    PRIMARY KEY (connection_id, record_id)
                );
                CREATE TABLE IF NOT EXISTS usage_events (
                    connection_id TEXT NOT NULL REFERENCES connections(id),
                    event_id TEXT NOT NULL,
                    billing_date TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (connection_id, event_id)
                );
                CREATE INDEX IF NOT EXISTS usage_period
                    ON usage_events(connection_id, billing_date);
                CREATE TABLE IF NOT EXISTS pricing_profiles (
                    id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    connection_id TEXT NOT NULL REFERENCES connections(id),
                    saved_at TEXT NOT NULL,
                    definition TEXT NOT NULL,
                    PRIMARY KEY (id, version)
                );
                CREATE TABLE IF NOT EXISTS semoss_sources (
                    id TEXT PRIMARY KEY,
                    pixel_url TEXT NOT NULL,
                    timezone TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS semoss_syncs (
                    id TEXT PRIMARY KEY,
                    source_id TEXT NOT NULL REFERENCES semoss_sources(id),
                    imported_at TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    result TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS semoss_sync_source ON semoss_syncs(source_id);
                CREATE TABLE IF NOT EXISTS semoss_usage (
                    source_id TEXT NOT NULL REFERENCES semoss_sources(id),
                    row_key TEXT NOT NULL,
                    usage_date TEXT NOT NULL,
                    user_id TEXT,
                    user_type TEXT,
                    payload TEXT NOT NULL,
                    sync_id TEXT NOT NULL REFERENCES semoss_syncs(id),
                    PRIMARY KEY (source_id, row_key)
                );
                CREATE INDEX IF NOT EXISTS semoss_usage_period
                    ON semoss_usage(source_id, usage_date);
                CREATE INDEX IF NOT EXISTS semoss_person_period
                    ON semoss_usage(source_id, user_id, user_type, usage_date);
                CREATE TABLE IF NOT EXISTS report_views (
                    owner TEXT NOT NULL, id TEXT NOT NULL, version INTEGER NOT NULL,
                    definition TEXT NOT NULL, PRIMARY KEY (owner, id)
                );
                CREATE TABLE IF NOT EXISTS ledger_meta (
                    key TEXT PRIMARY KEY, value TEXT NOT NULL
                );
                """
            )
        self._localize_days()

    # Stored day for each usage table: where the moment sits in the payload JSON.
    DAY_TABLES = (("semoss_usage", ("occurred_at",)), ("cost_events", ("event", "occurred_at")))

    def _localize_days(self) -> None:
        """One time: days were stored as UTC dates; reports now use the SEMOSS timezone.

        Rewrites the stored day of each row to the day in its source's bound timezone. A
        ledger whose SEMOSS timezone is UTC is unchanged. Runs once per table (a marker)."""
        with self._db() as db:
            for table, path in self.DAY_TABLES:
                marker = f"day_basis:{table}"
                if (
                    db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
                    ).fetchone()
                    is None
                    or db.execute("SELECT 1 FROM ledger_meta WHERE key=?", (marker,)).fetchone()
                ):
                    continue
                for source in db.execute(
                    "SELECT id, timezone FROM semoss_sources WHERE timezone<>'UTC'"
                ).fetchall():
                    zone = ZoneInfo(source["timezone"])
                    changes = []
                    for row in db.execute(
                        f"SELECT rowid AS id, usage_date, payload FROM {table} WHERE source_id=?",
                        (source["id"],),
                    ):
                        moment: Any = json.loads(row["payload"])
                        for part in path:
                            moment = moment[part]
                        day = local_day(datetime.fromisoformat(moment), zone).isoformat()
                        if day != row["usage_date"]:
                            changes.append((day, row["id"]))
                    db.executemany(f"UPDATE {table} SET usage_date=? WHERE rowid=?", changes)
                db.execute("INSERT INTO ledger_meta VALUES (?, 'local')", (marker,))

    @staticmethod
    def _check_semoss_binding(
        db: sqlite3.Connection, source_id: str, pixel_url: str, timezone: str
    ) -> None:
        existing = db.execute(
            "SELECT pixel_url, timezone FROM semoss_sources WHERE id=?",
            (source_id,),
        ).fetchone()
        if existing is not None and (
            existing["pixel_url"] != pixel_url or existing["timezone"] != timezone
        ):
            what = (
                "URL and timezone"
                if existing["pixel_url"] != pixel_url and existing["timezone"] != timezone
                else "URL"
                if existing["pixel_url"] != pixel_url
                else "timezone"
            )
            raise ImportConflict(
                f"This ledger file was made for a different SEMOSS {what}. Point SEMOSS_COST_DB "
                "at a new file, or set SEMOSS_COST_PLATFORM_URL and "
                "SEMOSS_COST_PLATFORM_TIMEZONE back to what they were."
            )

    def check_semoss_binding(self, source_id: str, pixel_url: str, timezone: str) -> None:
        with self._db() as db:
            self._check_semoss_binding(db, source_id, pixel_url, timezone)

    @staticmethod
    def _semoss_revision(db: sqlite3.Connection, source_id: str) -> str | None:
        row = db.execute(
            "SELECT id FROM semoss_syncs WHERE source_id=? ORDER BY rowid DESC LIMIT 1",
            (source_id,),
        ).fetchone()
        revision: str | None = None if row is None else row["id"]
        return revision

    def semoss_revision(self, source_id: str) -> str | None:
        with self._db() as db:
            return self._semoss_revision(db, source_id)

    def import_semoss_usage(
        self,
        source_id: str,
        pixel_url: str,
        timezone: str,
        window: SyncWindow,
        fetched: FetchedUsage,
        *,
        expected_sync: str | None,
    ) -> NativeSyncResult:
        result = NativeSyncResult(
            sync_id=str(uuid4()),
            source_id=source_id,
            imported_at=datetime.now(UTC),
            window=window,
            source_timezone=timezone,
            pages_read=fetched.pages_read,
        )
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            self._check_semoss_binding(db, source_id, pixel_url, timezone)
            if self._semoss_revision(db, source_id) != expected_sync:
                raise ImportConflict("SEMOSS source changed in another sync; retry this window")
            db.execute(
                "INSERT OR IGNORE INTO semoss_sources VALUES (?, ?, ?)",
                (source_id, pixel_url, timezone),
            )
            db.execute(
                "INSERT INTO semoss_syncs VALUES (?, ?, ?, ?, ?)",
                (
                    result.sync_id,
                    source_id,
                    result.imported_at.isoformat(),
                    fetched.model_dump_json(),
                    result.model_dump_json(),
                ),
            )
            for row in fetched.rows:
                old = db.execute(
                    "SELECT payload FROM semoss_usage WHERE source_id=? AND row_key=?",
                    (source_id, row.key),
                ).fetchone()
                if old is not None and NativeUsageRow.model_validate_json(old["payload"]) == row:
                    result.unchanged += 1
                    continue
                if old is None:
                    result.inserted += 1
                else:
                    result.updated += 1
                db.execute(
                    """INSERT INTO semoss_usage VALUES (?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(source_id, row_key) DO UPDATE SET
                           usage_date=excluded.usage_date, user_id=excluded.user_id,
                           user_type=excluded.user_type, payload=excluded.payload,
                           sync_id=excluded.sync_id""",
                    (
                        source_id,
                        row.key,
                        local_day(row.occurred_at, ZoneInfo(timezone)).isoformat(),
                        row.user_id,
                        row.user_type,
                        row.model_dump_json(),
                        result.sync_id,
                    ),
                )
            db.execute(
                "UPDATE semoss_syncs SET result=? WHERE id=?",
                (result.model_dump_json(), result.sync_id),
            )
        return result

    def last_semoss_sync(self, source_id: str) -> str | None:
        with self._db() as db:
            row = db.execute(
                "SELECT MAX(imported_at) AS latest FROM semoss_syncs WHERE source_id=?",
                (source_id,),
            ).fetchone()
        latest: str | None = row["latest"]
        return latest

    def read_semoss_usage(
        self, source_id: str, window: SyncWindow, identity: SemossIdentity | None = None
    ) -> tuple[list[NativeUsageRow], datetime]:
        with self._db() as db:
            db.execute("BEGIN")
            sync = db.execute(
                "SELECT MAX(imported_at) AS latest FROM semoss_syncs WHERE source_id=?",
                (source_id,),
            ).fetchone()
            if sync["latest"] is None:
                raise MissingEntity("No successful SEMOSS sync exists for this source")
            query = (
                "SELECT payload FROM semoss_usage WHERE source_id=? "
                "AND usage_date>=? AND usage_date<?"
            )
            params = [source_id, window.start.isoformat(), window.end.isoformat()]
            if identity is not None:
                query += " AND user_id=? AND user_type=?"
                params.extend([identity.user_id, identity.login_type])
            rows = [
                NativeUsageRow.model_validate_json(row["payload"])
                for row in db.execute(query, params)
            ]
            return rows, datetime.fromisoformat(sync["latest"])

    def count_semoss_usage(
        self, source_id: str, window: SyncWindow, identity: SemossIdentity | None = None
    ) -> int:
        """How many stored SEMOSS rows a read of this window loads (0 before any sync)."""
        query = (
            "SELECT COUNT(*) AS n FROM semoss_usage WHERE source_id=? "
            "AND usage_date>=? AND usage_date<?"
        )
        params = [source_id, window.start.isoformat(), window.end.isoformat()]
        if identity is not None:
            query += " AND user_id=? AND user_type=?"
            params.extend([identity.user_id, identity.login_type])
        with self._db() as db:
            return int(db.execute(query, params).fetchone()["n"])

    def source_timezone(self, source_id: str) -> str:
        with self._db() as db:
            row = db.execute(
                "SELECT timezone FROM semoss_sources WHERE id=?", (source_id,)
            ).fetchone()
        return "UTC" if row is None else str(row["timezone"])

    def semoss_report(
        self, source_id: str, window: SyncWindow, identity: SemossIdentity | None = None
    ) -> NativeUsageReport:
        rows, synced_at = self.read_semoss_usage(source_id, window, identity)
        report = summarize_native_usage(source_id, window, rows)
        report.timezone = self.source_timezone(source_id)
        report.last_sync_at = synced_at
        return report

    def save_report_view(
        self,
        owner: str,
        view_id: str,
        definition: ReportDefinition,
        expected_version: int,
    ) -> StoredReportView:
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT version FROM report_views WHERE owner=? AND id=?",
                (owner, view_id),
            ).fetchone()
            version = 0 if row is None else int(row["version"])
            if version != expected_version:
                raise ImportConflict("Report view changed; reload before saving")
            db.execute(
                "INSERT INTO report_views VALUES (?, ?, ?, ?) ON CONFLICT(owner, id) DO UPDATE SET "
                "version=excluded.version, definition=excluded.definition",
                (owner, view_id, version + 1, definition.model_dump_json()),
            )
        return StoredReportView(
            id=view_id,
            version=version + 1,
            definition=definition,
            visibility="shared" if owner == "shared" else "personal",
        )

    def report_views(self, owner: str) -> list[StoredReportView]:
        with self._db() as db:
            rows = db.execute(
                "SELECT * FROM report_views WHERE owner=? OR owner='shared' ORDER BY owner, id",
                (owner,),
            ).fetchall()
        return [
            StoredReportView(
                id=row["id"],
                version=row["version"],
                visibility="shared" if row["owner"] == "shared" else "personal",
                definition=ReportDefinition.model_validate_json(row["definition"]),
            )
            for row in rows
        ]

    def delete_report_view(self, owner: str, view_id: str, expected_version: int) -> None:
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT version FROM report_views WHERE owner=? AND id=?",
                (owner, view_id),
            ).fetchone()
            if row is None:
                raise MissingEntity("Report view not found")
            if row["version"] != expected_version:
                raise ImportConflict("Report view changed; reload before deleting")
            db.execute("DELETE FROM report_views WHERE owner=? AND id=?", (owner, view_id))

    def put_pricing_profile(
        self, profile_id: str, definition: PricingProfile, expected_version: int = 0
    ) -> StoredPricingProfile:
        self.get_connection(definition.connection_id)
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT * FROM pricing_profiles WHERE id=? ORDER BY version DESC LIMIT 1",
                (profile_id,),
            ).fetchone()
            version = 0 if row is None else int(row["version"])
            if version != expected_version:
                raise ImportConflict("Pricing changed; reload the profile before saving")
            if row is not None:
                previous = self._pricing_profile(row)
                if previous.definition.connection_id != definition.connection_id:
                    raise ImportConflict("A pricing profile cannot change connections")
                if previous.definition == definition:
                    return previous
            result = StoredPricingProfile(
                id=profile_id,
                version=version + 1,
                saved_at=datetime.now(UTC),
                definition=definition,
            )
            db.execute(
                "INSERT INTO pricing_profiles VALUES (?, ?, ?, ?, ?)",
                (
                    profile_id,
                    result.version,
                    definition.connection_id,
                    result.saved_at.isoformat(),
                    definition.model_dump_json(),
                ),
            )
            return result

    @staticmethod
    def _pricing_profile(row: sqlite3.Row) -> StoredPricingProfile:
        return StoredPricingProfile(
            id=row["id"],
            version=row["version"],
            saved_at=row["saved_at"],
            definition=PricingProfile.model_validate_json(row["definition"]),
        )

    def get_pricing_profile(
        self, profile_id: str, version: int | None = None
    ) -> StoredPricingProfile:
        with self._db() as db:
            row = db.execute(
                "SELECT * FROM pricing_profiles WHERE id=? AND (? IS NULL OR version=?) "
                "ORDER BY version DESC LIMIT 1",
                (profile_id, version, version),
            ).fetchone()
        if row is None:
            raise MissingEntity("Pricing profile version not found")
        return self._pricing_profile(row)

    def list_pricing_profiles(
        self, limit: int = 100, offset: int = 0
    ) -> list[StoredPricingProfile]:
        with self._db() as db:
            rows = db.execute(
                "SELECT p.* FROM pricing_profiles p JOIN "
                "(SELECT id, MAX(version) AS version FROM pricing_profiles GROUP BY id) latest "
                "USING (id, version) ORDER BY id LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        return [self._pricing_profile(row) for row in rows]

    def save_priced_usage(self, request: PricedUsage) -> UsageEstimate:
        with self._db() as db:
            row = db.execute(
                "SELECT payload FROM usage_events WHERE connection_id=? AND event_id=?",
                (request.connection_id, request.event_id),
            ).fetchone()
        if row is not None:
            stored = UsageEstimate.model_validate_json(row["payload"])
            reference = stored.pricing_reference
            if (
                reference is None
                or reference.profile_id != request.profile_id
                or (
                    request.profile_version is not None
                    and reference.version != request.profile_version
                )
                or stored.event.model_dump(
                    exclude={"input_rate_per_million", "output_rate_per_million", "currency"}
                )
                != request.model_dump(exclude={"profile_id", "profile_version"})
            ):
                raise ImportConflict("Usage event ID already exists with different content")
            return stored
        profile = self.get_pricing_profile(request.profile_id, request.profile_version)
        return self.save_usage(price_usage(request, profile))

    def put_connection(self, connection_id: str, definition: Connection) -> StoredConnection:
        with self._db() as db:
            db.execute(
                """INSERT INTO connections VALUES (?, ?)
                   ON CONFLICT(id) DO UPDATE SET definition=excluded.definition""",
                (connection_id, definition.model_dump_json()),
            )
        return StoredConnection(id=connection_id, **definition.model_dump())

    def get_connection(self, connection_id: str) -> StoredConnection:
        with self._db() as db:
            row = db.execute(
                "SELECT definition FROM connections WHERE id=?", (connection_id,)
            ).fetchone()
            if row is None:
                raise MissingEntity("Connection not found")
            definition = Connection.model_validate_json(row["definition"])
            return StoredConnection(id=connection_id, **definition.model_dump())

    def list_connections(self, limit: int, offset: int) -> list[StoredConnection]:
        with self._db() as db:
            rows = db.execute(
                "SELECT id, definition FROM connections ORDER BY id LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        return [
            StoredConnection(
                id=row["id"], **Connection.model_validate_json(row["definition"]).model_dump()
            )
            for row in rows
        ]

    def put_deployment(self, deployment_id: str, definition: Deployment) -> StoredDeployment:
        payload = definition.model_dump_json()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            for connection_id in definition.connection_ids:
                if (
                    db.execute("SELECT 1 FROM connections WHERE id=?", (connection_id,)).fetchone()
                    is None
                ):
                    raise MissingEntity("Deployment references an unknown connection")
            row = db.execute(
                "SELECT version, definition FROM deployments WHERE id=? "
                "ORDER BY version DESC LIMIT 1",
                (deployment_id,),
            ).fetchone()
            version = 1 if row is None else int(row["version"])
            if row is None or Deployment.model_validate_json(row["definition"]) != definition:
                if row is not None:
                    version += 1
                db.execute(
                    "INSERT INTO deployments VALUES (?, ?, ?)", (deployment_id, version, payload)
                )
        return StoredDeployment(id=deployment_id, version=version, definition=definition)

    def get_deployment(self, deployment_id: str) -> StoredDeployment:
        with self._db() as db:
            row = db.execute(
                "SELECT version, definition FROM deployments WHERE id=? "
                "ORDER BY version DESC LIMIT 1",
                (deployment_id,),
            ).fetchone()
        if row is None:
            raise MissingEntity("Deployment not found")
        return StoredDeployment(
            id=deployment_id,
            version=row["version"],
            definition=Deployment.model_validate_json(row["definition"]),
        )

    def import_batch(self, connection_id: str, batch: BillingBatch) -> ImportResult:
        result = ImportResult(
            import_id=str(uuid4()),
            imported_at=datetime.now(UTC),
            inserted=0,
            updated=0,
            unchanged=0,
            deleted=0,
        )
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if (
                db.execute("SELECT 1 FROM connections WHERE id=?", (connection_id,)).fetchone()
                is None
            ):
                raise MissingEntity("Connection not found")
            db.execute(
                "INSERT INTO imports VALUES (?, ?, ?, ?, ?)",
                (
                    result.import_id,
                    connection_id,
                    result.imported_at.isoformat(),
                    batch.model_dump_json(),
                    result.model_dump_json(),
                ),
            )
            for record in batch.records:
                payload = record.model_dump_json()
                old = db.execute(
                    "SELECT payload FROM billing_records WHERE connection_id=? AND record_id=?",
                    (connection_id, record.record_id),
                ).fetchone()
                if old is not None and BillingRecord.model_validate_json(old["payload"]) == record:
                    result.unchanged += 1
                    continue
                if old is None:
                    result.inserted += 1
                else:
                    result.updated += 1
                db.execute(
                    """INSERT INTO billing_records VALUES (?, ?, ?, ?, ?)
                       ON CONFLICT(connection_id, record_id) DO UPDATE SET
                           billing_date=excluded.billing_date, payload=excluded.payload,
                           import_id=excluded.import_id""",
                    (
                        connection_id,
                        record.record_id,
                        record.billing_date.isoformat(),
                        payload,
                        result.import_id,
                    ),
                )
                db.execute(
                    "DELETE FROM deleted_records WHERE connection_id=? AND record_id=?",
                    (connection_id, record.record_id),
                )
            for record_id in batch.deleted_record_ids:
                deleted = db.execute(
                    "DELETE FROM billing_records WHERE connection_id=? AND record_id=?",
                    (connection_id, record_id),
                ).rowcount
                if not deleted:
                    known_deletion = db.execute(
                        "SELECT 1 FROM deleted_records WHERE connection_id=? AND record_id=?",
                        (connection_id, record_id),
                    ).fetchone()
                    if known_deletion is None:
                        raise ImportConflict("Cannot delete an unknown billing record")
                    result.unchanged += 1
                else:
                    db.execute(
                        "INSERT INTO deleted_records VALUES (?, ?)", (connection_id, record_id)
                    )
                result.deleted += deleted
            db.execute(
                "UPDATE imports SET result=? WHERE id=?",
                (result.model_dump_json(), result.import_id),
            )
        return result

    def read_period(
        self, connection_ids: list[str], start: date, end: date
    ) -> tuple[list[tuple[str, BillingRecord]], list[SourceStatus]]:
        records: list[tuple[str, BillingRecord]] = []
        sources: list[SourceStatus] = []
        with self._db() as db:
            db.execute("BEGIN")
            for connection_id in connection_ids:
                rows = db.execute(
                    """SELECT payload FROM billing_records
                       WHERE connection_id=? AND billing_date>=? AND billing_date<?
                       ORDER BY billing_date, record_id""",
                    (connection_id, start.isoformat(), end.isoformat()),
                )
                records.extend(
                    (connection_id, BillingRecord.model_validate_json(row["payload"]))
                    for row in rows
                )
                latest = db.execute(
                    "SELECT MAX(imported_at) AS latest FROM imports WHERE connection_id=?",
                    (connection_id,),
                ).fetchone()
                sources.append(
                    SourceStatus(connection_id=connection_id, last_import_at=latest["latest"])
                )
        return records, sources

    def save_usage(self, estimate: UsageEstimate) -> UsageEstimate:
        event = estimate.event
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if (
                db.execute(
                    "SELECT 1 FROM connections WHERE id=?", (event.connection_id,)
                ).fetchone()
                is None
            ):
                raise MissingEntity("Connection not found")
            old = db.execute(
                "SELECT payload FROM usage_events WHERE connection_id=? AND event_id=?",
                (event.connection_id, event.event_id),
            ).fetchone()
            if old is not None:
                stored = UsageEstimate.model_validate_json(old["payload"])
                if stored != estimate:
                    raise ImportConflict("Usage event ID already exists with different content")
                return stored
            db.execute(
                "INSERT INTO usage_events VALUES (?, ?, ?, ?)",
                (
                    event.connection_id,
                    event.event_id,
                    event.occurred_at.astimezone(UTC).date().isoformat(),
                    estimate.model_dump_json(),
                ),
            )
        return estimate

    def read_usage(self, connection_ids: list[str], start: date, end: date) -> list[UsageEstimate]:
        events: list[UsageEstimate] = []
        with self._db() as db:
            db.execute("BEGIN")
            for connection_id in connection_ids:
                rows = db.execute(
                    """SELECT payload FROM usage_events
                       WHERE connection_id=? AND billing_date>=? AND billing_date<?
                       ORDER BY billing_date, rowid""",
                    (connection_id, start.isoformat(), end.isoformat()),
                )
                events.extend(UsageEstimate.model_validate_json(row["payload"]) for row in rows)
        return events
