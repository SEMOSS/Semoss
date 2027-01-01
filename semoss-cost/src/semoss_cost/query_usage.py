import json
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import httpx
from pydantic import ValidationError

from semoss_cost.costing import CostEvent
from semoss_cost.days import day_start, local_day
from semoss_cost.semoss_connector import (
    ConnectorError,
    SemossConnector,
    pixel_output,
    problem,
    source_timestamp,
    tls_verification,
    validate_sync_window,
)
from semoss_cost.semoss_usage import SyncWindow

QUERY_FIELDS = (
    "ID",
    "USERID",
    "USERTYPE",
    "DATABASEID",
    "START_TIME",
    "END_TIME",
    "TOTAL_EXECUTION_TIME",
    "FAILED_EXECUTION",
)


UTC_ZONE = ZoneInfo("UTC")


def _query_rows(
    payload: object, window: SyncWindow, limit: int, zone: ZoneInfo = UTC_ZONE
) -> list[CostEvent]:
    output = pixel_output(payload)
    if not isinstance(output, dict) or not isinstance(output.get("data"), dict):
        raise ValueError("Missing query metadata")
    data = output["data"]
    headers, values = data.get("headers"), data.get("values")
    # Some SQL engines (for example PostgreSQL) fold unquoted column names to lower case.
    names = (
        [name.upper() for name in headers]
        if isinstance(headers, list) and all(isinstance(name, str) for name in headers)
        else None
    )
    if names != list(QUERY_FIELDS) or not isinstance(values, list) or len(values) > limit:
        raise ValueError("Unexpected query metadata columns")
    rows = []
    for values_row in values:
        if not isinstance(values_row, list) or len(values_row) != len(QUERY_FIELDS):
            raise ValueError("Invalid query metadata row")
        raw = dict(zip(QUERY_FIELDS, values_row, strict=True))
        failed, duration = raw["FAILED_EXECUTION"], raw["TOTAL_EXECUTION_TIME"]
        if failed is not None and not isinstance(failed, bool):
            raise ValueError("Invalid failure status")
        if duration is not None and (
            isinstance(duration, bool) or not isinstance(duration, (int, Decimal))
        ):
            raise ValueError("Invalid query duration")
        occurred = source_timestamp(raw["START_TIME"], ZoneInfo("UTC"))
        if not window.start <= local_day(occurred, zone) < window.end:
            raise ValueError("Query metadata outside requested window")
        rows.append(
            CostEvent.model_validate(
                {
                    "event_id": raw["ID"],
                    "kind": "database",
                    "resource_id": raw["DATABASEID"],
                    "user_id": raw["USERID"],
                    "login_type": raw["USERTYPE"],
                    "occurred_at": occurred,
                    "duration_ms": duration,
                    "failed": failed,
                    "ended_at": (
                        source_timestamp(raw["END_TIME"], ZoneInfo("UTC"))
                        if raw["END_TIME"] is not None
                        else None
                    ),
                }
            )
        )
    return rows


class QueryConnector(SemossConnector):
    def fetch_queries(
        self, window: SyncWindow, *, now: datetime, include_open_day: bool = False
    ) -> list[CostEvent]:
        zone = ZoneInfo(self.source.timezone)
        validate_sync_window(window, now, zone, include_open_day)
        # Query times are UTC; the window is days in the SEMOSS timezone, so ask for the
        # UTC moments those days begin and end.
        begin = day_start(window.start, zone).strftime("%Y-%m-%d %H:%M:%S")
        finish = day_start(window.end, zone).strftime("%Y-%m-%d %H:%M:%S")
        collected: list[CostEvent] = []
        seen: set[str] = set()
        with httpx.Client(
            transport=self.transport,
            timeout=httpx.Timeout(40, connect=5),
            follow_redirects=False,
            trust_env=False,
            verify=tls_verification(self.source.ca_file),
        ) as client:
            for page in range(self.source.max_pages):
                sql = (
                    f"SELECT {', '.join(QUERY_FIELDS)} FROM QUERY_TRACKING "
                    f"WHERE START_TIME >= TIMESTAMP '{begin}' "
                    f"AND START_TIME < TIMESTAMP '{finish}' "
                    f"ORDER BY START_TIME, ID LIMIT {self.source.page_size} "
                    f"OFFSET {page * self.source.page_size}"
                )
                expression = (
                    'AdminSqlQuery(database=["UserTrackingDatabase"],'
                    f"query=[{json.dumps(sql)}],limit=[{self.source.page_size}]);"
                )
                try:
                    rows = _query_rows(
                        self._request(client, expression), window, self.source.page_size, zone
                    )
                except (ValueError, ValidationError) as exc:
                    raise ConnectorError(
                        "invalid_response",
                        "SEMOSS returned incompatible query metadata; nothing imported."
                        f" Problem: {problem(exc)}.",
                    ) from exc
                for row in rows:
                    if row.event_id in seen:
                        raise ConnectorError(
                            "unstable_pagination",
                            "SEMOSS repeated query metadata; narrow the window.",
                            409,
                        )
                    seen.add(row.event_id)
                    collected.append(row)
                if len(rows) < self.source.page_size:
                    return collected
        raise ConnectorError("window_too_large", "Query metadata exceeds the page budget.", 422)
