"""Which calendar day a moment belongs to.

Reports use the day in the SEMOSS timezone the ledger is bound to, so a day in the
cost center is the same day people see in SEMOSS. Everything here defaults to UTC, which is
also the answer for a deployment whose SEMOSS timezone is UTC.
"""

from datetime import UTC, date, datetime, time, tzinfo


def local_day(moment: datetime, zone: tzinfo = UTC) -> date:
    return moment.astimezone(zone).date()


def day_start(day: date, zone: tzinfo = UTC) -> datetime:
    """The instant a local day begins, as a UTC time (so differences are real elapsed time)."""
    return datetime.combine(day, time.min, zone).astimezone(UTC)


def zone_label(zone: tzinfo) -> str:
    return getattr(zone, "key", None) or "UTC"
