from datetime import UTC, date, datetime, time
from zoneinfo import ZoneInfo

_STARTUP_TIME = datetime.now(UTC)


def _parse_date_or_datetime(value: object) -> date | datetime | None:
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        value = value.strip()
        try:
            return date.fromisoformat(value)
        except ValueError:
            try:
                return datetime.fromisoformat(value)
            except ValueError:
                pass
    return None


def is_event_in_future(
    start: object = None, end: object = None, *, timezone: str = "Europe/Budapest"
) -> bool | None:
    """Compare the event's last valid date or time with startup; return None if undated."""
    last = _parse_date_or_datetime(end) or _parse_date_or_datetime(start)
    if last is None:
        return None
    if not isinstance(last, datetime):
        last = datetime.combine(last, time.max)
    if last.utcoffset() is None:
        last = last.replace(tzinfo=ZoneInfo(timezone))
    return last > _STARTUP_TIME
