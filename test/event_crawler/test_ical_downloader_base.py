import asyncio
from datetime import UTC, date, datetime

import pytest

import event_crawler.ical_downloader_base as ical_downloader
from event_crawler.downloader_base import DownloaderBase
from event_crawler.ical_downloader_base import ICalDownloaderBase


class FakeICalDownloader(ICalDownloaderBase):
    id = "test_ical"
    url = "https://example.test/events.ics"

    def __init__(self, content: str) -> None:
        self.content = content
        self.processed = []

    async def download_content(self) -> bytes:
        return self.content.encode()

    def process_event(self, event: dict[str, str]) -> bool:
        self.processed.append(event.copy())
        if description := event.get("description"):
            event["description"] = self._description_to_text(description).strip()
            self._extract_facebook_url(event)
        return True


DownloaderBase._registry.pop("test_ical")


@pytest.fixture
def fixed_ical_time(monkeypatch):
    class FixedDateTimeMeta(type):
        def __instancecheck__(cls, value):
            return isinstance(value, datetime)

    class FixedDate(date):
        @classmethod
        def today(cls):
            return cls(2030, 1, 15)

    class FixedDateTime(datetime, metaclass=FixedDateTimeMeta):
        @classmethod
        def now(cls, tz=None):
            current = cls(2030, 1, 15, 12, tzinfo=UTC)
            return current if tz is None else current.astimezone(tz)

    monkeypatch.setattr(ical_downloader, "date", FixedDate)
    monkeypatch.setattr(ical_downloader, "datetime", FixedDateTime)


@pytest.fixture
def rich_ical():
    return """BEGIN:VCALENDAR
VERSION:2.0
PRODID:-//Test Calendar//EN
BEGIN:VEVENT
UID:timed-event
DTSTAMP:20300101T000000Z
DTSTART:20300120T180000Z
DTEND:20300120T210000Z
SUMMARY:Club meeting
DESCRIPTION:<div>Meet&nbsp;racers</div><p>Bring a camera</p>
 https://www.facebook.com/events/12345678901
LOCATION:Main circuit
STATUS:CONFIRMED
END:VEVENT
BEGIN:VEVENT
UID:all-day-event
DTSTAMP:20300101T000000Z
DTSTART;VALUE=DATE:20300121
DTEND;VALUE=DATE:20300123
SUMMARY:Weekend exhibition
END:VEVENT
END:VCALENDAR
"""


@pytest.mark.FEATURE("iCalendar downloader extraction")

def test_download_extracts_rich_events_through_processing(rich_ical, fixed_ical_time, BDD):
    """A rich calendar is downloaded and converted into event rows."""

    BDD.GIVEN("a timed event and an all-day event at a fixed time")
    downloader = FakeICalDownloader(rich_ical)

    BDD.WHEN("the downloader handles the complete extraction path")
    result = asyncio.run(downloader.download())

    BDD.THEN("both events contain normalized calendar data")
    assert result == [
        {
            "event": {
                "summary": "Club meeting",
                "dtstart": "2030-01-20T18:00:00+00:00",
                "dtend": "2030-01-20T21:00:00+00:00",
                "description": "Meet\u00a0racers\nBring a camera",
                "location": "Main circuit",
                "url": "https://www.facebook.com/events/12345678901",
            }
        },
        {
            "event": {
                "summary": "Weekend exhibition",
                "dtstart": "2030-01-21",
                "dtend": "2030-01-22",
            }
        },
    ]

    BDD.THEN("the feed-specific processor receives each extracted event")
    assert [event["summary"] for event in downloader.processed] == [
        "Club meeting",
        "Weekend exhibition",
    ]


INVALID_EVENTS = [
    pytest.param(
        """BEGIN:VEVENT
UID:cancelled
DTSTART:20300120T180000Z
SUMMARY:Cancelled meeting
STATUS:CANCELLED
END:VEVENT
""",
        id="cancelled",
    ),
    pytest.param(
        """BEGIN:VEVENT
UID:missing-summary
DTSTART:20300120T180000Z
END:VEVENT
""",
        id="missing-summary",
    ),
    pytest.param(
        """BEGIN:VEVENT
UID:missing-start
SUMMARY:No start date
END:VEVENT
""",
        id="missing-start",
    ),
    pytest.param(
        """BEGIN:VEVENT
UID:past-timed-event
DTSTART:20300115T090000Z
DTEND:20300115T100000Z
SUMMARY:Past meeting
END:VEVENT
""",
        id="past-timed-event",
    ),
    pytest.param(
        """BEGIN:VEVENT
UID:past-all-day-event
DTSTART;VALUE=DATE:20300114
DTEND;VALUE=DATE:20300115
SUMMARY:Past exhibition
END:VEVENT
""",
        id="past-all-day-event",
    ),
]


@pytest.mark.FEATURE("iCalendar downloader exclusion rules")

@pytest.mark.parametrize("event_content", INVALID_EVENTS)
def test_download_excludes_invalid_events(event_content, fixed_ical_time, BDD):
    """A cancelled, incomplete, or past event is excluded."""

    BDD.GIVEN("an invalid event in a complete calendar")

    content = (
        f"BEGIN:VCALENDAR\nVERSION:2.0\nPRODID:-//Test Calendar//EN\n{event_content}END:VCALENDAR\n"
    )
    downloader = FakeICalDownloader(content)

    BDD.WHEN("the downloader extracts the feed")
    result = asyncio.run(downloader.download())

    BDD.THEN("no event row reaches the result")
    assert result == []

    BDD.THEN("the feed-specific processor is not called")
    assert downloader.processed == []
