import asyncio
from unittest.mock import Mock

import pytest
from lingua import Language

from event_crawler.main import CrawlOrchestrator


@pytest.mark.FEATURE("Collecting Oldtimer events from a calendar feed")

def test_collecting_oldtimer_events_from_a_calendar_feed(fake_web_server, monkeypatch, BDD):
    """Collect Oldtimer events while preserving their source-specific details."""

    BDD.GIVEN("an Oldtimer calendar feed with rich, partial, minimal, and foreign events")
    from event_crawler.oldtimer_downloader import OldtimerDownloader

    calendar = """BEGIN:VCALENDAR
VERSION:2.0
PRODID:-//Oldtimer test feed//EN
BEGIN:VEVENT
UID:minimal@example.test
DTSTAMP:20990101T000000Z
DTSTART:20990110T100000
SUMMARY:Minimal Oldtimer meeting
END:VEVENT
BEGIN:VEVENT
UID:partial@example.test
DTSTAMP:20990101T000000Z
DTSTART:20990220T090000
DTEND:20990220T170000
SUMMARY:Partial Oldtimer meeting
DESCRIPTION:<b>Bring the classic car.</b>
END:VEVENT
BEGIN:VEVENT
UID:rich@example.test
DTSTAMP:20990101T000000Z
DTSTART;VALUE=DATE:20990312
DTEND;VALUE=DATE:20990314
SUMMARY:Rich Oldtimer meeting
DESCRIPTION:<p>Club display and parade.</p>\\nEsemény: https://facebook.com/events/12345678901
LOCATION:Main square\\, Oldtown
URL:https://organizer.example.test/events/rich
ORGANIZER;CN=Vintage Club:mailto:club@example.test
CATEGORIES:VETERAN,PARADE
STATUS:CONFIRMED
END:VEVENT
BEGIN:VEVENT
UID:foreign@example.test
DTSTAMP:20990101T000000Z
DTSTART:20990401T120000
SUMMARY:Foreign Oldtimer meeting
DESCRIPTION:English-only event details.
END:VEVENT
END:VCALENDAR
"""
    fake_web_server.add("/oldtimer.ics", calendar)
    monkeypatch.setattr(OldtimerDownloader, "url", fake_web_server.url("/oldtimer.ics"))

    BDD.GIVEN("a deterministic language detector that filters foreign event summaries")
    inputs = []
    def detect_language_of(text):
        inputs.append(text)
        summary = text.partition("\n")[0]
        if summary == "Foreign Oldtimer meeting":
            return Language.ENGLISH
        return Language.HUNGARIAN
    detector = Mock()
    detector.detect_language_of.side_effect = detect_language_of
    monkeypatch.setattr(OldtimerDownloader, "_lang_detector", detector)

    BDD.WHEN("all calendar events are downloaded and processed")
    result = asyncio.run(
        CrawlOrchestrator(crawler_filter="^oldtimernaptar$", jobs=1, future_only=True).run()
    )

    BDD.THEN("only Hungarian events retain their supported calendar fields")
    assert sorted(result, key=lambda row: row["oldtimernaptar_event"]["dtstart"]) == [
        {
            "oldtimernaptar_event": {
                "summary": "Minimal Oldtimer meeting",
                "dtstart": "2099-01-10T10:00:00",
            }
        },
        {
            "oldtimernaptar_event": {
                "summary": "Partial Oldtimer meeting",
                "dtstart": "2099-02-20T09:00:00",
                "dtend": "2099-02-20T17:00:00",
                "description": "<b>Bring the classic car.</b>",
            }
        },
        {
            "oldtimernaptar_event": {
                "summary": "Rich Oldtimer meeting",
                "dtstart": "2099-03-12",
                "dtend": "2099-03-13",
                "description": "<p>Club display and parade.</p>",
                "location": "Main square, Oldtown",
                "url": "https://www.facebook.com/events/12345678901",
            }
        },
    ]
    assert fake_web_server.requests == ["/oldtimer.ics"]
    assert inputs == [
        "Minimal Oldtimer meeting\n",
        "Partial Oldtimer meeting\n<b>Bring the classic car.</b>",
        "Rich Oldtimer meeting\n<p>Club display and parade.</p>",
        "Foreign Oldtimer meeting\nEnglish-only event details.",
    ]
