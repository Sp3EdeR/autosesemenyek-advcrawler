import asyncio

import pytest

from event_crawler.main import CrawlOrchestrator
from event_crawler.v8team_downloader import (
    V8TeamDownloader,
    V8TeamUsEventsDownloader,
)


@pytest.mark.FEATURE("Collecting V8 Team events from calendar feeds")
@pytest.mark.parametrize(
    ("source_id", "expected_type"),
    [
        ("v8team", V8TeamDownloader),
        ("v8team_allus", V8TeamUsEventsDownloader),
    ],
)
def test_collects_v8_team_events_from_calendar_feeds(
    source_id, expected_type, fake_web_server, monkeypatch, BDD
):
    """Collect V8 Team events with optional fields and their preferred URLs."""

    BDD.GIVEN("a loopback calendar with minimal, partial, and complete events")
    calendar = "\r\n".join(
        [
            "BEGIN:VCALENDAR",
            "VERSION:2.0",
            "PRODID:-//Autosesemenyek Tests//EN",
            "BEGIN:VEVENT",
            "UID:minimal@example.test",
            "SUMMARY:Minimal V8 meetup",
            "DTSTART:20990110T090000Z",
            "END:VEVENT",
            "BEGIN:VEVENT",
            "UID:partial@example.test",
            "SUMMARY:V8 registration meetup",
            "DTSTART;VALUE=DATE:20990211",
            "DTEND;VALUE=DATE:20990213",
            (
                "DESCRIPTION:<p>Registration &amp; details</p>"
                "<p>https://entry.example.test/primary</p>"
                "<p>https://entry.example.test/final</p>"
            ),
            "END:VEVENT",
            "BEGIN:VEVENT",
            "UID:complete@example.test",
            "SUMMARY:Complete V8 show",
            "DTSTART:20990312T110000Z",
            "DTEND:20990312T170000Z",
            (
                "DESCRIPTION:Schedule https://info.example.test/v8-show "
                "Event https://www.facebook.com/events/123456789012/?ref=calendar"
            ),
            "LOCATION:Budapest\\, Track 8",
            "URL:https://organizer.example.test/v8-show",
            "END:VEVENT",
            "END:VCALENDAR",
            "",
        ]
    )
    fake_web_server.add("/v8team.ics", calendar)
    downloader_type = V8TeamDownloader.get_registry()[source_id]
    assert downloader_type is expected_type
    monkeypatch.setattr(downloader_type, "url", fake_web_server.url("/v8team.ics"))

    BDD.WHEN("each registered V8 Team calendar is downloaded")
    result = asyncio.run(CrawlOrchestrator(crawler_filter=f"^{source_id}$", jobs=1).run())

    BDD.THEN("the complete event collection is returned with preferred URLs")
    key = f"{source_id}_event"
    assert sorted(result, key=lambda row: row[key]["dtstart"]) == [
        {
            key: {
                "summary": "Minimal V8 meetup",
                "dtstart": "2099-01-10T09:00:00+00:00",
            }
        },
        {
            key: {
                "summary": "V8 registration meetup",
                "dtstart": "2099-02-11",
                "dtend": "2099-02-12",
                "description": ("Registration & details\nhttps://entry.example.test/primary"),
                "url": "https://entry.example.test/final",
            }
        },
        {
            key: {
                "summary": "Complete V8 show",
                "dtstart": "2099-03-12T11:00:00+00:00",
                "dtend": "2099-03-12T17:00:00+00:00",
                "description": (
                    "Schedule https://info.example.test/v8-show "
                    "Event https://www.facebook.com/events/"
                    "123456789012/?ref=calendar"
                ),
                "location": "Budapest, Track 8",
                "url": ("https://www.facebook.com/events/123456789012/?ref=calendar"),
            }
        },
    ]
    assert fake_web_server.requests == ["/v8team.ics"]
