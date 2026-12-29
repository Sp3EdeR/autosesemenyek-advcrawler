import asyncio
import json

import pytest

from event_crawler.csajok_downloader import CsajokDownloader
from event_crawler.main import CrawlOrchestrator


@pytest.mark.FEATURE("Collecting events from the Csajok calendar")

def test_collecting_csajok_events_with_normalized_dates_and_times(
    fake_web_server, monkeypatch, BDD
):
    """Collecting all Csajok events with normalized dates and times."""

    BDD.GIVEN("a Csajok response with timed and all-day event variants")
    response = [
        {
            "calendar_timezone": "Europe/Budapest",
            "events": [
                {
                    "summary": "  Minimal   timed event  ",
                    "event_url": " https://example.test/minimal ",
                    "start": "2027-01-10T09:00:00",
                    "end": "",
                    "all_day": False,
                    "location": "Budapest, Magyarország",
                }
            ],
        },
        {
            "calendar_timezone": "Europe/Budapest",
            "events": [
                {
                    "summary": "Partial all-day event",
                    "event_url": "https://example.test/partial",
                    "start": "2027-02-14",
                    "end": "2027-02-16",
                    "all_day": True,
                    "location": "Balatonfüred, Magyarország",
                    "description": "  Multi-day calendar event  ",
                }
            ],
        },
        {
            "calendar_timezone": "Europe/Budapest",
            "events": [
                {
                    "summary": "Complete timed event",
                    "event_url": "https://example.test/complete",
                    "start": "2027-06-20T18:30:00",
                    "start_timezone": "Europe/Paris",
                    "end": "2027-06-20T22:15:00",
                    "end_timezone": "Europe/Budapest",
                    "all_day": False,
                    "location": "  Debrecen, Magyarország  ",
                    "description": "  Dinner and meetup  ",
                    "categories": ["motorcycle", "social"],
                }
            ],
        },
    ]
    fake_web_server.add("/events", json.dumps(response))
    handler = fake_web_server._server.RequestHandlerClass
    monkeypatch.setattr(handler, "do_POST", handler.do_GET, raising=False)
    monkeypatch.setattr(CsajokDownloader, "url", fake_web_server.url("/events"))

    BDD.GIVEN("a fake bright data API key is provided in env")
    monkeypatch.setenv("BRIGHTDATA_API_KEY", "test-key")

    BDD.WHEN("the Csajok downloader collects the loopback response")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^csajok$", jobs=1).run())

    BDD.THEN("the complete normalized event set is returned")
    assert sorted(result, key=lambda row: row["csajok_event"]["dtstart"]) == [
        {
            "csajok_event": {
                "summary": "Minimal timed event",
                "url": "https://example.test/minimal",
                "dtstart": "2027-01-10T09:00:00+01:00",
                "location": "Budapest, Magyarország",
            }
        },
        {
            "csajok_event": {
                "summary": "Partial all-day event",
                "url": "https://example.test/partial",
                "dtstart": "2027-02-14",
                "dtend": "2027-02-15",
                "location": "Balatonfüred, Magyarország",
                "description": "Multi-day calendar event",
            }
        },
        {
            "csajok_event": {
                "summary": "Complete timed event",
                "url": "https://example.test/complete",
                "dtstart": "2027-06-20T18:30:00+02:00",
                "dtend": "2027-06-20T22:15:00+02:00",
                "location": "Debrecen, Magyarország",
                "description": "Dinner and meetup",
                "categories": "motorcycle, social",
            }
        },
    ]
    assert fake_web_server.requests == ["/events"]
