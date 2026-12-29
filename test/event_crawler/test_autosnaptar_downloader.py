import asyncio
import json
from datetime import date, datetime

import pytest

from event_crawler import autosnaptar_downloader
from event_crawler.autosnaptar_downloader import AutosnaptarDownloader
from event_crawler.main import CrawlOrchestrator
from test.fakes.http_server import FakeHttpResponse, _Handler


@pytest.mark.FEATURE("Collecting events from Autos Naptar")

def test_collecting_events_from_autos_naptar(fake_web_server, monkeypatch, BDD):
    """Collecting events from Autos Naptar."""

    BDD.GIVEN("a loopback Autos Naptar response with varying event details")
    events = [
        {
            "title": "Minimal event",
            "date_start": "2030-05-20",
        },
        {
            "title": "Regional event",
            "date_start": "2030-06-01",
            "date_end": "2030-06-02",
            "city": "Kecskemet",
            "description_short": "A two-day regional meeting.",
        },
        {
            "title": "Complete event",
            "date_start": "2030-07-10",
            "date_end": "2030-07-12",
            "city": "Budapest",
            "id": 42,
            "link_rewrite": "complete-event",
            "description_short": "Full event details.",
            "type_title": "Track day",
            "organizer": "Autos Club",
            "flags": "Registration|Food|Camping",
        },
    ]
    fake_web_server.add(
        "/site/search",
        FakeHttpResponse(json.dumps(events), content_type="application/json"),
    )
    monkeypatch.setattr(_Handler, "do_POST", _Handler.do_GET, raising=False)
    monkeypatch.setattr(AutosnaptarDownloader, "url", fake_web_server.url("/site/search"))

    BDD.GIVEN("the current date is fixed for consistent testing")
    class FixedDate(date):
        @classmethod
        def today(cls):
            return cls(2030, 5, 10)
    class FixedDateTime(datetime):
        @classmethod
        def today(cls):
            return cls(2030, 5, 10, 8, 30)
    monkeypatch.setattr(autosnaptar_downloader, "date", FixedDate)
    monkeypatch.setattr(autosnaptar_downloader, "datetime", FixedDateTime)

    BDD.WHEN("the Autos Naptar downloader collects the response")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^autosnaptar$", jobs=1).run())

    BDD.THEN("all events and their applicable fields are returned")
    assert sorted(result, key=lambda row: row["autosnaptar_event"]["dtstart"]) == [
        {
            "autosnaptar_event": {
                "summary": "Minimal event",
                "dtstart": "2030-05-20",
            }
        },
        {
            "autosnaptar_event": {
                "summary": "Regional event",
                "dtstart": "2030-06-01",
                "dtend": "2030-06-02",
                "location": "Kecskemet",
                "description": "A two-day regional meeting.",
            }
        },
        {
            "autosnaptar_event": {
                "summary": "Complete event",
                "dtstart": "2030-07-10",
                "dtend": "2030-07-12",
                "location": "Budapest",
                "url": "https://autosnaptar.hu/42-complete-event",
                "description": (
                    "Full event details.\n"
                    "Tipus: Track day\n"
                    "Szervezo: Autos Club\n"
                    "Jellemzok: Registration, Food, Camping"
                ),
            }
        },
    ]
    assert fake_web_server.requests == ["/site/search"]
