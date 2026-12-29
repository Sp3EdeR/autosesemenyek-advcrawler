import asyncio
import json

import pytest

from event_crawler.automagazin_crawler import AutomagazinCrawler
from event_crawler.main import CrawlOrchestrator


@pytest.mark.FEATURE("Automagazin event collection")

def test_collects_and_decodes_json_ld_events_without_duplicates(fake_web_server, monkeypatch, BDD):
    """Collect Automagazin events from JSON-LD with mixed optional data."""

    BDD.GIVEN("JSON-LD scripts contain minimal partial complete and duplicate events")
    minimal = {
        "@type": "Event",
        "name": "  Minimal \n event  ",
        "startDate": "2027-04-10T09:00:00+02:00",
    }
    partial = {
        "@type": "Event",
        "name": "Partial event",
        "startDate": "2027-05-02",
        "url": "https://events.example/partial",
        "location": {"name": "Partial Place"},
    }
    complete = {
        "@type": "Event",
        "name": "  Complete &amp;   weekend  ",
        "startDate": "2027-06-12T18:30:00+02:00",
        "endDate": "2027-06-13T16:00:00+02:00",
        "url": "https://events.example/complete",
        "location": {
            "name": "Oldtimer &amp; Club",
            "address": {
                "addressLocality": "Budapest",
                "streetAddress": "1. K&#246;r&#250;t",
            },
        },
        "description": "Full &amp; details\\nSecond line",
    }
    fake_web_server.add(
        "/events",
        (
            "<section class='tribe-events'>"
            "<ul class='calendar-list'></ul>"
            f"<script type='application/ld+json'>{json.dumps([minimal, partial])}</script>"
            "<script type='application/ld+json'>"
            f"{json.dumps([complete, complete, minimal])}</script>"
            "</section>"
        ),
    )
    monkeypatch.setattr(AutomagazinCrawler, "url", fake_web_server.url("/events"))

    BDD.WHEN("the orchestrator runs the Automagazin crawler")
    rows = asyncio.run(CrawlOrchestrator(crawler_filter="^automagazin$", jobs=1).run())

    BDD.THEN("it returns decoded unique events with only available optional fields")
    assert sorted(rows, key=lambda row: row["automagazin_event"]["dtstart"]) == [
        {"automagazin_event": {"summary": "Minimal event", "dtstart": "2027-04-10"}},
        {
            "automagazin_event": {
                "summary": "Partial event",
                "dtstart": "2027-05-02",
                "url": "https://events.example/partial",
                "location": "Partial Place",
            }
        },
        {
            "automagazin_event": {
                "summary": "Complete & weekend",
                "dtstart": "2027-06-12",
                "dtend": "2027-06-13",
                "url": "https://events.example/complete",
                "location": "1. K\u00f6r\u00fat, Budapest, Oldtimer & Club",
                "description": "Full & details\nSecond line",
            }
        },
    ]
