import asyncio
import json

import pytest

from event_crawler.main import CrawlOrchestrator
from event_crawler.motorsportmarket_downloader import MotorsportmarketDownloader


@pytest.mark.FEATURE("Motorsportmarket downloads complete event collections")

def test_collects_complete_embedded_listing_set(fake_web_server, monkeypatch, BDD):
    """Collect Motorsportmarket events with mixed optional listing data."""

    BDD.GIVEN("a local page with organizer and calendar listing rows")
    organizer_rows = [
        [
            "Rally",
            "2027-01-10",
            "",
            "",
            "  Minimal\nRally  ",
            [],
            "https://events.example.hu/minimal",
            "",
            {"organizer": "Demo"},
        ],
        [
            "Karting",
            "2027-02-20",
            "",
            "  Kakucs  ",
            "Partial Cup",
            ["Club", "Karting", "Club"],
            "/events/partial",
            "",
            {"organizer": "Karting Club"},
        ],
        [
            "Racing",
            "2027-03-01",
            "2027-03-03",
            " Hungaroring ",
            "\u27a4 RACE \u00b7  Complete   Cup ",
            ["Racing", "Sprint"],
            "/events/complete?year=2027",
            "  Complete event details.  ",
            {"organizer": "Race Club"},
        ],
        [
            "Rally",
            "2027-04-01",
            "",
            "Balaton Park",
            "Excluded Mnasz Event",
            [],
            "https://calendar.mnasz.hu/event/1",
            "",
            {"organizer": "MNASZ"},
        ],
    ]
    calendar_rows = [
        [
            "Endurance",
            "2027-05-05",
            "",
            "Euro-Ring",
            "International Endurance",
            [],
            "https://international.example/events/endurance",
            "",
        ],
        [
            "Junk",
            "2027-06-01",
            "2027-06-02",
            "Foreign Track",
            "Excluded Foreign Listing",
            ["Unrelated"],
            "https://foreign.example/events/junk",
            "Not a Hungarian listing.",
        ],
    ]
    page = (
        "<html><body>"
        f'<script id="mm-race-calendar-js-extra">'
        f"window.organizers = {json.dumps({'rows': organizer_rows})};"
        "</script>"
        f'<script id="mm-race-data-js" type="application/json">'
        f"const calendar = {json.dumps({'rows': calendar_rows})};"
        "</script>"
        "</body></html>"
    )
    source_url = fake_web_server.url("/kategoria/esemenyek/")
    fake_web_server.add("/kategoria/esemenyek/", page)
    monkeypatch.setattr(MotorsportmarketDownloader, "url", source_url)

    BDD.WHEN("the downloader collects both embedded listing sets")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^motorsportmarket$", jobs=1).run())

    BDD.THEN("the complete accepted set preserves source-specific event fields")
    assert fake_web_server.requests == ["/kategoria/esemenyek/"]
    assert sorted(result, key=lambda row: row["motorsportmarket_event"]["dtstart"]) == [
        {
            "motorsportmarket_event": {
                "summary": "Minimal Rally",
                "dtstart": "2027-01-10",
                "url": "https://events.example.hu/minimal",
                "categories": "Rally",
            }
        },
        {
            "motorsportmarket_event": {
                "summary": "Partial Cup",
                "dtstart": "2027-02-20",
                "url": fake_web_server.url("/events/partial"),
                "categories": "Karting, Club",
                "location": "Kakucs",
            }
        },
        {
            "motorsportmarket_event": {
                "summary": "Complete Cup",
                "dtstart": "2027-03-01",
                "url": fake_web_server.url("/events/complete?year=2027"),
                "categories": "Racing, Sprint",
                "dtend": "2027-03-03",
                "location": "Hungaroring",
                "description": "Complete event details.",
            }
        },
        {
            "motorsportmarket_event": {
                "summary": "International Endurance",
                "dtstart": "2027-05-05",
                "url": "https://international.example/events/endurance",
                "categories": "Endurance",
                "location": "Euro-Ring",
            }
        },
    ]
