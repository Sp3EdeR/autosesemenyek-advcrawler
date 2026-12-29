import asyncio

import pytest

from event_crawler.google_downloader import GoogleDownloader
from event_crawler.main import CrawlOrchestrator


@pytest.mark.FEATURE("Collecting Google CSV event records")

def test_collects_google_csv_events_from_loopback(fake_web_server, monkeypatch, BDD):
    """Google CSV event collection includes minimal, partial, and full records."""

    BDD.GIVEN("a loopback Google CSV with varying optional event values")
    csv = "\n".join(
        [
            "url,start,summary,location,description",
            "https://events.example/minimal,,,,",
            ('https://events.example/partial,2026-10-03,"Partial event",,'),
            (
                "https://events.example/full,2026-11-12 09:30,"
                '"Full event","Main Hall","Doors open at 09:00"'
            ),
        ]
    )
    fake_web_server.add("/events.csv", csv)
    monkeypatch.setattr(GoogleDownloader, "url", fake_web_server.url("/events.csv"))

    BDD.WHEN("the Google downloader collects the CSV")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^google$", jobs=1).run())

    BDD.THEN("all records retain only their available values in URL-first order")
    assert result == [
        {
            "google_evt": {
                "url": "https://events.example/full",
                "dtstart": "2026-11-12 09:30",
                "summary": "Full event",
                "location": "Main Hall",
                "description": "Doors open at 09:00",
            }
        },
        {
            "google_evt": {
                "url": "https://events.example/partial",
                "dtstart": "2026-10-03",
                "summary": "Partial event",
            }
        },
        {"google_evt": {"url": "https://events.example/minimal"}},
    ]
    assert all(list(row["google_evt"])[0] == "url" for row in result)
    assert fake_web_server.requests == ["/events.csv"]
