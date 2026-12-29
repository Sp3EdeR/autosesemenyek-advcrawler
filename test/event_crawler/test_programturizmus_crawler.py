import asyncio

import pytest

from event_crawler.main import CrawlOrchestrator
from event_crawler.programturizmus_crawler import ProgramturizmusCrawler


@pytest.mark.FEATURE("Collecting Programturizmus events from listing rows")

def test_collecting_programturizmus_events_with_varied_details(fake_web_server, monkeypatch, BDD):
    """Collect Programturizmus events with minimal, partial, and complete listing details."""

    BDD.GIVEN("Programturizmus listing rows contain varied categories and details")
    fake_web_server.add(
        "/events",
        """
        <div class="d-desktop">
          <div class="table-list"><div class="content-list">
            <div class="descriptionWrapper">
              <p class="menu-button">2030.04.06.</p>
              <h2>Spring garage</h2>
            </div>
            <div class="descriptionWrapper">
              <p class="menu-button">2030.05.11. - 2030.05.12.</p>
              <p class="label"> </p><h2>Track day</h2>
              <div class="titleContainer">
                <a href="https://events.example/track-day">Details</a>
              </div>
              <div class="locationContainer"><a>Kakucs Ring</a></div>
            </div>
          </div></div>
          <div class="pagination">
            <a class="active" href="#">1</a><a href="/second">2</a>
          </div>
        </div>
        """,
    )
    fake_web_server.add(
        "/second",
        """
        <div class="d-desktop">
          <div class="table-list"><div class="content-list">
            <div class="descriptionWrapper">
              <p class="menu-button">Program: 2030.06.07. - 2030.06.09.</p>
              <p class="label">Rally category</p><h2>Ignored heading</h2>
              <div class="titleContainer">
                <a href="/events/summer-rally?round=2">Details</a>
              </div>
              <div class="locationContainer"><a>Balaton Park</a></div>
              <p class="body">Full details for all visitors</p>
            </div>
          </div></div>
          <div class="pagination">
            <a class="active" href="#">2</a>
          </div>
        </div>
        """,
    )
    monkeypatch.setattr(ProgramturizmusCrawler, "url", fake_web_server.url("/events"))

    BDD.WHEN("the orchestrator runs the Programturizmus crawler")
    rows = asyncio.run(CrawlOrchestrator(crawler_filter="^programturizmus$", jobs=1).run())

    BDD.THEN("all events and source-specific fields are collected")
    assert sorted(rows, key=lambda row: row["programturizmus_event"]["dtstart"]) == [
        {
            "programturizmus_event": {
                "summary": "Spring garage",
                "dtstart": "2030-04-06",
            }
        },
        {
            "programturizmus_event": {
                "summary": "Track day",
                "dtstart": "2030-05-11",
                "dtend": "2030-05-12",
                "url": "https://events.example/track-day",
                "location": "Kakucs Ring",
            }
        },
        {
            "programturizmus_event": {
                "summary": "Rally category",
                "dtstart": "2030-06-07",
                "dtend": "2030-06-09",
                "url": fake_web_server.url("/events/summer-rally?round=2"),
                "location": "Balaton Park",
                "description": "Full details for all visitors",
            }
        },
    ]
    assert [path for path in fake_web_server.requests if path != "/favicon.ico"] == [
        "/events",
        "/second",
    ]
