import asyncio

import pytest

from event_crawler.main import CrawlOrchestrator
from event_crawler.tuningevent_crawler import TuningeventCrawler


@pytest.mark.FEATURE("Collecting Tuningevent events from mixed event cards")

def test_collects_tuningevent_events_with_dates_coordinates_and_optional_fields(
    fake_web_server, monkeypatch, BDD
):
    """Collect complete Tuningevent events with source dates and map coordinates."""

    BDD.GIVEN("cards with minimal partial and complete optional event data")
    fake_web_server.add(
        "/events",
        """
        <main>
          <article class="eventCard">
            <h2>Teli indulás</h2>
            <a class="eventDetailsButton" href="events/teli-indulas">Details</a>
            <div class="eventDateLine">2030. január 12. 09:05</div>
            <div class="eventLocation"></div><div class="eventCardDescription"></div>
          </article>
          <article class="eventCard">
            <h2>Nyári túra</h2>
            <a class="eventDetailsButton" href="/rendezvenyek/nyari-tura">Details</a>
            <div class="eventDateLine">
              2030. július 6. 10:30 – 2030. ismeretlen 7. 18:45
            </div>
            <div class="eventLocation">Balaton északi part</div>
            <div class="eventCardDescription"></div>
            <a href="https://www.google.com/maps/?q=Balaton">Map</a>
          </article>
          <article class="eventCard">
            <h2>Teljes hétvége</h2>
            <a class="eventDetailsButton" href="esemenyek/teljes-hetvege">Details</a>
            <div class="eventDateLine">
              2030. augusztus 3. 08:15 – 2030. augusztus 4. 19:00
            </div>
            <div class="eventLocation">Hungaroring</div>
            <div class="eventCardDescription">Szombat és vasárnap pályanap</div>
            <a href="https://www.google.com/maps/dir/?destination=-33.8688%2C151.2093">
              Map
            </a>
          </article>
        </main>
        <footer></footer>
        """,
    )
    monkeypatch.setattr(TuningeventCrawler, "url", fake_web_server.url("/events"))

    BDD.WHEN("the orchestrator runs the Tuningevent crawler")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^tuningevent$", jobs=1).run())

    BDD.THEN("all cards retain available fields with Budapest dates and coordinates")
    assert result == [
        {
            "tuningevent_event": {
                "summary": "Teli indulás",
                "location": "",
                "dtstart": "2030-01-12T09:05:00+01:00",
                "description": "",
                "url": fake_web_server.url("/events/teli-indulas"),
            }
        },
        {
            "tuningevent_event": {
                "summary": "Nyári túra",
                "location": "Balaton északi part",
                "dtstart": "2030-07-06T10:30:00+02:00",
                "description": "",
                "url": fake_web_server.url("/rendezvenyek/nyari-tura"),
            }
        },
        {
            "tuningevent_event": {
                "summary": "Teljes hétvége",
                "location": "Hungaroring",
                "dtstart": "2030-08-03T08:15:00+02:00",
                "description": "Szombat és vasárnap pályanap",
                "url": fake_web_server.url("/esemenyek/teljes-hetvege"),
                "dtend": "2030-08-04T19:00:00+02:00",
                "geo": "-33.8688;151.2093",
            }
        },
    ]
