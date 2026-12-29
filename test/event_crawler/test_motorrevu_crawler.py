import asyncio

import pytest

from event_crawler.main import CrawlOrchestrator
from event_crawler.motorrevu_crawler import MotorrevuCrawler


@pytest.mark.FEATURE("Collecting Motorrevu events from calendar rows")

def test_collecting_motorrevu_events_from_calendar_rows(fake_web_server, monkeypatch, BDD):
    """A complete Motorrevu calendar is collected and consecutive dates are merged."""

    BDD.GIVEN("calendar rows with minimal, partial, and complete event fields")
    fake_web_server.add(
        "/calendar",
        """
        <div class="em-calendar" data-year="2030" data-month="6">
          <div class="em-cal-body" style="min-height: 1px">
            <div class="em-cal-day eventful">
              <div class="em-cal-day-date"
                   data-date="2030-06-08" data-timestamp="1907241600"></div>
            </div>
            <div class="em-cal-day eventful">
              <div class="em-cal-day-date"
                   data-date="2030-06-09" data-timestamp="1907328000"></div>
            </div>
            <div class="em-cal-day eventful">
              <div class="em-cal-day-date"
                   data-date="2030-06-10" data-timestamp="1907414400"></div>
            </div>
            <div class="em-cal-day eventful">
              <div class="em-cal-day-date"
                   data-date="2030-06-15" data-timestamp="1907846400"></div>
            </div>
          </div>
          <a class="em-calnav-next" data-disabled="1" href="#">Next</a>
        </div>
        <div class="em-cal-date-content" data-calendar-date="1907241600">
          <span class="em-item-name"><a href="events/open-garage">Open Garage</a></span>
        </div>
        <div class="em-cal-date-content" data-calendar-date="1907328000">
          <span class="em-item-name">
            <a href="/events/weekend-rally">Weekend Rally, Kakucs Ring, Kakucs</a>
          </span>
        </div>
        <div class="em-cal-date-content" data-calendar-date="1907414400">
          <span class="em-item-name">
            <a href="/events/weekend-rally">Weekend Rally, Kakucs Ring, Kakucs</a>
          </span>
        </div>
        <div class="em-cal-date-content" data-calendar-date="1907846400">
          <span class="em-item-name">
            <a href="events/city-ride">City Ride, Budapest</a>
          </span>
        </div>
        """,
    )
    monkeypatch.setattr(MotorrevuCrawler, "url", fake_web_server.url("/calendar"))

    BDD.WHEN("the orchestrator runs the Motorrevu crawler")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^motorrevu$", jobs=1).run())

    BDD.THEN("all calendar events are collected and consecutive event rows form one range")
    assert sorted(result, key=lambda row: row["motorrevu_event"]["dtstart"]) == [
        {
            "motorrevu_event": {
                "summary": "Open Garage",
                "url": fake_web_server.url("/events/open-garage"),
                "dtstart": "2030-06-08",
                "dtend": "2030-06-08",
            }
        },
        {
            "motorrevu_event": {
                "summary": "Weekend Rally",
                "url": fake_web_server.url("/events/weekend-rally"),
                "dtstart": "2030-06-09",
                "dtend": "2030-06-10",
                "location": "Kakucs Ring, Kakucs",
            }
        },
        {
            "motorrevu_event": {
                "summary": "City Ride",
                "url": fake_web_server.url("/events/city-ride"),
                "dtstart": "2030-06-15",
                "dtend": "2030-06-15",
                "location": "Budapest",
            }
        },
    ]
