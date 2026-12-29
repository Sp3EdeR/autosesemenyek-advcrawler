import asyncio
from datetime import date

import pytest

from event_crawler import youngtimers_crawler
from event_crawler.main import CrawlOrchestrator
from event_crawler.youngtimers_crawler import YoungtimersCrawler


@pytest.mark.FEATURE("Collecting Youngtimers events")

def test_collects_all_youngtimers_events_and_merges_matching_ranges(
    fake_web_server, monkeypatch, BDD
):
    """Collect Youngtimers events from rows with mixed optional fields."""

    BDD.GIVEN("a loopback Youngtimers event table")
    fake_web_server.add(
        "/events",
        """
        <div class="eventControl"></div>
        <table class="eventlist"><tbody>
          <tr><td>2030-06-01</td><td>Open Garage, Kecskemét</td></tr>
          <tr>
            <td class="veteran talalkozo">2030-06-02</td><td>Rally, GYŐR</td>
          </tr>
          <tr>
            <td class="veteran talalkozo">2030-06-03</td><td>Rally, Gyor</td>
          </tr>
          <tr>
            <td class="club national">2030-06-05</td>
            <td>
              <a href="/esemenyek/retro-weekend-205">Retro Weekend, Szeged</a>
            </td>
          </tr>
        </tbody></table>
        """,
    )
    monkeypatch.setattr(YoungtimersCrawler, "url", fake_web_server.url("/events"))

    BDD.GIVEN("the current date is fixed for consistent testing")
    class FixedDate(date):
        @classmethod
        def today(cls):
            return cls(2030, 5, 1)
    monkeypatch.setattr(youngtimers_crawler, "date", FixedDate)

    BDD.WHEN("the orchestrator runs the Youngtimers crawler")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^youngtimersclub$", jobs=1).run())

    BDD.THEN("all events retain their available text, categories, URLs, and merged ranges")
    assert sorted(result, key=lambda row: row["youngtimersclub_event"]["dtstart"]) == [
        {
            "youngtimersclub_event": {
                "summary": "Open Garage, Kecskemét",
                "dtstart": "2030-06-01",
                "dtend": "2030-06-01",
            }
        },
        {
            "youngtimersclub_event": {
                "summary": "Rally, GYŐR",
                "dtstart": "2030-06-02",
                "dtend": "2030-06-03",
                "description": "Kategoriak: veteran, talalkozo",
            }
        },
        {
            "youngtimersclub_event": {
                "summary": "Retro Weekend, Szeged",
                "dtstart": "2030-06-05",
                "dtend": "2030-06-05",
                "description": "Kategoriak: club, national",
                "url": fake_web_server.url("/esemenyek/retro-weekend-205"),
            }
        },
    ]
