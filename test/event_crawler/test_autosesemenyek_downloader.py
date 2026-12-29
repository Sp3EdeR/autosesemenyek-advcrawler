import asyncio
from datetime import UTC, datetime

import pytest

import utilities.time as crawler_time
from event_crawler.autosesemenyek_downloader import AutosesemenyekDownloader
from event_crawler.main import CrawlOrchestrator
from test.fakes.http_server import FakeHttpResponse


@pytest.mark.FEATURE("Collecting events from Autosesemenyek")

def test_collecting_events_from_autosesemenyek(fake_web_server, monkeypatch, BDD):
    """Collecting events from Autosesemenyek."""

    BDD.GIVEN("a realistic Autosesemenyek CSV response")
    csv_text = (
        "start,summary,calid,end,location,description\r\n"
        "2026-08-15T08:30:00+02:00,  Morning Drive  ,7a,,,\r\n"
        "2026-08-22T00:00:00+00:00, Heritage Weekend ,00BEEF,"
        "2026-08-24T00:00:00+00:00,,\r\n"
        "2026-09-05T09:15:00+02:00, Grand Tour ,aBc123-meetup,"
        '2026-09-05T17:00:00+02:00,"Race Circuit, Gate 2",'
        "Registration opens at 08:00; coffee included.\r\n"
    )
    fake_web_server.add(
        "/events.csv",
        FakeHttpResponse(body=csv_text, content_type="text/csv; charset=utf-8"),
    )
    monkeypatch.setattr(AutosesemenyekDownloader, "url", fake_web_server.url("/events.csv"))

    BDD.GIVEN("the fixed startup time for future-event filtering")
    monkeypatch.setattr(crawler_time, "_STARTUP_TIME", datetime(2026, 7, 1, tzinfo=UTC))

    BDD.WHEN("the future events are downloaded")
    events = asyncio.run(
        CrawlOrchestrator(crawler_filter="^autosesemenyek$", jobs=1, future_only=True).run()
    )

    BDD.THEN("the complete collected event set is returned")
    assert sorted(events, key=lambda row: next(iter(row.values()))["dtstart"]) == [
        {
            "autosesemenyek_7a": {
                "summary": "Morning Drive",
                "dtstart": "2026-08-15T08:30:00+02:00",
            }
        },
        {
            "autosesemenyek_00BEEF": {
                "summary": "Heritage Weekend",
                "dtstart": "2026-08-22",
                "dtend": "2026-08-23",
            }
        },
        {
            "autosesemenyek_aBc123": {
                "summary": "Grand Tour",
                "dtstart": "2026-09-05T09:15:00+02:00",
                "dtend": "2026-09-05T17:00:00+02:00",
                "location": "Race Circuit, Gate 2",
                "description": "Registration opens at 08:00; coffee included.",
            }
        },
    ]

    BDD.THEN("UTC midnight ranges are normalized to inclusive dates")
    assert events[0]["autosesemenyek_00BEEF"]["dtstart"] == "2026-08-22"
    assert events[0]["autosesemenyek_00BEEF"]["dtend"] == "2026-08-23"

    BDD.THEN("summaries and calendar IDs are normalized")
    assert events[1]["autosesemenyek_7a"]["summary"] == "Morning Drive"
    assert next(iter(events[2])) == "autosesemenyek_aBc123"

    BDD.THEN("the CSV endpoint was requested once")
    assert fake_web_server.requests == ["/events.csv"]
