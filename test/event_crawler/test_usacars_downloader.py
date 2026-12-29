import asyncio

import pytest

from event_crawler.main import CrawlOrchestrator
from event_crawler.usacars_downloader import UsacarsDownloader


@pytest.mark.FEATURE("USA Cars events are collected from an iCalendar feed")

def test_collects_complete_usa_cars_events(fake_web_server, monkeypatch, BDD):
    """Minimal, partial, and richly described USA Cars events are collected."""

    BDD.GIVEN("a loopback calendar with three differently detailed events")
    calendar = "\r\n".join(
        [
            "BEGIN:VCALENDAR",
            "VERSION:2.0",
            "PRODID:-//Autosesemenyek Tests//EN",
            "BEGIN:VEVENT",
            "UID:minimal@example.test",
            "SUMMARY:Minimal meetup",
            "DTSTART:20990110T090000Z",
            "END:VEVENT",
            "BEGIN:VEVENT",
            "UID:partial@example.test",
            "SUMMARY:Registration meetup",
            "DTSTART:20990211T100000Z",
            ("DESCRIPTION:<p>Registration &amp; rules</p><p>https://usa.test/register</p>"),
            "URL:https://usa.test/registration",
            "END:VEVENT",
            "BEGIN:VEVENT",
            "UID:complete@example.test",
            "SUMMARY:Complete USA show",
            "DTSTART:20990312T110000Z",
            "DTEND:20990312T160000Z",
            "LOCATION:Budapest\\, Track 4",
            (
                "DESCRIPTION:<p>Full schedule &amp; map</p>"
                "<p>Info: https://usa.test/full</p>"
                "<p>Esemény: https://www.facebook.com/events/123456789012/?ref=calendar</p>"
            ),
            "URL:https://usa.test/official",
            "END:VEVENT",
            "END:VCALENDAR",
            "",
        ]
    )
    fake_web_server.add("/usacars.ics", calendar)
    monkeypatch.setattr(UsacarsDownloader, "url", fake_web_server.url("/usacars.ics"))

    BDD.WHEN("the USA Cars calendar is downloaded")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^usacars$", jobs=1).run())

    BDD.THEN("every event is returned with clean descriptions and preferred URLs")
    assert sorted(result, key=lambda row: row["usacars_event"]["dtstart"]) == [
        {
            "usacars_event": {
                "summary": "Minimal meetup",
                "dtstart": "2099-01-10T09:00:00+00:00",
            }
        },
        {
            "usacars_event": {
                "summary": "Registration meetup",
                "dtstart": "2099-02-11T10:00:00+00:00",
                "description": "Registration & rules\nhttps://usa.test/register",
            }
        },
        {
            "usacars_event": {
                "summary": "Complete USA show",
                "dtstart": "2099-03-12T11:00:00+00:00",
                "dtend": "2099-03-12T16:00:00+00:00",
                "description": "Full schedule & map\nInfo: https://usa.test/full",
                "location": "Budapest, Track 4",
                "url": "https://www.facebook.com/events/123456789012",
            }
        },
    ]
    assert fake_web_server.requests == ["/usacars.ics"]
