import json
import sys
from pathlib import Path

import pytest

from event_url_filter import main as filter_main


@pytest.mark.FEATURE("Facebook event URL filtering from local feeds")

def test_filters_matching_event_ids_and_writes_complete_output(monkeypatch, capsys, BDD):
    """The CLI retains rows without an exact Facebook event ID match."""

    BDD.GIVEN("rich and minimal events and two local JSON filter feeds")
    exact_match = {
        "calendar_event": {
            "summary": "Track day",
            "dtstart": "2027-06-12T08:30:00+02:00",
            "dtend": "2027-06-12T17:00:00+02:00",
            "location": "Example Circuit",
            "url": "https://www.facebook.com/events/111111111/?ref=event",
            "description": "A complete event",
        }
    }
    share_match = {
        "crawler_event": {
            "summary": "Cars and coffee",
            "url": "https://m.facebook.com/events/coffee-day/222222222",
        },
        "source_event": {"url": "https://example.invalid/event/coffee"},
    }
    share_url = {
        "manual_event": {
            "summary": "Shared event",
            "url": "https://www.facebook.com/share/p/333333333/",
        }
    }
    malformed_url = {"manual_event": {"url": "https://www.facebook.com/events/not-an-id"}}
    unrelated_url = {
        "crawler_event": {
            "url": "https://example.invalid/events/111111111/",
            "summary": "An unrelated host",
        }
    }
    minimal_event = {"google_evt": {"url": "https://fb.com/events/444444444"}}
    events = [
        exact_match,
        share_match,
        share_url,
        malformed_url,
        unrelated_url,
        minimal_event,
    ]
    input_path = Path("events.json")
    input_path.write_text(json.dumps(events), encoding="utf-8")

    first_filter = [
        {
            "calendar_event": {
                "url": "https://facebook.com/events/111111111",
                "summary": "Already present",
            }
        },
        {"manual_event": {"url": "https://www.facebook.com/share/v/777777777/"}},
        {"manual_event": {"url": "https://www.facebook.com/events/missing-id"}},
    ]
    second_filter = [
        {"calendar_event": {"url": "https://www.facebook.com/share/222222222/"}},
        {"calendar_event": {"url": "https://example.invalid/events/444444444"}},
        {"calendar_event": {"url": "https://facebook.invalid/events/333333333"}},
    ]
    first_filter_path = Path("calendar-feed.json")
    second_filter_path = Path("previous-events.json")
    first_filter_path.write_text(json.dumps(first_filter), encoding="utf-8")
    second_filter_path.write_text(json.dumps(second_filter).replace("/", r"\/"), encoding="utf-8")
    output_path = Path("generated") / "filtered-events.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "event-url-filter",
            str(input_path),
            "--filter",
            str(first_filter_path),
            "--filter",
            str(second_filter_path),
            "--output",
            str(output_path),
        ],
    )

    BDD.WHEN("the event URL filter CLI processes every feed")
    filter_main.main()

    BDD.THEN("only the complete nonmatching rich and minimal rows remain")
    retained = [share_url, malformed_url, unrelated_url, minimal_event]
    assert json.loads(output_path.read_text(encoding="utf-8")) == retained
    assert output_path.is_file()
    assert capsys.readouterr().out == "Filtered 6 events into 4 output events.\n"
