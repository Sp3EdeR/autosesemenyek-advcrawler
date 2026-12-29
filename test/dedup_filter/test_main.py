import json
import sys
from pathlib import Path

import pytest

from dedup_filter import main as dedup_filter_main


@pytest.mark.FEATURE("Dedup filter CLI event filtering")

def test_retains_rows_without_an_autosesemenyek_source(monkeypatch, capsys, BDD):
    """The CLI retains every wrapped row without an autosesemenyek source key."""

    BDD.GIVEN("retained rows representing several source key combinations")
    retained_rows = [
        {
            "automagazin_event": {
                "summary": "Track day",
                "dtstart": "2027-06-12",
                "url": "https://example.invalid/track-day",
            }
        },
        {
            "google_evt, oldtimer_event": {
                "summary": "Cars and coffee",
                "description": None,
            }
        },
        {"legacy_event": {}},
        {"": {"summary": "Unspecified source"}},
        {},
    ]

    BDD.GIVEN("a local JSON list containing retained and filtered wrapped events")
    events = [
        *retained_rows[:2],
        {"autosesemenyek_event": {"summary": "Existing event"}},
        retained_rows[2],
        {"google_evt, autosesemenyek_event": {"summary": "Duplicate across sources"}},
        *retained_rows[3:],
    ]
    input_path = Path("dedup-input.json")
    output_path = Path("results") / "new-events.json"
    input_path.write_text(json.dumps(events), encoding="utf-8")
    monkeypatch.setattr(
        sys,
        "argv",
        ["dedup-filter", str(input_path), str(output_path)],
    )

    BDD.WHEN("the dedup filter CLI reads and filters the file")
    dedup_filter_main.main()

    BDD.THEN("the output file contains the complete retained list in input order")
    assert json.loads(output_path.read_text(encoding="utf-8")) == retained_rows

    BDD.THEN("the CLI reports the input and retained event counts")
    assert capsys.readouterr().out == ("Filtered 7 events into 5 output events.\n")
