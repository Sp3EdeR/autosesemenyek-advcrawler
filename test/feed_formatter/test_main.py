import json
import sys
from pathlib import Path

import pytest

from feed_formatter import main as formatter_main


@pytest.mark.FEATURE("Feed formatter CLI Markdown and validation reports")

def test_formats_wrapped_events_as_exact_ordered_markdown(monkeypatch, capsys, BDD):
    """The CLI formats rich, partial, and minimal events in start order."""

    BDD.GIVEN("wrapped events with rich and incomplete optional data")
    wrapped_events = [
        {
            "calendar_late": {
                "summary": 'Later <Track> & "Friends"',
                "dtstart": "2027-06-12 17:05:59",
                "dtend": "2027-06-12",
                "location": "  Circuit A&B  ",
                "url": "https://example.invalid/events/late",
                "description": "First <line> & next\nSecond line",
                "categories": "track & <open>",
            }
        },
        {
            "calendar_partial": {
                "summary": "Partial event",
                "dtstart": "2027-03-04T09:07:00Z",
                "dtend": " not-a-date ",
                "description": "<p>Meet at <strong>gate</strong>.</p>",
                "empty_optional": "",
            }
        },
        {
            "calendar_early": {
                "summary": "Early event",
                "dtstart": "2027-01-02",
            }
        },
    ]
    input_path = Path("events.json")
    output_path = Path("formatted.md")
    input_path.write_text(json.dumps(wrapped_events), encoding="utf-8")
    monkeypatch.setattr(
        sys,
        "argv",
        ["mkfeed", str(input_path), str(output_path)],
    )

    BDD.WHEN("the formatter CLI reads and writes the files")
    formatter_main.main()

    BDD.THEN("the output has exact event order, escaping, dates, and details")
    expected = (
        "# Aut\u00f3s Esem\u00e9nyek Feed\n\n"
        "Ez a k\u00fcl\u00f6nb\u00f6z\u0151 aut\u00f3s napt\u00e1rakb\u00f3l gy\u0171jt\u00f6tt, "
        "egyes\u00edtett esem\u00e9ny lista.\n\n"
        "## Early event\n\n"
        "| | | |\n"
        "|---|---|---|\n"
        "| 2027-01-02 |  |  |\n\n"
        "<details><summary><b>Src id</b>: calendar_early</summary>\n"
        "</details>\n\n"
        "---\n\n"
        "## Partial event\n\n"
        "| | | |\n"
        "|---|---|---|\n"
        "| 2027-03-04 09:07 | not-a-date |  |\n\n"
        "<details><summary><b>Description</b></summary>\n"
        "<p>Meet at <strong>gate</strong>.</p>\n"
        "</details>\n"
        "<details><summary><b>Src id</b>: calendar_partial</summary>\n"
        "</details>\n\n"
        "---\n\n"
        '## <a href="https://example.invalid/events/late" target="_blank" '
        'rel="noopener noreferrer">Later &lt;Track&gt; &amp; '
        "&quot;Friends&quot;</a>\n\n"
        "| | | |\n"
        "|---|---|---|\n"
        '| 2027-06-12 17:05 | 2027-06-12 | <a href="https://www.google.com/maps?'
        'q=Circuit+A%26B" target="_blank" rel="noopener noreferrer">'
        "Circuit A&amp;B</a> |\n\n"
        "<details><summary><b>Description</b></summary>\n"
        "First &lt;line&gt; &amp; next<br>\n"
        "Second line\n"
        "</details>\n"
        "<details><summary><b>Categories</b>: track &amp; &lt;open&gt;</summary>\n"
        "</details>\n"
        "<details><summary><b>Src id</b>: calendar_late</summary>\n"
        "</details>\n\n"
        "---\n\n"
    )
    assert output_path.read_text(encoding="utf-8") == expected

    BDD.THEN("the CLI reports the successful file result")
    captured = capsys.readouterr()
    assert captured.out == "Wrote 3 events to formatted.md\n"
    assert captured.err == ""


def test_reports_every_event_missing_a_required_field(monkeypatch, capsys, BDD):
    """The CLI reports missing and empty required fields and writes no events."""

    BDD.GIVEN("wrapped events with invalid required start and summary fields")

    wrapped_events = [
        {"missing_dtstart": {"summary": "No start"}},
        {"empty_dtstart": {"summary": "Empty start", "dtstart": ""}},
        {"missing_summary": {"dtstart": "2027-07-01"}},
        {"empty_summary": {"summary": "", "dtstart": "2027-07-02"}},
    ]
    input_path = Path("invalid-events.json")
    output_path = Path("empty-feed.md")
    input_path.write_text(json.dumps(wrapped_events), encoding="utf-8")
    monkeypatch.setattr(
        sys,
        "argv",
        ["mkfeed", str(input_path), str(output_path)],
    )

    BDD.WHEN("the formatter CLI filters the wrapped events")
    formatter_main.main()

    BDD.THEN("the required-field report identifies every invalid event")
    captured = capsys.readouterr()
    assert captured.out == (
        "Events missing dtstart or summary:\n"
        "  - {'summary': 'No start', 'src_id': 'missing_dtstart'}\n"
        "  - {'summary': 'Empty start', 'dtstart': '', 'src_id': 'empty_dtstart'}\n"
        "  - {'dtstart': '2027-07-01', 'src_id': 'missing_summary'}\n"
        "  - {'summary': '', 'dtstart': '2027-07-02', 'src_id': 'empty_summary'}\n"
        "Wrote 0 events to empty-feed.md\n"
    )
    assert captured.err == ""

    BDD.THEN("the empty feed contains only the Markdown introduction")
    assert output_path.read_text(encoding="utf-8") == (
        "# Aut\u00f3s Esem\u00e9nyek Feed\n\n"
        "Ez a k\u00fcl\u00f6nb\u00f6z\u0151 aut\u00f3s napt\u00e1rakb\u00f3l gy\u0171jt\u00f6tt, "
        "egyes\u00edtett esem\u00e9ny lista.\n\n"
    )
