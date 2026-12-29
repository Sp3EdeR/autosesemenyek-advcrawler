import json
import sys
from pathlib import Path

import pytest

from utilities import concat_events


@pytest.mark.FEATURE("Concatenating event arrays")

def test_concatenates_json_arrays_in_input_order(monkeypatch, capsys, BDD):
    """The concat-events CLI preserves rows and duplicates in input order."""

    BDD.GIVEN("two JSON event arrays with an event repeated across files")
    first = {"event": {"summary": "First"}}
    repeated = {"event": {"summary": "Repeated"}}
    Path("first.json").write_text(json.dumps([first, repeated]), encoding="utf-8")
    Path("second.json").write_text(json.dumps([repeated]), encoding="utf-8")
    output = Path("generated") / "events.json"
    monkeypatch.setattr(
        sys,
        "argv",
        ["concat-events", "first.json", "second.json", "--output", str(output)],
    )

    BDD.WHEN("the concat-events CLI combines the files")
    concat_events.main()

    BDD.THEN("the output retains the exact input order without deduplication")
    assert json.loads(output.read_text(encoding="utf-8")) == [first, repeated, repeated]
    assert capsys.readouterr().out == ("Concatenated 2 files into 3 output events.\n")
