import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from event_clusterizer import main as clusterizer_main


@pytest.mark.FEATURE("Event clusterizer process dispatch")

def test_process_cli_loads_merges_and_saves_wrapped_events(monkeypatch, capsys, BDD):
    """The process CLI merges wrapped events without loading a real model."""

    BDD.GIVEN("three local wrapped event lists and a fake dedupe module")
    rich_event = {
        "summary": "Hungaroring summer track day",
        "dtstart": "2030-07-20T08:00:00+02:00",
        "dtend": "2030-07-20T17:00:00+02:00",
        "location": "Hungaroring, Jánoshalmi pályán",
        "description": "A full-day track event.",
        "url": "https://example.invalid/rich",
        "categories": "track,open day",
    }
    minimal_event = {
        "summary": "Track day Galgamácsán",
        "dtstart": "2030-07-20",
    }
    description_event = {
        "summary": "Club meeting",
        "dtstart": "2030-07-20",
        "description": "Találkozó Abdában pályán",
    }
    Path("rich.json").write_text(json.dumps([{"rich_event": rich_event}]), encoding="utf-8")
    Path("minimal.json").write_text(
        json.dumps([{"minimal_event": minimal_event}]), encoding="utf-8"
    )
    Path("description.json").write_text(
        json.dumps([{"description_event": description_event}]), encoding="utf-8"
    )
    settings = Path("fake.settings")
    settings.write_bytes(b"fake settings")
    state = SimpleNamespace(calls=[])

    class FakeStaticDedupe:
        def __init__(self, settings_file, *, num_cores, in_memory):
            state.calls.append(("init", settings_file.read(), num_cores, in_memory))

        def partition(self, records, threshold):
            state.calls.append(("partition", records, threshold))
            return [((0, 1, 2), (0.97,))]

    fake_dedupe = ModuleType("dedupe")
    fake_dedupe.StaticDedupe = FakeStaticDedupe
    fake_variables = ModuleType("dedupe.variables")
    monkeypatch.setitem(sys.modules, "dedupe", fake_dedupe)
    monkeypatch.setitem(sys.modules, "dedupe.variables", fake_variables)
    output = Path("generated") / "merged.json"

    BDD.WHEN("the top-level CLI dispatches the process command")
    result = clusterizer_main.main(
        [
            "process",
            "rich.json",
            "minimal.json",
            "description.json",
            "--settings",
            str(settings),
            "--threshold",
            "0.8",
            "--output",
            str(output),
        ]
    )

    BDD.THEN("the real processing pipeline saves one merged event")
    assert result == 0
    assert json.loads(output.read_text(encoding="utf-8")) == [
        {
            "description_event, minimal_event, rich_event": {
                "categories": "track,open day",
                "description": "A full-day track event.\n\nTalálkozó Abdában pályán",
                "dtend": "2030-07-20T17:00:00+02:00",
                "dtstart": "2030-07-20T08:00:00+02:00",
                "location": "Hungaroring, Jánoshalmi pályán",
                "summaries": (
                    "Club meeting\nHungaroring summer track day\nTrack day Galgamácsán"
                ),
                "summary": "Hungaroring summer track day",
                "url": "https://example.invalid/rich",
            }
        }
    ]
    assert state.calls[0] == ("init", b"fake settings", 0, True)
    _, records, threshold = state.calls[1]
    assert threshold == 0.8
    assert records[0]["summary_norm"] == "hungaroring summer track day"
    assert records[1]["dtstart_norm"] == "2030-07-20"
    assert [record["town_norm"] for record in records.values()] == [
        "jánoshalma",
        "galgamácsa",
        "abda",
    ]

    BDD.THEN("the CLI reports the processed and saved event counts")
    assert capsys.readouterr().out.splitlines() == [
        "Processed 3 records into 1 output events.",
        f"Saved merged events to {output}.",
    ]


@pytest.mark.FEATURE("Event clusterizer train dispatch")

def test_train_cli_dispatches_without_loading_a_real_trainer(monkeypatch, BDD):
    """The train CLI dispatches all arguments without loading the real trainer."""


    BDD.GIVEN("a lightweight fake training handler")
    calls = []

    def fake_run(args):
        calls.append(args)
        return 7

    monkeypatch.setattr(clusterizer_main.train_command, "run", fake_run)

    BDD.GIVEN("train arguments for all supported command options")
    arguments = [
        "train",
        "events.json",
        "--no-auto-pairing",
        "--no-manual-pairing",
        "--training-data",
        "labels.json",
        "--training-output",
        "combined.json",
        "--settings",
        "settings.bin",
        "--seed",
        "42",
    ]

    BDD.WHEN("the top-level CLI dispatches the train command")
    result = clusterizer_main.main(arguments)

    BDD.THEN("the parsed arguments reach only the fake trainer")
    assert result == 7
    assert len(calls) == 1
    parsed = calls[0]
    assert parsed.command == "train"
    assert parsed.input_files == ["events.json"]
    assert parsed.no_auto_pairing
    assert parsed.no_manual_pairing
    assert parsed.training_data == Path("labels.json")
    assert parsed.training_output == Path("combined.json")
    assert parsed.settings == Path("settings.bin")
    assert parsed.seed == 42
