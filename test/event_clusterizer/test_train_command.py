import argparse
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from event_clusterizer import train_command


@pytest.fixture
def fake_dedupe_training(monkeypatch):
    state = SimpleNamespace(
        builds=0,
        consoles=[],
        instances=[],
        labels_written=[],
    )

    class FakeDedupe:
        def __init__(self, fields, *, num_cores, in_memory):
            self.classifier = SimpleNamespace(n_jobs=99)
            self.prepared = []
            self.trained = False
            state.instances.append(self)
            assert fields == ["fake-fields"]
            assert num_cores == 0
            assert in_memory is True

        def prepare_training(self, records, training_file=None):
            label_text = training_file.getvalue() if training_file else None
            self.prepared.append((records, label_text))

        def train(self):
            self.trained = True

        def write_training(self, file):
            file.write('{"saved": "labels"}')

        def write_settings(self, file):
            file.write(b"fake settings")

    def build_fields(_variables):
        state.builds += 1
        return ["fake-fields"]

    def write_training(labels, file):
        state.labels_written.append(labels)
        json.dump(labels, file)

    fake_dedupe = SimpleNamespace(
        Dedupe=FakeDedupe,
        read_training=json.load,
        write_training=write_training,
        console_label=state.consoles.append,
    )
    monkeypatch.setattr(
        train_command,
        "load_dedupe_modules",
        lambda: (fake_dedupe, object()),
    )
    monkeypatch.setattr(train_command, "build_dedupe_fields", build_fields)
    return state


def _event(src, summary, start):
    return {"src": src, "summary": summary, "dtstart": start}


def _args(**changes):
    defaults = {
        "seed": 42,
        "input_files": ["events.json"],
        "training_data": Path("training_data.json"),
        "training_output": Path("generated/training_data.json"),
        "settings": Path("generated/settings.dedupe"),
        "no_manual_pairing": True,
        "no_auto_pairing": True,
    }
    return argparse.Namespace(**(defaults | changes))


def _manual_pairing_records():
    return {
        0: {
            "src": "first",
            "summary": "Summer Track Day",
            "dtstart_norm": "2030-07-20",
            "location": "Hungaroring",
        },
        1: {
            "src": "second",
            "summary": "Summer track day",
            "dtstart_norm": "2030-07-20",
        },
        2: {
            "src": "third",
            "summary": "Mountain Rally",
            "dtstart_norm": "2030-06-01",
        },
    }


@pytest.mark.FEATURE("Event clusterizer manual pairing")

def test_select_pairs_lists_and_relabels_matching_events(monkeypatch, capsys, BDD):
    """Manual pairing can list filtered records and replace an opposite label."""

    BDD.GIVEN("normalized records and an existing distinct label for one pair")
    records = _manual_pairing_records()
    labels = {
        "match": [],
        "distinct": [(records[0], records[1])],
    }
    commands = iter(["list track", "match 1 0", "done"])
    monkeypatch.setattr("builtins.input", lambda _prompt: next(commands))

    BDD.WHEN("the user lists track events and marks a pair as matching")
    train_command.select_pairs(records, labels)

    BDD.THEN("the list is filtered and sorted by normalized start date")
    output = capsys.readouterr().out.splitlines()
    assert output == [
        "Commands: list [title text], match ID ID, distinct ID ID, done",
        "0\t2030-07-20\tSummer Track Day | Hungaroring",
        "1\t2030-07-20\tSummer track day",
        "Recorded match: 1, 0.",
    ]

    BDD.THEN("the pair moves from distinct to match regardless of command order")
    assert labels == {
        "match": [(records[1], records[0])],
        "distinct": [],
    }


def test_select_pairs_rejects_invalid_commands_and_record_ids(monkeypatch, capsys, BDD):
    """Manual pairing ignores invalid input until the user finishes."""

    BDD.GIVEN("normalized records with empty labels")

    records = _manual_pairing_records()
    labels = {"match": [], "distinct": []}
    commands = iter(
        [
            "",
            "unknown 0 1",
            "match zero 1",
            "match 0 0",
            "distinct 0 9",
            "done extra",
            "distinct 0 2",
            "done",
        ]
    )
    monkeypatch.setattr("builtins.input", lambda _prompt: next(commands))

    BDD.WHEN("the user enters invalid commands before selecting a valid pair")
    train_command.select_pairs(records, labels)

    BDD.THEN("invalid commands explain the accepted syntax or record requirements")
    output = capsys.readouterr().out.splitlines()
    assert (
        output.count("Use match ID ID or distinct ID ID; list [title text] shows event IDs.") == 3
    )
    assert output.count("Choose two different event IDs from the input list.") == 2
    assert output[-1] == "Recorded distinct: 0, 2."

    BDD.THEN("only the valid label is retained")
    assert labels == {
        "match": [],
        "distinct": [(records[0], records[2])],
    }


@pytest.mark.FEATURE("Event clusterizer training")


def test_training_refreshes_labels_and_saves_model_artifacts(fake_dedupe_training, capsys, BDD):
    """Training refreshes existing labels and saves fake dedupe artifacts."""

    BDD.GIVEN("the dedupe training system is replaced with an in-process fake")
    BDD.GIVEN("input events and stale normalized training labels")
    first = _event("first", "Summer Track Day", "2030-07-20")
    second = _event("second", "Summer track day", "2030-07-20")
    external = _event("other", "Mountain Rally", "2030-08-01")
    Path("events.json").write_text(
        json.dumps(
            [
                {"first": {key: value for key, value in first.items() if key != "src"}},
                {"second": {key: value for key, value in second.items() if key != "src"}},
            ]
        ),
        encoding="utf-8",
    )
    labels = {
        "match": [[first | {"summary_norm": "stale"}, second | {"summary_norm": "stale"}]],
        "distinct": [[second, external]],
    }
    Path("training_data.json").write_text(json.dumps(labels), encoding="utf-8")

    BDD.WHEN("training runs with manual and automatic pairing disabled")
    result = train_command.run(_args())

    BDD.THEN("the normalized records and refreshed labels are prepared once")
    assert result == 0
    assert fake_dedupe_training.builds == 1
    deduper = fake_dedupe_training.instances[0]
    records, label_text = deduper.prepared[0]
    assert list(records) == [0, 1, 2]
    assert records[2]["summary_norm"] == "mountain rally"
    prepared_labels = json.loads(label_text)
    assert prepared_labels["match"][0][0]["summary_norm"] == "summer track day"
    assert "stale" not in label_text
    assert deduper.classifier.n_jobs == 1
    assert deduper.trained is True

    BDD.THEN("training labels, settings, and status messages are saved")
    assert Path("generated/training_data.json").read_text(encoding="utf-8") == (
        '{"saved": "labels"}'
    )
    assert Path("generated/settings.dedupe").read_bytes() == b"fake settings"
    assert fake_dedupe_training.consoles == []
    assert capsys.readouterr().out.splitlines() == [
        "Loaded 3 training records.",
        "Loaded 1 match and 1 distinct pairs.",
        f"Saved training data to {Path('generated/training_data.json')}.",
        f"Saved dedupe settings to {Path('generated/settings.dedupe')}.",
    ]


def test_training_uses_automatic_pairing_without_existing_labels(fake_dedupe_training, BDD):
    """Training offers automatic pairing when no existing labels are present."""

    BDD.GIVEN("the dedupe training system is replaced with an in-process fake")
    BDD.GIVEN("one local event and no saved training labels")
    Path("events.json").write_text(
        json.dumps([{"event": {"summary": "Track day", "dtstart": "2030-07-20"}}]),
        encoding="utf-8",
    )

    BDD.WHEN("training runs with automatic console pairing enabled")
    result = train_command.run(
        _args(no_auto_pairing=False, training_data=Path("missing-labels.json"))
    )

    BDD.THEN("the deduper is prepared without labels and sent to console labeling")
    assert result == 0
    deduper = fake_dedupe_training.instances[0]
    assert deduper.prepared[0][1] is None
    assert fake_dedupe_training.consoles == [deduper]
    assert deduper.trained is True
    assert Path("generated/training_data.json").is_file()
    assert Path("generated/settings.dedupe").is_file()


def test_training_requires_both_label_types_when_auto_pairing_is_disabled(

    fake_dedupe_training, BDD
):
    """Training rejects missing labels before invoking the slow training system."""

    BDD.GIVEN("the dedupe training system is replaced with an in-process fake")
    BDD.GIVEN("events but no matching or distinct labels")
    Path("events.json").write_text(
        json.dumps([{"event": {"summary": "Track day", "dtstart": "2030-07-20"}}]),
        encoding="utf-8",
    )

    BDD.WHEN("training runs without either manual or automatic pairing")
    with pytest.raises(
        ValueError,
        match="Provide matching and distinct examples when auto pairing is disabled",
    ):
        train_command.run(_args(training_data=Path("missing-labels.json")))

    BDD.THEN("the fake training system is not prepared or trained")
    deduper = fake_dedupe_training.instances[0]
    assert deduper.prepared == []
    assert deduper.trained is False
    assert not Path("generated/settings.dedupe").exists()
