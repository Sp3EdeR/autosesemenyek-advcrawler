import re
import sys
from dataclasses import dataclass, replace
from inspect import getdoc

import pytest


def _first_paragraph(obj):
    doc = getdoc(obj)
    return " ".join(re.split(r"\n\s*\n", doc, maxsplit=1)[0].split()) if doc else ""


@dataclass(frozen=True)
class _Scenario:
    feature: str
    title: str
    param_suffix: str


_scenario = pytest.StashKey[_Scenario]()
_failed = pytest.StashKey[bool]()


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    preserve_node_ids = config.pluginmanager.hasplugin("vscode_pytest")
    section_features = {}
    for item in items:
        if not isinstance(item, pytest.Function) or "BDD" not in item.fixturenames:
            continue
        scope = (item.module, item.cls)
        marker = next((mark for mark in item.own_markers if mark.name == "FEATURE"), None)
        if marker:
            feature = marker.args[0]
            section_features[scope] = feature
        else:
            marker = item.get_closest_marker("FEATURE")
            feature = section_features.get(scope) or (marker.args[0] if marker else None)
            if feature is None:
                feature = _first_paragraph(item.module) or item.module.__name__
        title = _first_paragraph(item.obj) or item.originalname
        param_id = item.callspec.id if hasattr(item, "callspec") else None
        suffix = f"[{param_id}]" if param_id is not None else ""
        item.stash[_scenario] = _Scenario(feature, title, suffix)

        safe_title = re.sub(r"::|[/\\]", "-", title).translate(str.maketrans("[]", "()"))
        item.extra_keyword_matches.update((title, safe_title))
        if not preserve_node_ids:
            if hasattr(item, "id"):
                item._id = replace(
                    item.id, names=(*item.id.names[:-1], safe_title), params=param_id
                )
            else:
                item._nodeid = f"{item.parent.nodeid}::{safe_title}{suffix}"


@pytest.hookimpl(wrapper=True)
def pytest_runtest_protocol(item):
    """Keep pytest's per-phase capture active for BDD even under -s or tee capture."""
    mode = item.config.getoption("capture")
    if _scenario not in item.stash or mode not in {"no", "tee-sys"}:
        return (yield)

    capture = item.config.pluginmanager.get_plugin("capturemanager")
    capture.stop_global_capturing()
    capture._method = "fd"
    capture.start_global_capturing()
    capture.suspend_global_capture(in_=True)
    try:
        return (yield)
    finally:
        capture.stop_global_capturing()
        capture._method = mode
        capture.start_global_capturing()
        capture.suspend_global_capture(in_=True)


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_makereport(item):
    """Keep successful scenario output hidden even if pytest is asked for pass reports."""
    report = yield
    if _scenario in item.stash:
        if report.failed:
            item.stash[_failed] = True
        elif not item.stash.get(_failed, False):
            report.sections = [
                section for section in report.sections if not section[0].startswith("Captured ")
            ]
    return report


class _Steps:
    _phases = ("INIT", "GIVEN", "WHEN", "THEN")

    def __init__(self, config):
        self._capture = config.pluginmanager.get_plugin("capturemanager")
        self._terminal = config.pluginmanager.get_plugin("terminalreporter")
        self._phase = 0

    def _write(self, *lines):
        with self._capture.global_and_fixture_disabled():
            if self._terminal:
                self._terminal.ensure_newline()
                if self._terminal._tw.width_of_current_line:
                    self._terminal.write_line("")
                for line in lines:
                    self._terminal.write_line(line)
                self._terminal.flush()
            else:
                print(*lines, sep="\n", file=sys.stdout, flush=True)

    def _step(self, phase, description):
        if not self._phase <= phase <= self._phase + 1:
            raise AssertionError(f"{self._phases[phase]} cannot follow {self._phases[self._phase]}")
        keyword = "AND" if phase == self._phase else self._phases[phase]
        self._phase = phase
        self._write(f"  {keyword} {description}")

    def GIVEN(self, description):
        self._step(1, description)

    def WHEN(self, description):
        self._step(2, description)

    def THEN(self, description):
        self._step(3, description)


@pytest.fixture
def BDD(request):
    scenario = request.node.stash[_scenario]
    steps = _Steps(request.config)
    steps._write(
        f"Feature: {scenario.feature}", f"Scenario: {scenario.title}{scenario.param_suffix}"
    )
    return steps
