# Testing

## Install and run pytest

The test dependency group is optional. Install it together with the optional
runtime integrations, then run the suite from the repository root:

```bash
poetry sync --with=test --extras=dedupe --extras=ocr
poetry run pytest -ra
```

Run one source-aligned module during development:

```bash
poetry run pytest -ra test/event_crawler/test_parser_base.py
```

The suite uses `pytest` and the repository's inline BDD fixture. It does not use
`pytest-bdd`.

## BDD conventions

Tests mirror the package layout below `src`; behavior tests belong under the
matching `test/<package>` directory. Give one scenario to each test function
and mark it with a feature title:

```python
import pytest


@pytest.mark.FEATURE("A useful behavior")
def test_a_useful_behavior(BDD):
    """A useful behavior."""
    BDD.GIVEN("a prepared input")
    source = make_input()

    BDD.WHEN("the behavior runs")
    result = run_behavior(source)

    BDD.THEN("the expected output is produced")
    assert result == expected_output()
```

The closest `feature` marker supplies the feature title. The first paragraph of
the test docstring supplies the scenario title; the function name is the
fallback. Multiple scenarios can share one feature.

Use `GIVEN` for state preparation, `WHEN` for the action under test, and `THEN`
for observable assertions. Steps must begin in that order. Consecutive calls in
the same phase print `AND`; phase changes print `GIVEN`, `WHEN`, or `THEN`.

Keep assertions focused on the contract expressed by the feature. Let required
input parsing errors expose their traceback. Handle malformed optional data
only where ignoring it is part of the expected behavior.

## Output capture

Feature, scenario, and BDD step lines remain visible in terminal output. Normal
`stdout` and `stderr` from scenario code follow pytest capture:

- passing scenarios retain ordinary captured-output behavior;
- failed scenarios include output from the scenario in the failure report;
- `-s` and `--capture=tee-sys` keep BDD names and steps visible.

Prefer assertions and BDD steps over diagnostic printing. Reports should
describe behavior rather than duplicate implementation details.

## Workspace isolation

Every test runs with its working directory set to a dedicated temporary
directory. Write test outputs to relative paths or request the
`isolate_working_directory` fixture for an explicit path. Do not use
repository-relative or absolute workspace paths for implementation-generated
data. The fixture removes the temporary directory after the scenario, including
on failure. Set `KEEP_TEST_TEMP=1` for a run when the temporary output must remain available
for debugging.

## Fake loopback web server

Tests must not depend on external web content or contact non-loopback hosts.
Request the `fake_web_server` fixture and define deterministic responses inside
the test:

```python
from urllib.request import urlopen


def test_local_event_page(fake_web_server, BDD):
    """A local event page is read."""
    BDD.GIVEN("an event page on loopback")
    fake_web_server.add("/events", "<h1>Local event</h1>")

    BDD.WHEN("the page is fetched")
    with urlopen(fake_web_server.url("/events")) as response:
        body = response.read().decode()

    BDD.THEN("the configured page is returned")
    assert body == "<h1>Local event</h1>"
    assert fake_web_server.requests == ["/events"]
```

The fixture uses a standard-library server bound to `127.0.0.1` and port `0`.
Pass the returned URL to the system under test. Use request recording or another
explicit synchronization primitive instead of sleeps.

Browser- or network-dependent behavior should be covered at the narrowest
practical crawler boundary. LZGP is the OCR integration path; OCR internals are
not tested directly. Utility behavior is covered through crawler scenarios
rather than a direct `test/utilities` tree.

## CI reports and coverage

Generate the JUnit XML and coverage reports used by CI:

```bash
poetry run pytest -v -ra \
  --junitxml=reports/pytest.xml \
  --cov=src \
  --cov-report=html:reports/coverage-html
```

The pytest log and job summary show human-readable scenario names.
The CI publishes pytest results and coverage summary to the actions summary.
The browsable HTML coverage report is uploaded as a zipped web site artifact.

Generate local terminal coverage with:

```bash
poetry run pytest -ra --cov=src --cov-report=term-missing
```

Generate terminal and browsable HTML coverage with:

```bash
poetry run pytest -ra --cov=src \
  --cov-report=term-missing \
  --cov-report=html:reports/coverage-html
```

Coverage is organized around observable package behavior. OCR is included only
through LZGP integration scenarios. Time, text, town matching, and other
utilities are exercised indirectly through the relevant crawler scenarios.
