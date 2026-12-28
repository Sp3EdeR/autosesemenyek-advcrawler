---
name: inline-pytest-bdd
description: Write tests with the repository's inline pytest BDD framework.
---

# Write inline pytest BDD tests

Use this skill when adding or reviewing tests in this repository. The framework
is inline and pytest-native. Do not add `pytest-bdd` or another BDD dependency.
Tests live under `test` and mirror the package layout below `src`.

## Design

- Give each feature one `pytest.mark.FEATURE(...)` declaration on its first
  scenario. Following scenarios in that contiguous section inherit the feature.
- Keep scenarios for one feature in a contiguous section. Separate a scenario's
  decorator stack from its function with one blank line.
- Request the `BDD` fixture in each scenario.
- Describe execution with `BDD.GIVEN`, `BDD.WHEN`, and `BDD.THEN`.
- BDD headers and step names remain visible in pytest output.
- Ordinary output is captured on pass and included in failure reports.
- Keep browser and network behavior at the narrowest crawler boundary.

## Scenario shape

Use a descriptive feature marker and one scenario per test function:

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

For multiple scenarios in one feature, declare the feature on the first
scenario and keep the related scenarios together:

```python
@pytest.mark.FEATURE("A useful behavior")

def test_first_scenario(BDD):
    ...


def test_second_scenario(BDD):
    ...
```

The framework uses the closest `feature` marker for the feature title. Put the
human-readable scenario title in the first paragraph of the test docstring;
without a docstring, the function name is used. The fixture enforces `GIVEN`,
`WHEN`, then `THEN`. Repeating a phase prints `AND`.

Use `GIVEN` only to establish state, `WHEN` only for the action under test, and
`THEN` only for observable assertions. Prefer focused assertions that identify
the broken contract. Required input parsing may raise; do not add broad error
handling that hides a call stack. Ignore only malformed optional data.

Keep feature, scenario and step names ASCII-only.

## External HTTP inputs

Request `fake_web_server` for deterministic external HTTP input. It binds to
`127.0.0.1` on a random port:

```python
def test_download(fake_web_server, BDD):
    BDD.GIVEN("a local event response")
    fake_web_server.add("/events", '{"events": []}')

    BDD.WHEN("the downloader runs")
    result = download(fake_web_server.url("/events"))

    BDD.THEN("the response is parsed")
    assert result == []
```

Do not contact non-loopback hosts or depend on external content. Avoid sleeps;
synchronize on requests or another explicit test primitive.

## Verification

Install the optional test group and run the focused test, then the full suite:

```bash
poetry sync --with=test --extras=dedupe --extras=ocr
poetry run pytest -ra test/path/to/test_module.py
poetry run pytest -ra
```

Generate the JUnit report used by CI with:

```bash
poetry run pytest -v -ra --junitxml=reports/pytest.xml
```

CI runs Python 3.12. The pytest log and job summary show scenario names. CI
uses JUnit XML for a job summary with expandable test results and uploads it
with the browsable HTML coverage. Generate local coverage with:

```bash
poetry run pytest -ra --cov=src --cov-report=term-missing
```

Confirm clear feature and scenario names, visible steps, captured output for
failures, and no non-loopback network requests.
