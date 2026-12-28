---
name: test-strategy
description: Apply the repository's integration-first test strategy.
---

# Test strategy

Use this skill when planning or implementing behavior tests.

- Prefer integration tests that drive the largest practical portion of the stack.
- Do not pursue complete line, branch, or function coverage.
- Cover the positive hot path for concrete crawler and downloader modules.
- Add only important negative cases for shared crawler, downloader, and parser bases.
- Mirror `src` below `test` so each source and test module is easy to pair.
- Keep each source module's tests in its own file so work can be parallelized.
- Use [inline pytest BDD](../inline-pytest-bdd/SKILL.md).
- Use deterministic fake data and fixed times.
- Replace online sources with the loopback fake web server in `test/fakes`.
- Write outputs to relative or fixture-owned temporary paths; the scenario
  temporary directory is removed after each run, including failures.
- Use `KEEP_TEST_TEMP=1` only to preserve temporary scenario output for debugging.
- Never direct scenario-generated files at the repository or other absolute paths.
- Do not change coverage configuration in test fixtures.
- Let required-data failures surface; only ignore malformed optional data.
- Verify focused tests first, then run the complete suite and reporting formats.
