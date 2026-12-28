---
name: poetry-python
description: Load this skill before running any python commands, so that necessary python libraries can be used.
---

# Use Poetry for Python

Use this skill for Python commands, scripts, tests, linters, and dependency management in
this workspace.

- Run Python as `poetry run python` or `path/to/poetry/venv/Scripts/python`.
- Run installed tools as `poetry run pytest`, `poetry run ruff`, and similar commands.
- Run project entry points through `poetry run`.
- Manage dependencies and environments with Poetry rather than `pip` or global Python.
- Run commands from the repository root containing `pyproject.toml`.
- Do not use or infer that a globally installed `python`, `pip`, or `pytest` uses the project
  environment.

When a command uses Python indirectly, prefer the Poetry-owned executable:

```bash
poetry run python -m pytest
poetry run python path/to/script.py
```
