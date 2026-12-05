# Copilot Instructions

## Workspace Overview

This Python monorepo is for implementing anomaly detectors for observability
data, including logs, traces, and metrics. The `projects/` directory is currently
empty. Keep projects independent; introduce shared abstractions only when they
are clearly reused. The sibling `anomaly-detection-evaluation` repository is a
reference for evaluating algorithms, not a dependency of this repository.

## Project Structure

- Place each independent detector project under `projects/` with its own
  `pyproject.toml`, `src/` package, and README.
- Document input schemas, configuration, detector outputs, and how to run each
  project. Use valid Python package names inside `src/`.
- Keep public exports explicit in `__init__.py`; keep business logic out of it.
- Add `cli.py` and `__main__.py` when a command-line interface is needed.
- Separate preprocessing, detection or model logic, training, and configuration
  into modules when warranted. Keep evaluation code separate from detection.
- Keep dependencies scoped to the projects that need them.

## Python Rules

- Target Python 3.11+ and use the repository's Ruff configuration.
- Type-hint public APIs, write useful docstrings, and prefer `pathlib.Path`.
- Use dataclasses for small configuration and result records where appropriate.
- Keep I/O at the edges and core transformations and detection logic testable.
- Use logging for runtime diagnostics, specific exceptions, and actionable errors.
- Avoid import side effects, hardcoded environment-specific paths, and global
  mutable state. Add dependencies only when justified.
- Prefer clear vectorized operations for tabular data where appropriate.
- Keep comments concise and explain why rather than restating code.
- Add file VERSION for each sub project with a single line containing the version number. Start with 1.0.0 for new sub projects.

## Detector Guidance

- Define telemetry schemas, timestamp semantics, and missing-data behavior.
- Keep feature extraction, training, and inference distinct when applicable.
- Document detector configuration and output scores or labels, including their
  interpretation. Avoid data leakage and make training reproducible where relevant.
- Cover meaningful edge cases with small synthetic fixtures when adding tests.
- Store structured outputs in a suitable documented format such as JSON or CSV.
- Do not assume a project, dataset, model, or evaluation result already exists.

## Repository Guidance

- `.github/instructions/` contains path-specific instructions.
- `.github/skills/` contains copied task-specific skills, including evaluation
  skills from the reference repository. Apply them where relevant to this repo.
- `.github/workflows/` contains CI checks. Run appropriate checks for changes.
