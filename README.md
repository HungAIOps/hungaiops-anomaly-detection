# HungAIOps Anomaly Detection

This repository is a Python monorepo for implementing anomaly detectors for
observability data, including logs, traces, and metrics. Each detector project
owns its data contracts, preprocessing, dependencies, and detection logic so that
work on one telemetry source stays independent of the others.

The repository is at the initial scaffold stage: `projects/` is currently empty.
The companion [anomaly-detection-evaluation](../anomaly-detection-evaluation/)
repository contains algorithm evaluation projects and can inform detector design
and evaluation; it is not a runtime dependency of this repository.

## Repository layout

```text
projects/                 # Future independent detector projects
.github/copilot-instructions.md
.github/instructions/     # Path-specific Copilot guidance
.github/skills/           # Task-specific Copilot skills
.github/workflows/        # GitHub Actions checks
pyproject.toml            # Shared Ruff and pytest configuration
```

Organize new projects under `projects/`, with an individual `pyproject.toml`, a
`src/` package, and a project README describing its input, output, setup, and
usage. A project may focus on a telemetry type or a specific detector. Add shared
code only when it is actually reused and has a clear ownership boundary.

## Development

Use Python 3.11 or newer. Create and activate a virtual environment, then install
the project you are working on once it has been created:

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -e 'projects/<project-name>[dev]'
```

The example assumes that the project provides a `dev` extra. Install the tools
needed for repository checks and run them from the root:

```bash
pip install ruff
ruff check projects
ruff format --check projects
```

GitHub Actions runs the same Ruff checks. The copied evaluation skills provide
useful modality-specific guidance; adapt their evaluation-focused advice to the
detector being developed.
