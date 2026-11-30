# ADR 0006: Python 3.12 and 3.13

Status: accepted

## Context

NumPy 2.5 requires Python 3.12 or later. Luigi 3.8.1 declares `<3.14`; on Python 3.14 an unpinned resolver would fall
back to an old Luigi release without telling anyone.

## Decision

`requires-python = ">=3.12,<3.14"` in `pyproject.toml`, `.python-version` 3.13 for development, and one universal
`uv.lock` resolved for Windows and Linux. CI runs both versions on both systems (`.github/workflows/ci.yml`).

## Consequences

- Every install resolves the same versions the tests ran against.
- Trade-off: Python 3.14 stays unsupported until a Luigi release lifts its cap.
