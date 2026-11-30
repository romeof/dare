# Testing

`uv run pytest -q` runs the suite in under a minute; coverage is printed, not enforced. The tests sit at the
boundaries, each module answering one question:

| Module | Question |
|---|---|
| `tests/test_config.py` | Does every bad configuration fail before any task, naming its source file and dotted path? |
| `tests/test_contract.py` | Does each contract violation fail with its located message? |
| `tests/test_readers.py` | Does every reader read its example, round-trip bool, int and float data, handle zero rows, and fail with the right class, location and cause? |
| `tests/test_equivalence.py` | Do all seven formats yield identical values and dtypes? |
| `tests/test_rules.py` | Does each rule family do exactly its job, with int64 exactness and a per-row reference for the ordering rule? |
| `tests/test_streaming.py` | Does a failure in producer or consumer re-raise the identical exception, leaving no thread and a closed source? |
| `tests/test_atomic.py` | Does every failure leave neither a partial target nor a temporary directory? |
| `tests/test_storage.py` | Does the intermediate store one row group per batch, in part files of bounded size, and refuse a mismatched schema in any part? |
| `tests/test_stages.py` | Are outputs identical for batch sizes 1, 7, 1,000 and whole, byte-identical across reruns, and clean after a failure? |
| `tests/test_tasks.py` | Does Luigi rerun only what changed, nothing on an identical rerun, everything with `--force`? |
| `tests/test_pipeline.py` | Does the example match the hand-derived oracle, with the right summary, exit codes and error lines? |
| `tests/test_plugin.py` | Does a reader defined only in a test run through the full pipeline? |
| `tests/test_boundaries.py` | Does no workflow module name a format or a format library, and only the task module import Luigi? |
| `tests/test_data.py` | Do the committed examples match their checksums and their regeneration? |
| `tests/test_describe.py`, `tests/test_benchmark.py`, `tests/test_logconfig.py`, `tests/test_provenance.py` | Do the scripts, the logging setup and the manifest work as documented? |

The benchmark is a script, never part of the test run: `tests/test_benchmark.py` only exercises its wiring at the
smallest scale. CI ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)) runs the README's getting-started
commands, then `ruff check`, `ruff format --check` and `mypy`, on Windows and Linux with Python 3.12 and 3.13.
