# Testing

`uv run pytest -q` runs the suite in about 40 s on the machine of the README's [Performance](../README.md#performance)
section; coverage is printed, not enforced. The tests sit at the boundaries, each module answering one question:

| Module | Question |
|---|---|
| `dev/tests/test_config.py` | Does every bad configuration fail before any task, naming its source, the dotted path of a key at fault and, after an enum, type or parsing error, the value YAML read (abbreviated when long), a finite float bound that overflows its column included? |
| `dev/tests/test_contract.py` | Does each contract violation fail with its located message? |
| `dev/tests/test_readers.py` | Does every reader read its example, round-trip bool, int and float data (random float bit patterns through the text formats), handle zero rows (a blank JSON Lines file included), read part files in natural, case-sensitive name order, read a Parquet file written without page checksums, and fail with the right class, location and cause; does every built-in register from the module the registry names? |
| `dev/tests/test_equivalence.py` | Do all seven formats yield identical values and dtypes? |
| `dev/tests/test_rules.py` | Does each rule family do exactly its job, with int64 exactness, stored infinities, two ordering rules and a per-row reference for the ordering rule? |
| `dev/tests/test_streaming.py` | Does a failure in producer or consumer re-raise the identical exception, leaving no thread and a closed source? |
| `dev/tests/test_atomic.py` | Does every failure leave no partial target, and no temporary directory except the `<target>.tmp-<pid>` a failed deletion leaves; does the next build or removal sweep what a killed process left, and only that; is a target another process publishes first a located error; is a refused rename retried on Windows; does a Windows process that cannot be opened read as dead only when no process holds its id? |
| `dev/tests/test_storage.py` | Does the intermediate store one row group per batch, in part files of bounded size, write each column in its encoding, without a dictionary, refuse a mismatched schema in any part, name a damaged part, and detect a damaged stored value by its page checksum? |
| `dev/tests/test_stages.py` | Are outputs identical for batch sizes 1, 7, 1,000 and whole, byte-identical across reruns, and clean after a failure, an input changed after its key's fingerprint included? |
| `dev/tests/test_tasks.py` | Does Luigi rerun only what changed, nothing on an identical rerun, everything with `--force`, and reuse an output whose input kept its size and modification time (the documented limit); does Reading check its inputs against the fingerprint its key hashed, and does the Preprocessing target derive from that same Reading key? |
| `dev/tests/test_pipeline.py` | Does the example match the hand-derived oracle, with the right summary, exit codes, error lines and log formats; is a folder without a manifest invalid, while one holding a copied manifest is skipped and its downstream task fails before its build; is a target another run published reported as that run's, and a task Luigi ran as a copy (`[core] parallel_scheduling`) as this run's; is a corrupt manifest one located error line? |
| `dev/tests/test_plugin.py` | Does a reader defined only in a test run through the full pipeline, and is a built-in reader's name refused to any other class, its module loaded or not; does the unknown-reader message name a registered plugin? |
| `dev/tests/test_boundaries.py` | Does no workflow module name a format or a format library, does no module of the package but the task module import Luigi, and does importing the reader package load no format library? |
| `dev/tests/test_data.py` | Do the committed examples match their checksums and their regeneration, and does the generator remove a stale checksum file before its moves? |
| `dev/tests/test_describe.py`, `dev/tests/test_benchmark.py`, `dev/tests/test_logconfig.py`, `dev/tests/test_provenance.py` | Do the scripts, the logging setup and the manifest work as documented, with bounded subprocesses, the git state of a repository without a commit, located errors for a corrupt manifest or report, and `describe.py --no-count` stopping after the head while the default reads and checks every row? |

The benchmark is a script, never part of the test run: `dev/tests/test_benchmark.py` only exercises its wiring at the
smallest scale. CI ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)) runs the README's getting-started
commands, then `ruff check`, `ruff format --check` and `mypy`, on Windows and Linux with Python 3.12 and 3.13.
