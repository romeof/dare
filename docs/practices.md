# Practices

Useful patterns applied with judgment, not dogma: each practice below earns its place by what it prevents, and each has
a cost.

The rule registry is recorded in [ADR 0012](adr/0012-registered-rule-families.md), and the task graph's carried
failures in [ADR 0014](adr/0014-project-task-graph.md).

| Aspect | Practice | Why it can help | Trade-off | Where in the code |
|---|---|---|---|---|
| Correctness | Check every batch against a declared contract at the reader boundary | A wrong dtype or a missing column fails where it enters, not inside a rule | One NaN scan per non-nullable float column | `src/dare/contract.py` |
| Correctness | Typed, frozen configuration; unknown keys refused; cross-field checks with dotted paths | A typo or contradiction fails before any work, naming the source (a file, `--set` or the merged config) and, when a key is at fault, its dotted path | Every key must be declared in a model | `src/dare/schema.py`, `src/dare/config.py` |
| Correctness | Exact equivalence tests across formats (values and dtypes, NaN equal to NaN) | Proves every reader yields the same data, bit for bit | The committed example must be regenerated whenever the generator changes | `dev/tests/test_equivalence.py` |
| Correctness | A hand-derived oracle for the end-to-end result | The expected counts come from the defect positions, not from running the code | Must be re-derived when the dataset or the rules change | `dev/tests/test_pipeline.py` |
| Robustness | All-or-nothing outputs: build in a temporary sibling, publish with one `os.replace` | A crash never leaves a partial output that looks complete | An existing output must be removed first (`--force`) | `src/dare/atomic.py` |
| Robustness | Located errors; a reader's library errors wrapped with their cause | Every failure names source, batch, rows and column | Each reader lists its library's exception classes, checked by tests | `src/dare/readers/base.py` |
| Robustness | A producer thread that delivers its exceptions and stops with the consumer | A background failure is never lost, and the thread stops with its consumer, or reports a `StreamError` when it does not stop within 30 s | More code than a plain loop; a bounded join can time out (reported, never hidden) | `src/dare/streaming.py` |
| Robustness | A task graph that carries a failure past the tasks that do not read it, then raises one error holding every outcome | Every independent target is built for the next run's reuse, and no caller that regains control misses a failure | A task's own exit request ends the process with that task's code; a kept exception holds its frames' locals until the outcomes are dropped | `src/dare/graph.py` |
| Robustness | Fail fast: configuration, reader name and options validated before any task | No partial run on a bad configuration | Startup does all checks even when only one task will run | `src/dare/config.py`, `src/dare/tasks.py` |
| Reproducibility | Content-addressed outputs with a manifest | Valid outputs are reused; every output records what produced it | Old outputs accumulate | `src/dare/keys.py`, `src/dare/provenance.py` |
| Reproducibility | Seeded generator, `SHA256SUMS`, one lock file | Anyone can regenerate and verify the example and the environment | ROOT bytes differ between runs (file UUIDs and write times); the other formats are byte-stable in one environment; regeneration is compared by value | `dev/scripts/generate.py`, `uv.lock` |
| Efficiency | Stream fixed-size batches; cut every reader's units to one batch size, the last of each partition shorter | Flat memory for inputs larger than RAM; outputs independent of the format | Per-batch overhead | `src/dare/streaming.py` |
| Efficiency | Vectorized rules on boolean masks; loops over keys, never rows | NumPy speed without a compiler | The keyed ordering rule loops over the keys present in each batch | `src/dare/rules/` |
| Efficiency | Measure before optimizing: one process per benchmark cell, defaults set from numbers | The prefetch thread and memory maps are used only where they help | The benchmark must be rerun when the code changes | `dev/scripts/benchmark.py`, `docs/performance.md` |
| Architecture | Orchestration apart from processing: within the package, only the task module imports Luigi, and its runner `run_workflow` drives it | The logic is tested without Luigi | One more layer between the tasks and their logic; replacing Luigi changes `tasks.py`, which holds the runner | `src/dare/tasks.py`, `src/dare/stages.py` |
| Architecture | One reader contract and a registry; no format branch in the workflow | A new format is a module, a registry line and a test | The configuration names its reader | `src/dare/readers/registry.py`, `dev/tests/test_boundaries.py` |
| Simplicity | Named constants, strict typing, lint and formatting in the checks | Mistakes surface before the code runs | Annotations everywhere; untyped libraries need scoped settings | `src/dare/constants.py`, `pyproject.toml` |
| Observability | Standard-library logging in a registered format (text, JSON or a project's); Luigi at WARNING; one summary line per task | No logging dependency; machine-readable when needed | No structured fields beyond the message | `src/dare/logconfig.py`, `src/dare/tasks.py` |

## Reproducibility in detail

- **Seeded data.** `dev/scripts/generate.py` writes the example dataset from seed 20261129, in chunks, in every format;
  `data/example/SHA256SUMS` lists the committed files, and the tests check them and compare a regeneration by value.
- **Locked environment.** `uv.lock` pins every package for Windows and Linux; `.python-version` selects Python 3.13
  (3.12 is supported, [ADR 0006](adr/0006-python-pin.md)). Four packages differ by platform. python-daemon, which
  Luigi requires for its daemon mode and DARE never uses, is 2.1.2 (2016) on Windows, where Luigi caps it below 2.2.0,
  and a current release (3.1.2 in the lock) elsewhere, through two platform-marked dependencies in `pyproject.toml`, so an
  installation from the published package resolves the same split; 2.1.2 also installs docutils and setuptools, so both are Windows-only, and colorama is Windows-only through pytest. OSV listed no
  advisory for python-daemon 2.1.2 or for its dependency lockfile 0.12.2 (checked 2026-12-02).
- **Content-addressed outputs.** Each task writes `data/output/<task>/<key>/`, where the key hashes the configuration that
  matters and the input fingerprint ([ADR 0004](adr/0004-content-addressed-targets.md)).
- **Provenance.** `manifest.json` beside every output: configuration sections and hashes, inputs with sha256, the git
  commit and dirty flag, Python and package versions, row counts and timings, the partitions, the declared widenings and
  conversions ([`docs/partitions.md`](partitions.md)).
- **Determinism.** In one locked environment, reruns produce byte-identical `data.parquet` parts and `report.json`
  (`dev/tests/test_stages.py`); `manifest.json` holds timestamps and is excluded.

## Errors

`pipeline.py` exits 0 on success, 1 on a failed task, an invalid target or a located error, 2 on a usage error. A
`DareError` outside a task is one located line and exit 1; a usage error exits 2 with argparse's usage line; any other
exception propagates with its traceback (a failed removal under `--force`, for one):

```
ERROR dare.cli: --set: reading.batch_rows: Input should be greater than 0
ERROR dare.cli: configs/my-rules.yaml: preprocessing.range.0.column: unknown column 'voltage'
ERROR dare.cli: merged config: dataset.reader: Field required (and 1 more error(s))
ERROR dare.cli: source=data/example/sensor.h5 batch=0 rows=0-?: source not found: no file to read
```

A failure inside a task is reported by Luigi with its traceback, located the same way, for example
`ContractError: source=data/in.h5 batch=0 rows=0-65535 column=pressure: dtype float64, expected float32`.

A project's graph raises one `GraphError` after its last runnable task. Run inside `cli.exit_on_error()`, each failure
is reported first by its own ERROR record and traceback, then the entry point logs the error's one line, the failed
tasks with their errors and the blocked tasks, and exits 1, for example
`ERROR dare.cli: yields: PullFailure: the yields index is unreadable; blocked: summary`.

## Logging

The workflow's `logging` section is optional; every key has a default:

| Key | Values | Default |
|---|---|---|
| `logging.level` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` | `INFO` |
| `logging.format` | `text`, `json` (one JSON object per record, its exception included), or a name a project registers (`logconfig.register_format`) | `text` |
| `logging.luigi_level` | the levels of `logging.level`, for Luigi's loggers | `WARNING` |

- Every record goes to stderr; standard output carries only the scripts' data products.
- The summary lines are INFO records, absent at WARNING or above, except an invalid target's line, an ERROR record
  (absent only at CRITICAL). A graph's failed task is reported by the ERROR record of its failure, with its traceback,
  where the other tasks have their INFO lines.
- A configuration error is logged as text, before the configured format applies.
- With a luigi.cfg that makes Luigi run tasks in child processes (several workers, `[worker] timeout`,
  `[worker] force_multiprocessing`), a task this run built is reported as published by another process.
  `[core] parallel_scheduling` checks completeness in child processes but runs the tasks in this one, so its work is
  reported as ran. DARE documents only Luigi's default single in-process worker.
