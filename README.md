# DARE: Data Analysis Reference Environment

A reference data pipeline in Python that reads any input format through one reader contract, cleans the data with
configurable rules, and stays correct, robust and efficient as the input grows past the machine's memory.

- **Robust.** Every batch is checked against a declared data contract; every data error names its source, batch, rows
  and column; every output is published all or nothing; a failure in a background thread reaches the caller as the
  original exception.
- **Efficient.** Data streams in fixed-size batches, so peak memory stays flat: 1.5 billion rows, 1.13 times this
  machine's RAM, ran through both steps in at most 156 MiB (measured on the code before `3a2c075`;
  [performance](#performance)). An identical rerun computes nothing, and a changed rule reruns only the step it
  affects.
- **Format-agnostic.** HDF5, ROOT, Parquet, Arrow IPC, CSV, JSON Lines and NPY are the initial readers, not the limits:
  a new format is one module, one registry line and its test.
- **Reproducible.** Seeded example data with checksums, one lock file for Windows and Linux, a manifest beside every
  output, and CI on both platforms.

## 1. Purpose

Every analysis first has to read heterogeneous data correctly and clean it reproducibly. DARE is a reference
implementation of that part, and only that part: two steps, **Reading** and **Preprocessing**, run as a
[Luigi](https://github.com/spotify/luigi) workflow. Reading turns any registered input format into a stream of NumPy
batches and stores it; Preprocessing drops or fills missing values, enforces value ranges, removes duplicated or
out-of-order records per key, and reports exactly what each rule did. Nothing follows Preprocessing: DARE makes no
assumption about the analysis. A project can also use it as a library for tasks of its own: the project writes a
reader, its configuration sections and a consumer of the validated batches, and DARE streams them partition by
partition and publishes the consumer's output under a key with a manifest. Through `run_task`, a task reads named
resources, one streamed or pulled and the others by lookup, as a table or as attributes, and cleans the stream with
rule families registered beside DARE's own; its consumer is told where each partition ends and when the run fails.
`run_graph` runs a project's tasks upstream first and carries a failure past the tasks that do not read it
([`docs/library.md`](docs/library.md); the terms in [`docs/glossary.md`](docs/glossary.md)). Resources ([ADR
0009](docs/adr/0009-resources-and-run-task.md)), reader sessions ([ADR 0010](docs/adr/0010-reader-sessions.md)),
string columns ([ADR 0011](docs/adr/0011-string-and-date-time-columns.md)) and registered rule families ([ADR
0012](docs/adr/0012-registered-rule-families.md)) have records of their own.

It is meant to be read and reused as the starting point of a data project: every design decision has a short record of
why and what it costs ([`docs/adr/`](docs/adr/)), and every practice points to the file that applies it
([`docs/practices.md`](docs/practices.md)).

DARE is an **independent, single-author project**: not a fork or an extension of another project, and not part of a
collaboration. It builds on the open-source libraries listed under [References](#6-references-and-limitations).

## 2. How to use

**Prerequisites:** git and [uv](https://docs.astral.sh/uv/) 0.13.10, the version that wrote the lock file and that CI
uses. uv installs the pinned Python (3.13, from `.python-version`; 3.12 is also supported) and every dependency from
`uv.lock`. Each block below installs uv, clones, installs, inspects the example data, runs the pipeline, runs the tests
and inspects the outputs.

**Windows (PowerShell):**

```powershell
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/0.13.10/install.ps1 | iex"
$env:Path = "$HOME\.local\bin;$env:Path"
git clone https://github.com/romeof/dare.git
cd dare
uv sync --locked
uv run python dev/scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml
uv run python pipeline.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml
uv run pytest -q
uv run python dev/scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml --outputs
```

**Linux (bash):**

```bash
curl -LsSf https://astral.sh/uv/0.13.10/install.sh | sh
source $HOME/.local/bin/env
git clone https://github.com/romeof/dare.git
cd dare
uv sync --locked
uv run python dev/scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml
uv run python pipeline.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml
uv run pytest -q
uv run python dev/scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml --outputs
```

The second line of each block makes the freshly installed `uv` visible to the same shell. The example run reads 2,000
rows and keeps 1,992; `data/output/` (ignored by git) receives `data/output/<task>/<key>/` with the data, the Preprocessing
report and a manifest.

- **Other formats:** swap the overlay, e.g. `--overlay configs/formats/parquet.yaml`; all seven give identical results.
- **Configuration:** override one value with `--set`, e.g. `--set outputs.root=../runs`; the value is a YAML 1.1
  scalar: quote strings YAML would retype (`'no'`, `'yes'`); `010` is octal (8), and `1e5` stays a string (a YAML 1.1
  float needs a dot, and its exponent a sign: `1.0e+5`). Rules are lists, so change them through an overlay such as
  `configs/demo/tighter-range.yaml`. `pipeline.py --force` recomputes every task.
- **Reuse:** run the pipeline twice, then a third time with `--overlay configs/demo/tighter-range.yaml` added. The
  second run skips both tasks; the third skips Reading and reruns only Preprocessing:

  ```
  INFO pipeline: Reading ran: 0.120 s, 2000 -> 2000 rows, …\data\output\reading\…
  INFO pipeline: Preprocessing ran: 0.101 s, 2000 -> 1992 rows, …\data\output\preprocessing\…
  INFO pipeline: Reading skipped: …
  INFO pipeline: Preprocessing skipped: …
  INFO pipeline: Reading skipped: …
  INFO pipeline: Preprocessing ran: …
  ```

  A skipped task's line shows the reused output's recorded time and current path.

- **Tests:** `uv run pytest -q` runs 979 tests (counted for this version); 937 of them took about 35 s on Linux x86-64
  under Python 3.13, from a checkout on a local disk. The earlier time, about 40 s, and the 100 % line coverage of the
  package on Windows (the Win32 process check runs only there) were measured on the machine of
  [Performance](#performance) before this version's tests were added; what each test module proves is in
  [`docs/testing.md`](docs/testing.md).
- **A new format:** [`docs/adding-a-format.md`](docs/adding-a-format.md) walks through a complete reader, its
  registration and its test.
- **A new rule family:** [`docs/adding-a-rule-family.md`](docs/adding-a-rule-family.md) walks through the sample's
  family, its parameters, its registration, its load-time check and its work on each batch.
- **As a library:** [`docs/library.md`](docs/library.md) shows three complete projects on the public API. One has a
  reader of a source of many partitions, its own configuration section, a consumer that writes its output and the task
  run through `dare.produce`; the second runs its task through `dare.run_task` over named resources, a stream cleaned
  by DARE's rules and a rule family of its own, a lookup, a table and attributes; the third runs three tasks as a
  graph through `dare.run_graph` from a command line of its own, one task pulling its partitions and handing one to
  a spawned process, one reading the targets of the other two. `dare.run_workflow` runs DARE's own two tasks from
  code.

## 3. Technical aspects demonstrated

**Software development**

- **Python 3.12–3.13, strictly typed:** `mypy --strict` over the package, tests and scripts; `ruff` for lint and
  formatting; all three run in CI.
- **Modular architecture:** an abstract reader class whose template methods validate every unit, plus a registry, so a
  format is a plug-in (`src/dare/readers/`); the workflow never branches on a format, which a test enforces.
- **Workflow orchestration:** a Luigi DAG with content-addressed targets, isolated in one module; the task logic is
  plain Python, tested without Luigi.
- **Configuration and validation:** Pydantic v2 models, frozen and refusing unknown keys; a base file, overlays and
  `--set` merged in order, with every error naming its source (a file, `--set` or the merged config) and, when a key
  is at fault, its dotted path.
- **Concurrency:** a bounded producer/consumer thread that re-raises the producer's original exception and stops with
  its consumer, or reports a `StreamError` when it does not stop within 30 s.
- **Task protocol:** a project's tasks run as a graph, upstream first, a failure carried past the tasks that do not
  read it and raised as one error holding every outcome; a consumer told where each partition ends and when its run
  fails; partitions pulled on demand in the consumer's own order, from worker processes too.
- **Robust I/O:** every output directory is published with one atomic rename; errors carry their location and
  original cause.
- **Logging:** the standard library, text, JSON or a format the project registers, one summary line per task (INFO;
  an invalid target's line, and a graph's failed task, at ERROR); the settings are in
  [`docs/practices.md`](docs/practices.md#logging).
- **Testing:** pytest at every boundary: a hand-derived end-to-end oracle, exact cross-format equivalence, batch-size
  independence, failure injection for threads and writes, and a reader defined only in a test.
- **Reproducibility:** a locked environment, seeded data with checksums, a manifest per output, data and reports
  byte-identical on rerun in that environment (manifest timestamps aside), and CI on Windows and Linux with both
  supported Pythons.

**Data science**

- **Data ingestion:** seven formats spanning hierarchical (HDF5), tree (ROOT), columnar on disk (Parquet) and in memory
  (Arrow IPC), row text (CSV), semi-structured (JSON Lines) and multi-file (NPY) layouts, all mapped to one common
  representation: a batch of 1-D NumPy columns; each format's example file, reader and reason for its choice are in
  [`docs/formats.md`](docs/formats.md).
- **Data quality:** a declared data contract (columns, dtypes, nullability, units) checked on every batch.
- **Data cleaning:** missing-value, range and per-key ordering and duplicate rules, vectorized on NumPy boolean masks,
  with a report of how many rows each rule dropped or filled, and the first ten of them.
- **Large-dataset processing:** streaming in fixed-size batches and bounded Parquet part files, measured through an
  input larger than RAM.
- **Performance measurement:** one fresh process per benchmark cell, scales spanning 100x, peak memory and wall time
  per reader and per task, defaults chosen from the numbers.

Not covered: visualization, statistics, modeling and machine learning. DARE stops at clean data.

## 4. Architecture

```mermaid
flowchart LR
    cfg["workflow.yaml + format overlay + --set"] --> load["Pydantic validation<br/>(fail fast)"]
    load --> reading
    input[("input<br/>any registered format")] --> reading
    subgraph dag["Luigi DAG (dare.run_workflow)"]
        reading["Reading<br/>reader → contract → batches"]
        preprocessing["Preprocessing<br/>rules → report"]
        reading -- "intermediate<br/>(Parquet part files)" --> preprocessing
    end
    preprocessing --> out[("data/output/preprocessing/&lt;key&gt;/<br/>data, report.json, manifest.json<br/>(index.json for several partitions)")]
```

Each step is one producer and one consumer: the producer reads and validates batches (the reader and the data
contract), the consumer applies the rules and writes. With `prefetch_batches > 0` the producer runs in its own thread,
at most that many batches ahead.

| Component | Role |
|---|---|
| `pipeline.py` | The command line: loads and validates the configuration and runs it through `dare.run_workflow`, which builds the DAG, runs Luigi and logs one summary line per task (INFO; an invalid target's line at ERROR); exits 0 on success, 1 on a failed task, an invalid target or a located error, 2 on a usage error |
| `configs/` | `workflow.yaml` (the data contract, the rules, batch sizes, logging) and one overlay per example format |
| `src/dare/__init__.py` | The public API of DARE as a library ([`docs/library.md`](docs/library.md), [ADR 0008](docs/adr/0008-partitions-and-the-library-seam.md)), the modules `cli` and `logconfig` among it, for a project's entry point |
| `src/dare/schema.py`, `config.py` | Pydantic models of every section; the merge of base, overlays and `--set`, recording each value's source |
| `src/dare/readers/` | The reader contract (`base.py`), the registry and one module per format |
| `src/dare/inputs.py` | A task's named resources and their access modes, and `Resources`, which serves a project's consumer every resource but the stream |
| `src/dare/contract.py` | The common representation (`Batch`) and its validation against the data contract |
| `src/dare/streaming.py` | Re-batching and the producer thread |
| `src/dare/rules/` | The rule registry, DARE's three registered families and their report |
| `src/dare/storage.py`, `atomic.py` | The intermediate's part files; all-or-nothing output directories |
| `src/dare/keys.py`, `provenance.py` | Content-addressed output keys; the manifest |
| `src/dare/stages.py`, `tasks.py` | The task logic, free of Luigi, a project's tasks (`produce`, `run_task`) included; the runner `run_workflow` and the Luigi tasks, the only module of the package importing Luigi |
| `src/dare/graph.py` | A project's task graph, `run_graph`: upstream first, failures carried, one `GraphError`, without Luigi |
| `dev/scripts/` | `generate.py` (the seeded example data), `describe.py` (inspect inputs or outputs), `benchmark.py` |

```
.github/workflows/ci.yml   CI: the commands above, lint, format and types on Windows and Linux
configs/                   workflow definition, one overlay per format, a demo overlay
data/example/              the example dataset in seven formats, with SHA256SUMS
dev/scripts/               data generator, inspector, benchmark
dev/tests/                 one module per boundary, and the three sample projects
docs/                      architecture, decision records (adr/), one page per task (tasks/), performance,
                           practices, testing, the library, a glossary, adding a format or a rule family
pipeline.py                entry point
src/dare/                  the package; readers/ holds one module per format
pyproject.toml, uv.lock    project metadata and the locked environment
```

The module map and the enforced boundaries are in [`docs/architecture.md`](docs/architecture.md).

## 5. Design choices

| Decision | Why | Trade-off |
|---|---|---|
| Common representation: a batch of 1-D NumPy columns ([ADR 0001](docs/adr/0001-common-representation.md)) | Every library can produce it, and every rule vectorizes on it directly. | NumPy has no native nulls: only float columns are nullable (NaN). DARE's own tasks store fixed-width columns only, and variable-width strings flow through a project's tasks. |
| Data contract declared in configuration, checked at the boundary ([ADR 0002](docs/adr/0002-data-contract.md)) | A wrong dtype, a missing column or a forbidden NaN fails where it enters, with a located message, never inside a rule. | One NaN scan per non-nullable float column; a dataset whose dtypes vary between files must be converted first, unless its reader declares an integer widening or a conversion. |
| One reader contract, readers registered by name ([ADR 0003](docs/adr/0003-reader-contract-and-registry.md)) | A new format needs no change to the workflow, the contract or the rules; the core never branches on a format. | The configuration names its reader explicitly instead of guessing from a file suffix. |
| Luigi DAG with content-addressed targets ([ADR 0004](docs/adr/0004-content-addressed-targets.md)) | An identical rerun computes nothing, a changed rule reruns only Preprocessing, and a change of an input's path, size or modification time never reuses a stale output. | Old outputs accumulate until removed; moving the checkout or touching the input recomputes, even with unchanged bytes. |
| Measured streaming ([ADR 0005](docs/adr/0005-measured-streaming.md)) | Fixed-size batches and part files of bounded size keep memory flat for inputs larger than RAM; the producer thread and memory maps are used only where measured to help. | A per-batch overhead; small text-parser blocks cost some speed on large text files. |
| Registered rule families, output independent of the batch size ([ADR 0007](docs/adr/0007-preprocessing-rules.md)) | DARE's missing-value, range and ordering families and a project's own register by name, vectorize on boolean masks and give the same result for any batch size; a keyless ordering rule and a failing rule's location work per partition. | No rule needing global statistics (outliers); the keyed ordering rule loops over the keys present in each batch. |
| Orchestration apart from processing ([`docs/architecture.md`](docs/architecture.md)) | The logic is tested without Luigi. | One more layer between the tasks and their logic; replacing Luigi changes `tasks.py`, which holds the runner. |
| Partitions, and DARE as a library ([ADR 0008](docs/adr/0008-partitions-and-the-library-seam.md)) | A source of many entities streams partition by partition, no batch spanning two, and any process re-reads a partition on demand; a project's own task gets the contract, the keys, the manifest and the atomic publication through one call, over one dataset or over named resources read in five access modes. | A partition is re-read whole, and many short partitions mean many small row groups and part files; an earlier version of DARE refuses the manifests this one writes. |
| Named resources and `run_task` ([ADR 0009](docs/adr/0009-resources-and-run-task.md)) | A task reads several sources under one key and one manifest: its stream, cleaned by registered rules, and the others by lookup, as a table or as attributes. | One streamed resource per task; a lookup keeps its files open until the run ends. |
| Reader sessions ([ADR 0010](docs/adr/0010-reader-sessions.md)) | A task lists a source and opens each of its files once per resource reading it, a pulled file again when pulled after another; the text readers give each pass a view of their held file, where a shared rewind failed up to 4 of 600 measured runs. | A reader in a session serves one read at a time; a compressed text file opens one stream per pass. |
| String and date-time columns on a project's path ([ADR 0011](docs/adr/0011-string-and-date-time-columns.md)) | Variable-width strings and int64 date-times reach a project's task with their dtypes checked. | No string reaches DARE's intermediate or a built-in reader. |
| Registered rule families ([ADR 0012](docs/adr/0012-registered-rule-families.md)) | A project's family is one class and one registration, checked at load and applied beside DARE's, dropping rows or failing the run at the first. | A family keeps its own state correct across batches and partitions. |
| What a consumer is told, and pulled partitions ([ADR 0013](docs/adr/0013-consumer-protocol.md)) | A consumer writes per partition, empty ones included, cleans up on a failure, or pulls the partitions in its own order and hands them to workers. | `abort` only for a failure before `finish` returns; a pulled task records `rows_in` 0; three method names are reserved. |
| A project's task graph ([ADR 0014](docs/adr/0014-project-task-graph.md)) | Every task not downstream of a failure runs, and no caller that regains control misses a failure. | The tasks run one at a time, in one process; a moved outputs root rebuilds every task that reads a target by path, and every task downstream of it. |
| A project task's keys ([ADR 0015](docs/adr/0015-project-task-keys.md)) | A task over several upstream targets follows each one's key; a target is named before its task runs, and renewed on demand. | A rebuild that fails leaves no target; a rebuilt target's readers keep their keys. |
| The manifest's `built`, provenance and `output` ([ADR 0016](docs/adr/0016-manifest-provenance.md)) | A caller sees whether a call built its target; a target records the project's commit and package versions; the manifest names where the target is now. | The project's git state is read after the stream, and an outputs root inside its repository must be ignored by it. |
| A project's entry point and log formats ([ADR 0017](docs/adr/0017-entry-points-and-log-formats.md)) | A project's command line loads its root, logs and fails as `pipeline.py` does, in a format it may register. | One format registry per process. |

Every practice with its benefit, its cost and its file: [`docs/practices.md`](docs/practices.md).

### Performance

Measured on an AMD Ryzen 7 7735HS (8 cores, 16 threads), 29.75 GiB RAM, NVMe SSD, Windows 11 Pro, CPython 3.13.18:

| Run | Rows | Peak memory | Wall time |
|---|---:|---|---|
| Benchmark, `uv run python dev/scripts/benchmark.py --data <bench-dir> --scales 100 1000 10000` | 200,000 to 20 million | every default reader grew by at most 6.4 % across the 100x span, Reading by 7.0 % and Preprocessing by 7.2 % | Reading 1.8 s, Preprocessing 2.5 s at 20 million rows |
| Larger than RAM (measured on the code before `3a2c075`), `uv run python dev/scripts/benchmark.py --data <bench-dir> --scales 750000 --formats parquet --prefetch 2` | 1.5 billion (33.5 GiB decoded, 1.13x RAM) | Reading 138.5 MiB, Preprocessing 156.1 MiB: at most 18.5 % above their peaks at 20 million rows | Reading 551 s, Preprocessing 623 s |

Peak memory includes the benchmark child's import baseline of about 87 MiB: the benchmark imports every format library
through the generator. The full tables, the method, the prefetch defaults and the four reader fixes the measurements
forced are in [`docs/performance.md`](docs/performance.md), with the measured
[CSV parser block](docs/performance.md#csv-parser-block) and the [dictionary-free intermediate and lazy reader
imports](docs/performance.md#dictionary-free-intermediate-and-lazy-reader-imports).

## 6. References and limitations

**Libraries**, each with its role in DARE:

- [Luigi](https://github.com/spotify/luigi): workflow orchestration.
- [Pydantic](https://docs.pydantic.dev/): configuration models and validation.
- [NumPy](https://numpy.org/): the common representation and the vectorized rules; the [NPY format](https://numpy.org/doc/stable/reference/generated/numpy.lib.format.html).
- [Apache Arrow](https://arrow.apache.org/) (pyarrow): the Parquet, Arrow IPC, CSV and JSON Lines readers and the
  Parquet intermediate.
- [h5py](https://www.h5py.org/): the HDF5 reader ([HDF5](https://www.hdfgroup.org/solutions/hdf5/)).
- [uproot](https://github.com/scikit-hep/uproot5) (Scikit-HEP): the ROOT reader, without a ROOT installation
  ([ROOT](https://root.cern/)).
- [PyYAML](https://pyyaml.org/): configuration files.
- [uv](https://docs.astral.sh/uv/), [pytest](https://docs.pytest.org/), [ruff](https://docs.astral.sh/ruff/),
  [mypy](https://mypy-lang.org/): environment, tests, lint and types.

**Data:** synthetic only. `dev/scripts/generate.py` writes a sensor-style dataset (time, key and three float channels, with
planted missing values, out-of-range values and duplicates) from a fixed seed; no external data source is used. The
seven example files, their readers and why these formats were chosen: [`docs/formats.md`](docs/formats.md).

**Limitations**

- **Column types:** DARE's own tasks store fixed-width columns only (ints, floats and bool); a project's task also reads
  variable-width strings, which no built-in reader yields, and date-times travel as int64 columns; only float columns
  are nullable (NaN).
- **Rules:** a rule's verdict on a row depends on that row and the rows before it, per key or per partition; no rule
  that needs a global statistic, such as outlier removal.
- **Output keys:** they hash the configuration and the input fingerprint, never the code; after a code change that
  alters outputs, run `pipeline.py --force`. Old outputs accumulate until removed.
- **A single large Parquet input file:** its footer grows by about 5 KiB per row group while the file is read (measured
  on a file written with dictionary encoding and no page checksums); store an input of many thousands of row groups as
  a directory of part files, which the reader streams one file at a time, in natural name order (`part-2` before
  `part-10`).
- **Memory maps:** an option for Arrow IPC and NPY, off by default, since mapped pages grow peak memory with the file.
- **Partitions:** a partition is re-read whole, never a row range; outside a session each re-read lists the source
  again, while a task run through `run_task` lists each source once per resource.
- **Pulled tasks:** a pulled task records `rows_in` 0, since nothing is streamed to it; a pulled file is reopened
  when pulled again after another, and `Resources` serves the consumer's thread only.
- **Parallelism:** a task processes its partitions one after another, in one process; a pulled task's consumer hands
  partitions to workers of its own, and a graph runs its tasks one at a time.
- **Failure notice:** `abort` covers a failure before `finish` returns; a failure after it, of the manifest or the
  publication, calls none.
- **Platforms:** CI runs on Windows and Linux; the performance figures are from Windows only.

## License

MIT, see [LICENSE](LICENSE).
