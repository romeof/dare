# Architecture

## Data flow

```mermaid
flowchart LR
    cfg["configs/workflow.yaml<br/>+ configs/formats/&lt;format&gt;.yaml<br/>+ --set"] --> load["config.load_workflow<br/>(Pydantic, fail fast)"]
    load --> dag["tasks.root_task"]
    subgraph luigi["Luigi DAG (tasks.run_workflow)"]
        reading["Reading<br/>reader -> contract -> rebatch -> prefetch -> intermediate"]
        preprocessing["Preprocessing<br/>intermediate -> schema check -> rebatch -> prefetch -> rules -> output"]
        reading --> preprocessing
    end
    dag --> luigi
    input[("input<br/>any registered format")] --> reading
    reading --> out1[("data/output/reading/&lt;key&gt;/<br/>data.parquet/ (part files), manifest.json<br/>index.json (several partitions)")]
    preprocessing --> out2[("data/output/preprocessing/&lt;key&gt;/<br/>data.parquet/ (part files), report.json, manifest.json<br/>index.json (several partitions)")]
```

Each stage is one producer and one consumer: the producer reads and validates batches (the reader and the data
contract), the consumer applies the rules and writes. With `prefetch_batches > 0` the producer runs in its own thread,
at most that many batches ahead; with 0 both run in the calling thread. A project's own task runs the same way through
`stages.produce`, its consumer in place of the rules and the writer ([`docs/library.md`](library.md)).

## Module map

| Module | Role |
|---|---|
| `pipeline.py` | the command line: arguments, configuration, the call of `tasks.run_workflow` |
| `src/dare/__init__.py` | the public API (`dare.__all__`); `produce`, `Consumer` and `run_workflow` imported on first use, so importing `dare` loads no format library and no workflow engine |
| `src/dare/cli.py` | arguments, startup and the error boundary shared by `pipeline.py` and `dev/scripts/describe.py` |
| `src/dare/config.py` | YAML loading, overlay merge, `--set`, validation of DARE's workflow or a project's root model (`load_config`), the reader of each top-level dataset section checked at load; errors name their source (a file, `--set` or the merged config) and, when a key is at fault, its dotted path |
| `src/dare/schema.py` | Pydantic models of every section, the dtype map, cross-field checks, the content hash |
| `src/dare/contract.py` | `Batch`, which carries its partition's label, and `validate_batch`, the data contract |
| `src/dare/readers/` | the reader contract (`base.py`: `Reader`, `PartitionedReader`), the registry (`registry.py`), the Arrow conversion shared by four readers and DARE's target reader (`columnar.py`) and one module per format |
| `src/dare/streaming.py` | `rebatch` and `Prefetcher`, composed by `stream` |
| `src/dare/rules.py` | the three rule families and their report |
| `src/dare/storage.py` | the intermediate store, in part files of bounded size, its partition index and DARE's reader of its own targets: the one module that names its format |
| `src/dare/atomic.py` | all-or-nothing directories: publish, remove, temporary directories; a build's JSON files, written and read back (one that is not a JSON object is a located error) |
| `src/dare/keys.py` | content-addressed keys, a project task's (`task_key`) included, and target paths |
| `src/dare/provenance.py` | the manifest |
| `src/dare/stages.py` | the task logic, free of Luigi: Reading, Preprocessing and a project's task (`produce`, `Consumer`), built and published through one core (`build_target`) |
| `src/dare/tasks.py` | the runner `run_workflow` (the DAG, the pre-build pass for `force`, `luigi.build`, the run summary) and the Luigi tasks: the only module of the package importing luigi |
| `src/dare/logconfig.py` | one root handler on stderr, text or JSON; Luigi's loggers by name |
| `src/dare/errors.py`, `src/dare/constants.py` | the exception hierarchy, its locations and the one-line error text; named constants |
| `dev/scripts/generate.py` | the seeded example dataset in every format, written in a temporary folder first, then moved into place file by file |
| `dev/scripts/describe.py` | inspect inputs or outputs |
| `dev/scripts/benchmark.py` | wall time and peak memory per reader and per task, one process per cell |

## Boundaries

- No workflow module (`pipeline.py`, `src/dare/`) outside `src/dare/readers/` names a format or imports a format
  library, except `src/dare/storage.py` for the intermediate (`dev/tests/test_boundaries.py`); the scripts lie outside this
  boundary (`dev/scripts/generate.py` writes every format).
- Within `src/dare/`, only `tasks.py` imports luigi, and its `run_workflow` drives it (the DAG walk, `luigi.build`, the
  run summary); `pipeline.py` is the command line. Readers, the contract, the rules and the stages are tested without
  it.
- Importing `dare` loads no format library and no workflow engine: the public names whose modules load one (`produce`,
  `Consumer`, `run_workflow`) are imported on first use (`dev/tests/test_api.py`).
- Every error DARE raises on purpose derives from `DareError`; an entry point reports one outside a task as a single
  located line and exits with code 1.

Design decisions and their trade-offs: [`docs/adr/`](adr/).
