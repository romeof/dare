# Architecture

## Data flow

```mermaid
flowchart LR
    cfg["configs/workflow.yaml<br/>+ configs/formats/&lt;format&gt;.yaml<br/>+ --set"] --> load["config.load_workflow<br/>(Pydantic, fail fast)"]
    load --> dag["tasks.root_task"]
    subgraph luigi["Luigi DAG (pipeline.py)"]
        reading["Reading<br/>reader -> contract -> rebatch -> prefetch -> intermediate"]
        preprocessing["Preprocessing<br/>intermediate -> schema check -> rebatch -> prefetch -> rules -> output"]
        reading --> preprocessing
    end
    dag --> luigi
    input[("input<br/>any registered format")] --> reading
    reading --> out1[("data/output/reading/&lt;key&gt;/<br/>data.parquet/ (part files), manifest.json")]
    preprocessing --> out2[("data/output/preprocessing/&lt;key&gt;/<br/>data.parquet/ (part files), report.json, manifest.json")]
```

Each stage is one producer and one consumer: the producer reads and validates batches (the reader and the data
contract), the consumer applies the rules and writes. With `prefetch_batches > 0` the producer runs in its own thread,
at most that many batches ahead; with 0 both run in the calling thread.

## Module map

| Module | Role |
|---|---|
| `pipeline.py` | entry point: configuration, the DAG, the pre-build pass (`--force`), `luigi.build`, the run summary |
| `src/dare/cli.py` | arguments, startup and the error boundary shared by `pipeline.py` and `dev/scripts/describe.py` |
| `src/dare/config.py` | YAML loading, overlay merge, `--set`, validation; errors name their source (a file, `--set` or the merged config) and, when a key is at fault, its dotted path |
| `src/dare/schema.py` | Pydantic models of every section, the dtype map, cross-field checks, the content hash |
| `src/dare/contract.py` | `Batch` and `validate_batch`, the data contract |
| `src/dare/readers/` | the reader contract (`base.py`), the registry (`registry.py`), the Arrow conversion shared by four readers (`columnar.py`) and one module per format |
| `src/dare/streaming.py` | `rebatch` and `Prefetcher`, composed by `stream` |
| `src/dare/rules.py` | the three rule families and their report |
| `src/dare/storage.py` | the intermediate store, in part files of bounded size: the one module that names its format |
| `src/dare/atomic.py` | all-or-nothing directories: publish, remove, temporary directories; a build's JSON files, written and read back (one that is not a JSON object is a located error) |
| `src/dare/keys.py` | content-addressed keys and target paths |
| `src/dare/provenance.py` | the manifest |
| `src/dare/stages.py` | the task logic, free of Luigi |
| `src/dare/tasks.py` | the Luigi tasks: the only module of the package importing luigi (the entry point `pipeline.py` drives it) |
| `src/dare/logconfig.py` | one root handler on stderr, text or JSON; Luigi's loggers by name |
| `src/dare/errors.py`, `src/dare/constants.py` | the exception hierarchy, its locations and the one-line error text; named constants |
| `dev/scripts/generate.py` | the seeded example dataset in every format, written in a temporary folder first, then moved into place file by file |
| `dev/scripts/describe.py` | inspect inputs or outputs |
| `dev/scripts/benchmark.py` | wall time and peak memory per reader and per task, one process per cell |

## Boundaries

- No workflow module (`pipeline.py`, `src/dare/`) outside `src/dare/readers/` names a format or imports a format
  library, except `src/dare/storage.py` for the intermediate (`dev/tests/test_boundaries.py`); the scripts lie outside this
  boundary (`dev/scripts/generate.py` writes every format).
- Within `src/dare/`, only `tasks.py` imports luigi; the entry point `pipeline.py` drives it (its configuration,
  `luigi.build`, the DAG walk, the run summary); readers, the contract, the rules and the stages are tested without it.
- Every error DARE raises on purpose derives from `DareError`; an entry point reports one outside a task as a single
  located line and exits with code 1.

Design decisions and their trade-offs: [`docs/adr/`](adr/).
