# Architecture

Resources, `run_task` and the bundle key are recorded in [ADR 0009](adr/0009-resources-and-run-task.md), reader
sessions in [ADR 0010](adr/0010-reader-sessions.md) and the rule registry in [ADR
0012](adr/0012-registered-rule-families.md); a project's task graph in [ADR 0014](adr/0014-project-task-graph.md).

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
`stages.produce` over one dataset, its consumer in place of the rules and the writer, or through `stages.run_task` over
named resources, the stream's rules before its consumer; a task whose driving resource is pulled streams nothing, its
consumer reading the partitions through `Resources` ([`docs/library.md`](library.md)).

A project's tasks run as a graph through `graph.run_graph`, without Luigi: upstream first, each given the targets of
the tasks it reads. A failed task blocks the tasks that read it, the others still run, and one `GraphError` follows
the last of them:

```mermaid
flowchart LR
    entry["a project's entry point<br/>cli.start(args, Root)"] --> runner["graph.run_graph<br/>(upstream first)"]
    subgraph project["the project's tasks (stages.run_task)"]
        streamed["task<br/>stream -> rules -> consumer"]
        pulled["task<br/>consumer pulls partitions"]
        reader["task<br/>reads both targets"]
        streamed -- "target" --> reader
        pulled -- "target" --> reader
    end
    runner --> project
    reader --> out[("&lt;root&gt;/&lt;task&gt;/&lt;key&gt;/<br/>payload, manifest.json")]
```

## Module map

| Module | Role |
|---|---|
| `pipeline.py` | the command line: arguments, configuration, the call of `tasks.run_workflow` |
| `src/dare/__init__.py` | the public API (`dare.__all__`); `produce`, `Consumer`, `run_task`, `task_target`, `ResourceConsumer`, `PartitionConsumer`, `FailureConsumer` and `run_workflow` imported on first use, so importing `dare` loads no format library and no workflow engine |
| `src/dare/cli.py` | arguments, startup over a root model and the error boundary, shared by `pipeline.py`, `dev/scripts/describe.py` and a project's entry point |
| `src/dare/config.py` | YAML loading, overlay merge, `--set`, validation of DARE's workflow or a project's root model (`load_config`), the reader of each top-level dataset section and resource and of every bundle of resources, nested in a section or not, with their rules, and a top-level logging section's format checked at load; errors name their source (a file, `--set` or the merged config) and, when a key is at fault, its dotted path |
| `src/dare/schema.py` | Pydantic models of every section, the dtype map, cross-field checks, the content hash |
| `src/dare/contract.py` | `Batch`, which carries its partition's label, `validate_batch`, the data contract, `concatenate` and `empty_batch`, a partition read whole, and the conversions of text and date-times: a reader's `datetime_counts` and `strings`, a consumer's `datetimes` |
| `src/dare/readers/` | the reader contract (`base.py`: `Reader`, `PartitionedReader`; a reader's `session`, `hold` and `attrs`, its `DTYPES` and `ACCEPTS_EMPTY_LISTING`, its declarations `widened` and `converted`), the registry (`registry.py`), the Arrow conversion shared by four readers and DARE's target reader (`columnar.py`) and one module per format |
| `src/dare/inputs.py` | a task's named resources (`Resource`, `AccessMode`), the bundle's checks and builders, the binding of a `source` relative to its upstream target, and `Resources`, which serves a project's consumer every resource but the stream and gives the section of any |
| `src/dare/streaming.py` | `rebatch` and `Prefetcher`, composed by `stream` |
| `src/dare/rules/` | the rule registry (`registry.py`: `register_rule_family`, `build_rules`, `RuleSet`), the family base, `Tally` and the report (`base.py`), and DARE's three registered families (`missing.py`, `bounds.py`, `ordering.py`) |
| `src/dare/storage.py` | the intermediate store, in part files of bounded size, its partition index and DARE's reader of its own targets: the one module that names its format |
| `src/dare/atomic.py` | all-or-nothing directories: publish, remove, temporary directories; a build's JSON files, written and read back (one that is not a JSON object is a located error) |
| `src/dare/keys.py` | content-addressed keys, a project task's (`task_key` through `produce`, `bundle_key` through `run_task` and `task_target`, its link a fingerprint, an upstream's key or `Links`, beside it the upstream task of each `source` relative to its upstream target) included, and target paths |
| `src/dare/provenance.py` | the manifest, the project's provenance (`Project`) and a reused target's manifest naming where the target is now |
| `src/dare/stages.py` | the task logic, free of Luigi: Reading, Preprocessing and a project's task (`produce`, `Consumer`; `run_task`, `task_target`, `ResourceConsumer`, `PartitionConsumer`, `FailureConsumer`), built and published through one core (`build_target`) |
| `src/dare/graph.py` | a project's task graph (`run_graph`, `Task`, `Status`, `Outcome`), run upstream first without a workflow engine |
| `src/dare/tasks.py` | the runner `run_workflow` (the DAG, the pre-build pass for `force`, `luigi.build`, the run summary) and the Luigi tasks: the only module of the package importing luigi |
| `src/dare/logconfig.py` | one root handler on stderr in a registered format (text, JSON or a project's, `register_format`); Luigi's loggers by name |
| `src/dare/errors.py`, `src/dare/constants.py` | the exception hierarchy (`RuleError` and `GraphError` among it), its locations, which name a partition, and the one-line error text, with the cleanup helpers (`raise_or_attach`, `attach`, `propagating_error`); named constants |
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
  `Consumer`, `run_task`, `task_target`, `ResourceConsumer`, `PartitionConsumer`, `FailureConsumer`, `run_workflow`)
  are imported on first use (`dev/tests/test_api.py`).
- Every error DARE raises on purpose derives from `DareError`; an entry point reports one outside a task as a single
  located line and exits with code 1. A project's graph reaches its entry point as one `GraphError`, logged as one
  line after each failure's own ERROR record.

Design decisions and their trade-offs: [`docs/adr/`](adr/).
