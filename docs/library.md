# DARE as a library

A project uses DARE by writing three things: a reader for its source, the configuration sections of its own tasks and a
consumer that writes each task's payload. DARE does the rest: it loads and validates the configuration, reads every
batch through the reader and checks it against the data contract, streams the batches partition by partition, and
publishes the payload all or nothing under a key, with a manifest. A task runs through `produce` over one dataset, or
through `run_task` over named resources driven by exactly one, streamed or pulled: a streamed resource is cleaned by
rules, among them rule families the project registers, and a pulled one is read by its consumer partition by
partition, in its own order; the others are read by lookup, as a table or as attributes. `run_graph` runs a project's
tasks upstream first, each given the targets of the tasks it reads. The three sample projects below are complete:
[`stations.py`](#the-sample-project-on-produce) runs through `produce` (`dev/tests/test_project.py` runs it),
[`basins.py`](#the-sample-project-on-run_task) through `run_task` (`dev/tests/test_resources.py`), and
[`orchards.py`](#the-sample-project-on-run_graph) as a graph of three tasks (`dev/tests/test_protocol.py`). The
[glossary](glossary.md) defines the terms.

The decisions behind resources, `run_task`, the bundle key and the manifest's `resources` ([ADR
0009](adr/0009-resources-and-run-task.md)), reader sessions, attributes and `DTYPES` ([ADR
0010](adr/0010-reader-sessions.md)), string columns ([ADR 0011](adr/0011-string-and-date-time-columns.md)) and
registered rule families ([ADR 0012](adr/0012-registered-rule-families.md)) have records of their own, as do what a
consumer is told and pulled partitions ([ADR 0013](adr/0013-consumer-protocol.md)), the task graph ([ADR
0014](adr/0014-project-task-graph.md)), a project task's keys ([ADR 0015](adr/0015-project-task-keys.md)), the
manifest's added fields ([ADR 0016](adr/0016-manifest-provenance.md)) and the entry helpers ([ADR
0017](adr/0017-entry-points-and-log-formats.md)).

## The public API

A project imports `dare` and nothing below it: every name it needs is in `dare.__all__`.

| Need | Names |
|---|---|
| Configuration | `load_config`, `Frozen`, `DatasetSection`, `StreamSection`, `OutputsSection`, `Column`, `Dtype`, `Role`, `Resource`, `AccessMode`, `Rule`, `ColumnRule`, `Violation`; DARE's own workflow: `load_workflow`, `Workflow`, `PreprocessingSection`, `MissingRule`, `MissingAction`, `RangeRule`, `OrderingRule`, `LoggingSection`, `LogLevel`, `LogFormat` |
| Readers | `Reader`, `SingleFileReader`, `PartitionedReader`, `NoOptions`, `MemoryMapOptions`, `Scalar`, `register_reader`, `build_reader`, `require_columns`, `common_length`, `natural_key` |
| Rules | `RuleFamily`, `Tally`, `Mask`, `register_rule_family`, `rule_id` |
| Data | `Batch`, `Partition`, `FLAT_PARTITION` |
| Conversions | `datetime_counts`, `strings` (a reader's), `datetimes` (a consumer's) |
| Tasks | `produce`, `Consumer`, `run_task`, `ResourceConsumer`, `PartitionConsumer`, `FailureConsumer`, `Resources`, `task_target`, `run_workflow`, `Manifest`, `read_manifest`, `target_dir`; `RESOURCE_ACCESS`, `RESOURCE_INPUTS`, `RESOURCE_WIDENED`, `RESOURCE_CONVERTED`, the keys of a manifest's per-resource record, the last present only where the reader declares a conversion |
| Task graph | `run_graph`, `Task`, `Status`, `Outcome` |
| Entry points | the modules `cli` (`add_arguments`, `start`, `exit_on_error`) and `logconfig` (`setup`, `register_format`) |
| Errors | `DareError`, `ConfigError`, `ContractError`, `ReaderError`, `RuleError`, `StreamError`, `TargetError`, `ProvenanceError`, `GraphError`, `Location` |

Importing `dare` loads no format library and no workflow engine: `produce`, `Consumer`, `run_task`, `task_target`,
`ResourceConsumer`, `PartitionConsumer`, `FailureConsumer` and `run_workflow` live in modules that do, and are imported
on their first use.

## A project's configuration

A project's root is a `Frozen` model (Pydantic, frozen, unknown keys refused) that holds DARE's sections beside its own:
a `DatasetSection` names the reader, its source, its options and the column contract; a `StreamSection` sets the batch
size and the prefetch depth; an `OutputsSection` sets the outputs root. `load_config(Root, config, overlays, sets)`
loads it as DARE loads its workflow: a base file, each overlay merged over it in order (mappings recursively, lists and
scalars replaced), then each `--set dotted.key=value`. Every failure is a `ConfigError` rendered `<source>:
<dotted.path>: <message>`, its source the file or `--set` that supplied the value. A mapping shared through a YAML
anchor is one mapping of the merged configuration wherever a file puts it at a key that holds no mapping yet, so an
overlay or `--set` into one alias changes every alias and moves the error source of every path that holds it, a list
item's included; an overlay's anchored mapping over mappings already there merges into each instead, leaving them
shared or apart as they were, a `<<` merge key copies the anchored entries into a mapping of its own, and in both cases
each mapping inside lands the same way.

For every top-level field holding a `DatasetSection`, the reader is looked up, its options are validated and the
contract is checked at that field's path. A top-level `Resource` is checked the same way, its rules bound at
`<field>.rules`; a top-level non-empty mapping of resources is one task's bundle, checked to be driven by exactly one of
them, streamed or pulled, each resource checked at `<field>.<name>` (resources several tasks share are separate
top-level fields); a top-level `LoggingSection`'s `format` is looked up among the registered formats ([Entry points and
logging](#entry-points-and-logging)). A bundle nested in a section, through its fields or the values of its mappings but
never a list, is checked as a top-level one at its own dotted path, `<section>.<bundle>.<name>`, while a lone resource
or section nested there is checked where it runs. What the model itself refuses, a wrong type or an unknown column
dtype, is named at the first resource as written. A bundle's names and driver are checked next, then every relative
`source`, then its resources in sorted name order, each in full, so an error there in a mapping several of them share,
`options` say, is named at the first in that order that refuses it. A `source` relative to its upstream target is
checked as written, since the target is known only in a run ([below](#a-source-relative-to-its-upstream-target)). A bad
reader name, option, contract, rule or log format therefore fails at load, before any task:

```
threshold.yaml: stations.threshold: Input should be greater than or equal to 0
options.yaml: dataset.options.memory_map: Extra inputs are not permitted
duplicate.yaml: dataset.columns.3.name: duplicate column name 'time_s'
base.yaml: inputs.readings.rules.0.family: unknown rule family 'absent'; registered families: flatline, missing, ordering, range
```

A root built in code skips the loader; `produce` and `run_workflow` build the reader the same way before any target
exists.

No section selects rows: a task reads every row its reader yields. A project that reads a subset makes the selection a
reader option, hashed with its dataset section, so a changed selection moves the key.

## The reader

A reader subclasses `Reader` and registers under its `name` with `@register_reader`;
[`adding-a-format.md`](adding-a-format.md) walks through one, and `SingleFileReader` supplies `_find` for a one-file
source. A source of several partitions, entities of variable length each known by a label, derives from
`PartitionedReader` and implements `_find` (the files), `_partitions` (the labels, from metadata only) and
`_iter_partition(label)` (one partition's stored units); [`partitions.md`](partitions.md) holds the details. A reader
that widens a column's stored integer dtype to the contract's, an int32 stored for an int64 column, declares it by
overriding `widened()`: `build_reader` refuses a declaration that names no int column of the contract, and the manifest
records the declared columns as `widened`. A widening is declared, never silent. A reader declares the column dtypes it
reads in `DTYPES`, every one by default, and `build_reader` refuses a contract column of another dtype at
`<path>.columns.<index>.dtype`; it opens its files through `self.hold`, so a session shares them, and returns the
source's attributes from `_attrs` ([`adding-a-format.md`](adding-a-format.md)). A reader exists once its module is
imported, so a project imports the module that registers it before the configuration naming it is loaded. A relative
`source` starts at the working directory: every read resolves it there, and the fingerprint records each file's absolute
path. One stated relative to its upstream target starts at that target instead, and its reader gets it absolute
([below](#a-source-relative-to-its-upstream-target)).

A source that lists no partition is an error, "no partition to read", unless its reader's class accepts an empty
listing:

```python
@register_reader
class SparseReader(BasinsReader):
    """The sample's reader over an archive that may hold no basin yet."""

    name = "basins-sparse"
    ACCEPTS_EMPTY_LISTING = True
```

The example, quoted from `dev/tests/test_resources.py`, derives from the second sample's reader. Its source then reads
as empty: a task it drives publishes a target whose manifest records no partition and `rows_in` 0. The class alone
decides, so no option turns this on, and a source that names no file stays an error.
[`partitions.md`](partitions.md#the-listing) states the limits.

A reader that casts a stored dtype to the contract's in a way that can change a value declares the columns by overriding
`converted()`, as this one, quoted from the same module, does:

```python
@register_reader
class DoublesReader(BasinsReader):
    """The sample's reader over an archive that stores each float32 column of the contract as float64."""

    name = "basins-doubles"

    def converted(self) -> frozenset[str]:
        return frozenset(column.name for column in self.columns if column.dtype is Dtype.FLOAT32)

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        for arrays in super()._iter_partition(label):
            yield arrays | {name: arrays[name].astype(np.float32) for name in self.converted()}
```

The manifest of a task the reader drives lists the columns as `converted`; under `run_task` each resource's record lists
its own. The declaration is owed for float64 to float32, an int64 to a float and stored text to a number. None is owed
where no value can change: an integer widening, which has `widened()`, float32 to float64, and `strings` and
`datetime_counts`, which keep every value or refuse; nor for a text format, which stores no dtype. A reader's own cast
that refuses every value it would change owes none either, and may be declared all the same, so that the manifest lists
the column. `build_reader` refuses a column the contract lacks, and one declared widened too. DARE sees the converted
arrays only, so the list is the reader's word, and a cast it does not declare stays unrecorded.

## The consumer

A project's task writes its payload through a consumer, any object with the two methods of `Consumer`:

- `consume(directory, batch)`, once per validated batch, in stream order: a batch holds the rows of one partition
  (`batch.partition`), the partitions arrive in `partitions()` order, and a partition without rows arrives as no batch,
  while the manifest's `partitions` lists every partition;
- `finish(directory)`, once after the last batch and before publication, returns the rows the payload holds, which the
  manifest records as `rows_out`. Over a source that lists no partition neither `consume` nor `end_partition` is called,
  so a file that must always be there is written here.

Three optional methods tell it more, each the method of a protocol that `isinstance` tests once per run:

- `begin(directory, resources)`, on a `ResourceConsumer`, called by `run_task` alone: once, before the first batch,
  with the `Resources` object the consumer keeps to read the task's other resources during the stream and in `finish`,
  or to pull its driving one ([Pulled partitions](#pulled-partitions));
- `end_partition(directory, label)`, on a `PartitionConsumer`: once per listed partition, in listing order, after its
  last batch and before the next partition's first, so a partition without rows, and one the rules emptied, is ended
  with no batch before it;
- `abort(directory, error)`, on a `FailureConsumer`: once, when the run fails before `finish` returns (a reader, stream
  or rule error, DARE's refusal of a streamed partition, a failing `begin`, `consume`, `end_partition` or `finish`), in
  the staging directory, which still exists and is removed after. It never follows a `finish` that returned: a failure
  after it, of DARE's checks (a consumer that wrote `manifest.json` or `report.json`), of the manifest or of the
  publication, calls no `abort`. An `Exception` that `abort` raises is logged at ERROR and attached as a note to the
  original error, which propagates; a `KeyboardInterrupt` or `SystemExit` it raises propagates in the original's place.

With batches of 4 rows over partitions `a`, `b`, `c` and `d` of 5, 0, 6 and 0 rows, the calls are `consume(a, 4)`,
`consume(a, 1)`, `end_partition(a)`, `end_partition(b)`, `consume(c, 4)`, `consume(c, 2)`, `end_partition(c)`,
`end_partition(d)` and `finish`; a rule that drops every row of `c` removes its two `consume` calls and keeps its end.
When a stream fails, the rows the re-batcher still holds for a partition reach no consumer, nor does that partition's
end: a reader failing on `c`'s first unit leaves `consume(a, 4)`, then `abort`. The names `begin`, `end_partition` and
`abort` are reserved: a consumer's method of one of these names is called with the protocol's arguments and meaning.

`directory` is the target's staging directory, its temporary sibling, renamed to the target at publication: a payload
refers to its own files relative to it. `manifest.json` there is DARE's, and so is `report.json` on a task with rules; a
consumer that writes either fails the build with a `TargetError`. Every file the consumer opens there is closed before
`finish` returns, best within the call that opened it, since Windows neither renames nor deletes a directory holding an
open file. A consumer that holds a file open across calls closes it in `abort`; without `abort`, a file it holds when
the stream fails keeps the staging directory on Windows, until a later build of that target removes it.

While the outputs root or a source is relative, no consumer call changes the working directory, even for a moment, and
whatever the paths none returns with it inside the staging directory. DARE reads a relative root and relative sources
against the working directory throughout the run: in every stream read (in the producer thread, while the consumer's
calls run, when the stream prefetches), in every `Resources` read, and after `finish`, through the manifest, the
publication and the cleanup. A change before `finish` returns can fail a read, with `abort`; one in `finish` breaks the
build afterwards, with no `abort`, and the staging directory may stay until the next build of that target. A `source`
relative to its upstream target is none of these: the call binds it to the target's absolute path.

The errors are split by their cause: DARE raises its own, each a `DareError`, for input and output (the configuration,
the reader and the contract, the rules, the target, the provenance), and a consumer raises the project's own for its
computation, which reach the caller as raised.

## `produce`

`produce(task=..., root=..., dataset=..., stream=..., sections=..., consumer=..., upstream=None)` runs a project's task
and returns its manifest:

1. A `task` that is not one plain name (empty, `.`, `..`, or holding `/`, `\` or `:`), a section named `dataset` or
   `stream`, the manifest's own, and a `Resource` given as `dataset`, whose access mode and rules `run_task` applies,
   are each a `ValueError`.
2. The reader `dataset` names is built (`build_reader`): its lookup, its options and the contract are checked.
3. The key ([Keys](#keys)) names the target `<root>/<task>/<key>` (`target_dir`). An existing target returns its
   manifest, not `built` and its `output` naming where the target is now, and the consumer is not called.
4. Otherwise the reader's batches, re-cut to `stream.batch_rows` rows (the last of each partition shorter) and
   prefetched `stream.prefetch_batches` deep, drive the consumer; then the manifest is written (the task, the key, the
   `dataset`, `stream` and project sections with their hashes, the inputs, row counts and timings, the partitions, the
   declared widenings and conversions) and the directory is published in one step; the manifest returned is `built`. An
   exception at any point publishes nothing and removes the staging directory, a `FailureConsumer` told first. So does a
   streamed partition that the listing taken before the stream lacks, or one arriving after a partition listed later: a
   `TargetError`, raised before the consumer sees that batch.

Without `upstream`, the key hashes the fingerprint of every file the reader resolves (absolute path, size and
modification time), and an input changed during the stream fails the build with a located `ReaderError` naming the
file. With `upstream`, the target of an earlier task, the key hashes that target's key instead, which the manifest
records as `upstream_key`, and every file the reader resolves must lie inside the upstream target, both paths resolved,
or the call is a `ValueError`: only then does the upstream key cover what is read. A relative or linked outputs root
passes; a file reached through a link that leaves the upstream target is refused. No rule runs on this path; a task
with rules runs through `run_task`.

`produce` keeps one dataset and one form of key: it takes no `rebuild`, no project provenance (`code`, `packages`), no
mapping of several upstreams and no `source` relative to its upstream target, and `task_target` names no target of it. A
project that needs one of them runs the task through `run_task`, as a bundle of one `stream` resource, under another
key, since the bundle key hashes each resource's section by its name.

## Resources and access modes

A `Resource` is a dataset section read in one access mode, its `access`:

- `stream`: the task's one streamed resource, whose batches drive the consumer as `produce`'s dataset does; it alone
  may carry `rules`;
- `random`: the resource that drives a task in place of a stream, its partitions pulled by the consumer, each whole,
  on demand and in the consumer's own order, through `resources.partitions(name)` and `resources.lookup(name, label)`
  ([Pulled partitions](#pulled-partitions)); rules on it are a `ConfigError` ("rules bind to the streamed resource");
- `lookup`: a partitioned source read partition by partition on demand: `resources.partitions(name)` lists the labels
  in natural order ([`partitions.md`](partitions.md)), and `resources.lookup(name, label)` returns one partition whole,
  as one validated batch stamped with its label; a label the source does not list is a `ReaderError`, as is any label
  where it lists none;
- `table`: a source of one partition read whole by `resources.table(name)` on first use and kept for the run; a source
  of several partitions is a `ReaderError`, a partitioned source being read by lookup. A table being one partition, or
  none, the reader of a flat store lists one label for it, `FLAT_PARTITION`; over a source that lists none, which its
  reader must accept ([The reader](#the-reader)), the table is a batch of no rows, of the contract's names and dtypes;
- `attrs`: the source's attributes, `resources.attrs(name)`, read on first use and kept for the run: a read-only
  mapping of keys exactly `str` to values exactly `str`, `int`, `float`, `bool` or `None`. It may omit `columns`, since
  its reader reads no column; a reader that declares a widened or converted column, or finds its files by column name as
  `npy` does, needs them. In every other mode the omission is refused as a missing field, when the resource is
  validated: a type checker lets a constructor call pass. A subclass of `Resource` that declares `columns` itself, with
  a default or under an alias, keeps what it declares. In a union of `Resource` and a type of the project's own, an
  `attrs` mapping without `columns` may fit both: a setting only one of them has decides, and of two that fit alike
  Pydantic takes the first listed (in left-to-right mode, the first that fits), so list the project's own type first.

A task's resources form a bundle, a mapping of names to resources driven by exactly one, streamed or pulled: a second
`stream` resource, or a `random` one beside a `stream` one or a second `random`, is a `ConfigError` at its `access`. A
name is one segment of a dotted path (a `str`, not empty, no `.`) and never `stream`, the manifest's own section. The
consumer is served every resource but the stream, by name, through `Resources`, on the consumer's thread only, since a
reader in a session serves one read at a time: a name the bundle lacks, or a resource asked in another mode than its
own, is a `ValueError`. A pulled resource is served as a lookup is, by `partitions` and `lookup`. Another thread or
process reads a partition through a reader of its own, built from the resource's section (`build_reader`), whose
`read_partition(label)` keeps nothing between calls. `resources.section(name)` returns that section for a resource of
any mode: the configured one or, where its `source` is relative to its upstream target, a copy with the `source` bound
to it, `relative_to_upstream` false, and all else, a subclass's own fields and cached values included, as configured. A
section is `unbound` while its `source` still names a place in an upstream target, and `build_reader` refuses it.

A source's partitions are all listed and read: labels a task must not read are excluded before reading, by an option
of the project's reader, so the listing, the key and the manifest's `partitions` leave them out alike.

Each reader reads inside its session, so its source is listed once and each file of a streamed or looked-up resource
opened once per resource: two resources over one source each open it, each reader having a session of its own. A pulled
resource, read in a one-pass session, keeps one partition's files open at a time and reopens a file pulled again after
another ([Pulled partitions](#pulled-partitions)). A lookup keeps every file it reads open until the run ends, with each
open file's metadata in memory (a Parquet part's footer), counting toward the process's open-file limit with every other
open file: at the limit the next open fails, publishing nothing, and the temporary sibling may stay until the next build
of that target. Raise the limit where the platform allows it, else look up fewer files in one task. A table's size and
the number of files a lookup reads are the project's to bound.

## `run_task`

`run_task(task=..., root=..., inputs=..., stream=..., sections=..., consumer=..., upstream=None, rebuild=False,
code=None, packages=())` runs a project's task over the bundle `inputs` and returns its manifest. It follows `produce`
step by step, with these differences:

1. Before any source is resolved, a `code` that is no directory or a package not installed is a `ProvenanceError`,
   and an `upstream` mapping that is empty or names a resource the bundle lacks is a `ValueError`. A section named
   `stream` or like a resource is a `ValueError`, as is a `task` that is not one plain name; a bundle
   not driven by exactly one resource, streamed or pulled, or a resource name refused, is a `ConfigError` at its path
   under `inputs`, as is a `source` relative to its upstream target when the call names no such target or the path could
   leave it ([below](#a-source-relative-to-its-upstream-target)). Every resource's reader and the stream's rules are
   built before any target exists. A `random` driver whose consumer is no `ResourceConsumer` is a `ValueError` before
   any build, whether its target exists or not.
2. The key hashes every resource's section by name, its access mode and rules included, the `stream` section, the link,
   each project section by name and, for a resource whose `source` is relative to its upstream target, that target's
   task ([Keys](#keys)). The link takes one form per `upstream`, a file outside the target it must lie in being a
   `ValueError`, or a `ConfigError` at a `source` relative to that target:
   - none: the fingerprint of every file the resources' readers resolve, a file several read entered once;
   - a target (a `Path`): that target's key, recorded as `upstream_key`, its task recorded for every resource in
     `upstream_tasks`, and every file any resource reads must lie inside that target;
   - a mapping of resource names to targets: each named target's key, recorded in `upstream_keys`, and its task in
     `upstream_tasks`, each named resource's files lying inside its own target, and the fingerprint of every other
     resource's files, which the run checks after the stream as it checks a task without upstream.
3. A `ResourceConsumer` gets the `Resources` object in `begin`, before the first batch; a plain `Consumer` runs as under
   `produce`, and a `random` driver's consumer pulls its partitions ([Pulled partitions](#pulled-partitions)).
4. The stream's rules, when it has them, clean each batch before the consumer sees it: a batch they empty is skipped,
   and `report.json` is written beside the payload ([The report](#the-report)).
5. Every reader's session ends after `finish`, before the manifest is built: no input is held at publication, and a
   failing close publishes nothing. The manifest records each resource under `resources`.
6. With `rebuild=True` an existing target is removed first and built again under the same key; a rebuild that fails
   after the removal leaves no target, as `pipeline.py --force` does. It renews that one target: a task reading it
   keeps its key and is reused over the new content unless it is rebuilt too, downstream after upstream.
7. `code` names a directory of the project's repository, resolved at the call, and `packages` names distributions: when
   the target is built, the manifest records under `project` that repository's commit and dirty flag (`git`) and each
   package's installed version (`versions`). The repository's state is read at the end of the run, after the stream,
   so a git failure then discards the staged payload, as DARE's own does. `git status` counts untracked files, so an
   outputs root inside the project's repository must be ignored by it, else DARE's staging directory and earlier
   targets read as dirty. Both are checked on every call but recorded only when the target is built: a reused target
   keeps its build's provenance, runs no git, and `rebuild` records anew.

### A source relative to its upstream target

A resource that names its upstream target by path gives its task a new key once the outputs root moves. With
`relative_to_upstream`, its `source` is a path inside that target instead:

```yaml
inputs:
  harvest:
    reader: orchards
    source: .  # the upstream target itself; `parts/a` is a path inside it
    relative_to_upstream: true
    access: stream
    columns:
      - {name: day, dtype: int64, role: time, unit: D}
      - {name: tree, dtype: int64, role: key}
      - {name: kilos, dtype: float32, role: value, unit: kg}
```

The call names the target as for any other resource, alone or in a mapping, `LATER` being the task's name here and
`STREAM` its `StreamSection`:

```python
def run_later(
    root: Path, inputs: Mapping[str, Resource], upstream: Path | Mapping[str, Path] | None, consumer: Consumer
) -> Manifest:
    """A later task over `upstream`: the harvest's target, or a mapping that names it for the resource `harvest`."""
    return run_task(
        task=LATER,
        root=root,
        inputs=inputs,
        stream=STREAM,
        sections={},
        consumer=consumer,
        upstream=upstream,
    )
```

Both are quoted from `dev/tests/test_upstreams.py`, whose tests run them; `dev/tests/test_guides.py` checks the quotes.

- **The reader** gets the path absolute and normalized: without a trailing slash or a `.` segment, the separators the
  platform's, the links in the target's own path followed. `source` is then a path, so a format whose source is none
  cannot be read this way.
- **The key** hashes `source` as written, so `a` and `a/` give two keys, beside the upstream target's key and the name
  of its task ([Keys](#keys)). [The hand-off](#a-projects-task-graph) says when the task is reused after a move. Two
  targets of one task and key under two outputs roots are not told apart: a task that compares them names them by path.
- **A reused target** keeps its build's manifest, whose `inputs` name the files where they were then, and a payload that
  stored a path of its input keeps it. The upstream key and `upstream_tasks` still find the upstream target.
- **The refusals** are each a `ConfigError`: at `inputs.harvest.relative_to_upstream` when the call names no upstream
  target for the resource; at `inputs.harvest.source` when the `source` is no relative path or holds a `..`, which fails
  at load too, and when a file the reader resolves lies outside the target, one reached through a link, say.
- **Outside a run** the target is unknown, so `build_reader` refuses the configured section. The loader checks such a
  resource wherever it checks any ([A project's configuration](#a-projects-configuration)), so a root's own validator
  builds no reader for one the loader checks. A validator that checks a lone resource nested in a section, which the
  loader leaves unchecked, builds its reader, as other code does, from a copy of the section with two fields set:
  `source`, to the absolute path inside the target, and `relative_to_upstream`, to false. A validator, which knows no
  target, sets any absolute path instead, since building a reader opens no source. With the second field alone, `source`
  would start at the working directory.

## Pulled partitions

A task driven by a `random` resource streams nothing. Its consumer, a `ResourceConsumer`, gets the `Resources` object
in `begin` and pulls the partitions itself, each whole and in its own order, through `resources.partitions(name)` and
`resources.lookup(name, label)`, a partition pulled twice included. It is called `begin` and `finish` only, with no
batch and no partition end; a failing pull fails the call that made it, and a `FailureConsumer`'s `abort` follows
once. The manifest records `partitions`, the listing, `rows_in` 0, since nothing was streamed, and `rows_out` as
`finish` returns; no report is written. The key, the publication and the `upstream` forms are those of a streamed
task.

The pulled resource is read in a one-pass session, so it keeps one partition's files open at a time however many the
consumer pulls, at the cost of reopening a file pulled again after another; a retaining session would hold every pulled
file until the run ends, against the open-file limit a lookup accepts. `Resources` serves the consumer's thread only. A
worker, in another thread or process, builds its own reader from the resource's section with `build_reader` and reads
`read_partition(label)`; `resources.section(name)` gives the consumer that section. The driving process alone owns the
staging directory and writes the manifest: a worker returns arrays, or writes files under the directory the consumer was
given, closed before `finish` returns. DARE adds no shuffling, sharding, sampling or row range: a consumer orders and
splits its pulls itself. In the third sample, `YieldsConsumer` pulls the orchards in reverse listing order and a spawned
process reads the first one again through `read_in_child`.

## Rules on a project task

The stream's `rules` is a list of mappings, each naming its registered family under `family` beside the family's
parameters: DARE's `missing`, `range` and `ordering`, with the parameters of DARE's own rules
([`tasks/preprocessing.md`](tasks/preprocessing.md)), or a family the project registers. The rules apply in list order,
each seeing only the rows the earlier ones kept. Each rule is checked at load and again in `run_task`, as DARE checks
its own: its family registered, its parameters valid, its columns known and listed once, one rule of a family per column
(per key or keyless time for ordering), and no id reported by two rules. A failure is a `ConfigError` at
`inputs.<name>.rules.<index>` or below it.

A rule family subclasses `RuleFamily[R]`, `R` its parameter model `Parameters`, a `Rule` (a `ColumnRule` for a rule over
`column` or `columns`), and registers under its `name` with `@register_rule_family` when its module is imported
([`adding-a-rule-family.md`](adding-a-rule-family.md) walks through one). A family exists once its module is imported,
so a project imports that module before the configuration naming the family is loaded. A name
that is empty, holds `.` or `+` or is registered already, a `Parameters` that is no `Rule`, and a family or `Parameters`
left abstract are each a `ValueError` at that import. The classmethod `check` holds the family's own load-time
refusals. `apply(arrays, keep, tally)` gets a read-only mapping of the batch's read-only arrays, those filled by earlier
rules included, and a read-only `keep`, the rows that survived the earlier rules; it drops rows only through
`tally.drop(id, hit)`, under one of its `drop_ids` (its own id `<family>.<subject>`, built by `rule_id`, by default), and
fills only through `tally.fill(column, hit, values)`, in one of its `fill_columns`. `Tally` refuses each of these with a
`ValueError` naming the family:

- a hit that is not a 1-D bool array of the batch's length, or that holds a row outside `keep`;
- a drop on a row the rule already dropped or filled, a fill on a row it dropped, and a second fill of one row of a
  column;
- fill values that are neither a scalar nor 1-D of the batch's length, that change the column's dtype, or that put a NaN
  into a non-nullable float column;
- an id or a column the family does not declare.

A family's verdict on a row depends on that row and the rows before it only, so its result is the same for any batch
size; `start_partition(label)` restarts the state it keeps per partition. A rule whose `on_violation` is `fail` fails
the run at the first row it would drop with a `RuleError` located at the partition, its batch of `stream.batch_rows`
rows within it and the row, the row a row-by-row pass refuses first for any batch size; nothing is published.

## The report

With rules, `report.json` holds the rows in and out, the drops per rule id, the fills per column and the first ten
global rows of each id, as Preprocessing's report does. A stream of several partitions adds `partitions`, each listed
label's rows, drops and fills keyed by label, a partition without rows at zero; a report over one partition, or none,
keeps the five keys. The file's keys are sorted; the manifest's `partitions` gives the listing order.

## String and date-time columns

A column of dtype `string` holds NumPy's variable-width strings (`StringDType`): a project's reader yields them and its
task streams them, while `validate_batch` refuses fixed-width text (`<U`) and Python objects in it. A reader converts
its text with `strings`, which refuses a missing value, anything that is not text and text NumPy cannot store, such as a
lone surrogate. DARE's own tasks store fixed-width columns only: a `Workflow` refuses a string column ("dare's own tasks
store fixed-width columns only: a string column needs a project task"), and every built-in reader declares the
fixed-width dtypes in `DTYPES` ("reader 'parquet' does not read string columns; it reads bool, float32, float64, int32,
int64").

Date-times travel as an int64 column whose `unit` names the epoch unit (`ns`, `s`, `D`), one of NumPy's codes after an
optional multiple (`10ms`): the reader converts with `datetime_counts`, which refuses a masked entry, and an array of
another unit or dtype rather than rescale it, and the consumer back with `datetimes`, NaT included. Both refuse a column
of any other unit, and both take a code at its word: a unit `m` meant as metres reads as minutes. NaT reaches the rules
as the int64 minimum, the earliest time: an ordering rule keeps it on a row it never compares (a key's first row ever
or, keyless, a partition's first), counts it a duplicate after only NaT and out of order after a valid time; a range
`min` above the minimum drops it, and `-.inf` keeps it. A project therefore drops missing times in its reader, or in a
registered family listed first.

## `run_workflow`

`run_workflow(workflow, force=False, logger=None)` runs DARE's own tasks, Reading and Preprocessing, as a Luigi DAG over
a validated `Workflow`, loaded from files (`load_workflow`) or built in code, and returns 0 when every task succeeded
and no target is invalid, else 1. It builds the dataset's reader first, so an unknown reader, a bad option or a bad
contract fails as a `ConfigError` before any task exists. `force` removes the targets of the whole DAG first. One
summary line per task goes to `logger`, the `dare.tasks` logger by default. `pipeline.py` is its command line.

It applies no logging configuration: the workflow's `logging` section takes effect through the command line only, whose
`cli.start` applies it. `run_workflow` keeps Luigi from configuring logging too (`no_configure_logging`) and leaves
handlers and levels, those of Luigi's loggers included, to its caller.

## A project's task graph

`run_graph(tasks, logger=None)` runs a project's tasks upstream first and returns each task's `Outcome` (`status`,
`manifest`, `error`) by name. A `Task` holds a name, a `run` callable and the names of the tasks it reads (`reads`):
`run` gets the target of each task it reads, by that task's name, and returns the manifest, as `run_task` and `produce`
do. A duplicate name, a read that names no task of the graph, or a cycle is a `ValueError` before any task runs.

- **Order.** The standard library's topological order over the tasks as declared (`graphlib`): a task runs after every
  task it reads. Only that is promised; the rest is observed: CPython runs the tasks by depth, each after all tasks of a
  smaller depth.
- **The hand-off.** A task's `run` gets `Path(manifest.output)` of each task it reads, the target's current absolute
  path, built or reused, so the hand-off holds from any working directory and after an outputs root moves. The path
  still enters the reading task's key, since its `source` names the upstream: after an outputs root moves or is
  re-linked, every task reading no target is reused, and every task reading one by path is rebuilt under a new key, its
  old target left in place. A `source` relative to its upstream target names no path: a task that states every `source`
  it reads from a target that way is reused, provided every task it reads kept its key, while one that reads a target by
  path gets a new key, and so does every task downstream of it.
- **Status.** A task is `built` or `reused`, from its manifest's `built`; `failed` when its `run` raises an `Exception`
  or returns no manifest (`None`, an object lacking `built` or a field its summary line prints, an `output` no `Path`
  accepts), its exception kept in its outcome; `blocked` when it reads a failed task, directly or through another, and
  is then never called. The tasks that read no failed task still run.
- **The error.** After the last task that can run, a run with a failure raises one `GraphError`: its `outcomes` give
  every task's status, its `__cause__` is the first failure in run order, and its message, one line, joins the failed
  tasks' lines (each the task's name, then its error) by `"; "`, then names the blocked tasks after `"; blocked: "`,
  both in run order; `message` holds that line too. The error pickles when its outcomes do: unpickling rebuilds it
  from the message and a dict of the outcomes. A failure is carried once its ERROR record is logged, also where a
  level or a filter drops the record, so no caller that regains control misses a failure.
- **What propagates at once.** A `KeyboardInterrupt` or `SystemExit` from a task, an error raised while a failure is
  caught (its exception's `__str__`, the logger's filters or handlers) or while a task's summary line is logged (the
  logger's filters or handlers), and an error of the runner's own propagate at once, unwrapped, with each failure
  carried until then attached as a note and a failure being caught as their `__context__`. No outcome is returned; a
  built or reused task's target is then in place, and a blocked task is never called, any target an earlier run left
  it untouched. An uncaught `SystemExit` ends the process with its own code, its notes unprinted: a task's
  `sys.exit(0)` after a failure exits 0, the failure shown by its ERROR record alone.
- **Kept exceptions.** A failed task's exception, kept in its outcome with its traceback, keeps the locals of its frames
  alive until the caller drops the outcomes.
- **Lines.** One line per task goes to `logger`, the `dare.graph` logger by default, at the task's turn in run order,
  each beginning with the task's name: a built or reused task's at INFO in `run_workflow`'s summary form, its status
  word `built` or `reused`; a failed task's, the ERROR record of its failure, with its traceback; a blocked task's at
  INFO, `<task> blocked by <failed>`, naming each failed task it reads, directly or through a blocked one, once and in
  run order.

An entry point that runs the graph inside `cli.exit_on_error()` exits 1 on a failure, its one boundary line the
`GraphError`'s text after each failure's own ERROR record ([Entry points and logging](#entry-points-and-logging)). In
the third sample, `graph` returns the three tasks and `main` runs them.

## Entry points and logging

A project's command line uses the modules `cli` and `logconfig`, as `pipeline.py` does. `cli.add_arguments(parser)`
adds the configuration arguments (`--config`, `--overlay`, `--set`). `cli.start(args, Root)` configures logging from
the defaults, so a configuration error has a handler, loads the project's root through `load_config`, then applies the
root's one `LoggingSection`, found by type: a root without one keeps the defaults, and one with two is a `ValueError`;
`cli.start(args)` still returns DARE's `Workflow`. `cli.exit_on_error()` turns a `DareError` into one ERROR line and
exit code 1, without a traceback, and lets any other exception propagate.

A log format is registered by name through `logconfig.register_format(name, factory)`, `factory` making a fresh
`logging.Formatter`; `text` and `json` are registered the same way, and a name registered already is a `ValueError`. A
format exists once registered, so a project registers it when its module is imported, before the configuration naming
it is loaded, as the third sample registers `brief`. An unknown `logging.format` is a `ConfigError` at load, located in
its file at its full path and naming the registered formats; `logconfig.setup` refuses it before it touches a handler,
so a section built in code leaves logging as it was.

## Keys

| Task | The key hashes |
|---|---|
| Reading | the `dataset` and `reading` sections and the input fingerprint |
| Preprocessing | Reading's key and the `preprocessing` section |
| A project's task through `produce` | the `dataset` and `stream` sections, the input fingerprint and each project section by name |
| A project's task through `produce`, over an upstream | the `dataset` and `stream` sections, the upstream key and each project section by name |
| A project's task through `run_task` | every resource's section by name (access mode and rules included), the `stream` section, the link (every resource's files' fingerprint; the upstream key; or, under a mapping, the named upstreams' keys and the other resources' files' fingerprint), each project section by name and, for a resource whose `source` is relative to its upstream target, that target's task |

A section is hashed through the sha256 of its canonical JSON, defaults included. A changed contract, reader option,
batch size or project setting therefore gives a new key, as does a changed input (path, size or modification time) of a
task without upstream, or of a resource no upstream names, and no stale target is reused. A second task's key changes
with its upstream's key, and so does its `dataset.source`, which names the upstream target: rebuilding the first task
under a new key rebuilds the second. Under `run_task`, a changed resource, access mode or rule gives a new key, and the
order a bundle is written in changes none. A `source` relative to its upstream target is hashed as written, so no path
of the target enters the key through it; the name of the target's task does, since two tasks over the same inputs and
sections share one key.

`task_target(...)`, given `run_task`'s arguments without the consumer, `rebuild`, `code` and `packages`, returns the
target `run_task` would publish, its key the last segment, without running the task: its checks, the sources'
resolution and the link included. A fingerprinted link stats the sources at that call, so the key holds while they are
unchanged. A key exists once every file its task reads exists: before its upstream target is published, a downstream
`task_target` raises what `run_task` would, the reader's "source not found: no file to read". A rebuilt target keeps
its key, and so do the tasks reading it, reused over its new content unless rebuilt too; a moved upstream target moves
its readers' keys where their sources name it by path, not where they are relative to it.

A target's path is its key: a readable path beside it, such as a link named after a date or a setting, is the
project's to build, from the manifest.

**Key stability.** A field added later to a hashed section enters its section's hash only when its value differs from
its default, so every section written before keeps its hash and every target its key; never through a blanket
`exclude_defaults`, which would also drop the default-valued fields today's hashes include and change every key.

## Manifests across versions

A manifest records two fields earlier versions of DARE did not write: `partitions`, the labels in stream order, and
`widened`, the declared widenings. DARE reads an earlier manifest as one flat partition (`[""]`) without widenings. The
compatibility is one way: an earlier DARE refuses a manifest holding the two fields ("not a manifest") while it finds
the target complete under the same key, so two versions keep separate outputs roots or rebuild with `--force`. A task
run through `run_task` also records `resources`, each resource's access mode, files and widenings by name, and its
conversions where its reader declares any; `upstream_keys`, each named upstream target's key, under a mapping of
upstreams; `project`, the `git` state of `code`'s repository and the `versions` of `packages`, read when the target is
built; and `upstream_tasks`, the task of each upstream target by the resource read from it, under either upstream form,
a name that enters the key only for a resource whose `source` is relative to that target. Any task records `converted`,
the conversions its reader declares, the driving one's under `run_task`. Each of the five is written only when set, so
every other manifest keeps its fields, and a manifest written before them loads. An earlier DARE refuses a manifest
holding `upstream_tasks` or `converted` ("not a manifest"), and loads one where only a resource's record holds
`converted`. No key reads a declaration, so a target built before its reader made one is reused with the manifest it
has.

`built` is never written: it says what one call did, `True` on the manifest of the call that built the target, and a
manifest read back holds `False`; a hand-written manifest holding it returns that value from a direct `read_manifest`
only. `output` is the target's absolute path when built, and the manifest `produce` and `run_task` return for a reused
target names where the target is now, while the file keeps the path it was written with.

The key hashes no code ([Keys](#keys)). A project whose new code version must give new keys puts its version into a
section of its own, which its tasks hash; `code` records its repository's commit and dirty flag in the manifest.

## The sample project on `produce`

`dev/tests/stations.py` is a complete project: one compressed NumPy archive per station, each station a partition, its
`count` stored as int32 and widened to the contract's int64; a section of its own; a consumer that writes each station
back as an archive; and its two runner calls, from files through `load_config` and in code. The same reader reads its
payload back, so a second task can run over the first's target. Its own `run_task` is a wrapper over `produce`, not
DARE's `run_task`, which the next sample calls. `dev/tests/test_project.py` runs it and checks that this text equals the
file.

```python
"""A sample project on dare: its reader, its configuration sections, its consumer and its runner calls.

The source holds one compressed NumPy archive per station, each station a partition labelled by the file stem. The
project's task writes every station back as an archive of its own in the target, so a second task reads the first
one's payload through the same reader. The project imports dare only through its public API.
"""

import zipfile
from collections.abc import Generator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
from numpy.typing import NDArray
from pydantic import Field, StrictInt

from dare import (
    Batch,
    Column,
    DatasetSection,
    Dtype,
    Frozen,
    Manifest,
    OutputsSection,
    Partition,
    PartitionedReader,
    Role,
    StreamSection,
    build_reader,
    load_config,
    produce,
    register_reader,
    require_columns,
)

SUFFIX = ".npz"
WIDENED = "count"  # stored as int32 in the source, read as the contract's int64
TASK = "stations"
SECTION = "stations"
COLUMNS = (
    Column(name="time_s", dtype=Dtype.INT64, role=Role.TIME, unit="s"),
    Column(name="count", dtype=Dtype.INT64, role=Role.VALUE),
    Column(name="level", dtype=Dtype.FLOAT32, role=Role.VALUE, nullable=True),
)


@register_reader
class StationsReader(PartitionedReader):
    """One archive per station in the source directory, labelled by its file stem; one unit per archive, so an empty
    archive is one unit without rows."""

    name = "stations"
    # EOFError: an empty file; TypeError: a stored count the widening refuses
    LIBRARY_ERRORS = (OSError, EOFError, ValueError, TypeError, zipfile.BadZipFile)

    def _find(self) -> Iterable[Path]:
        directory = Path(self.source)
        found = directory.glob(f"*{SUFFIX}", case_sensitive=True) if directory.is_dir() else ()
        return (path for path in found if path.is_file())

    def _partitions(self) -> tuple[Partition, ...]:
        return tuple(path.stem for path in self.resolve())

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        path = Path(self.source) / f"{label}{SUFFIX}"
        self._begin_file(path)
        with np.load(path) as archive:
            require_columns(archive.files, self.columns, self.location)
            arrays = {name: archive[name] for name in self.names}
        arrays[WIDENED] = arrays[WIDENED].astype(np.int64, casting="safe")
        yield arrays

    def widened(self) -> frozenset[str]:
        return frozenset({WIDENED})


class StationsSection(Frozen):
    """The project's own settings of its task: dare hashes them into the task's key and records them in its manifest
    (this sample's consumer copies every row and reads none of them)."""

    threshold: StrictInt = Field(ge=0)


class StationsWorkflow(Frozen):
    """The project's root: dare's dataset, stream and outputs sections beside the project's own."""

    dataset: DatasetSection
    stream: StreamSection
    outputs: OutputsSection
    stations: StationsSection


class StationsConsumer:
    """Writes one archive per station into the staging directory: a station's batches are held until a batch of another
    station arrives, or the stream ends, and its archive is opened and closed within that one call. Records every call:
    the directory and the batch, None for `finish`."""

    def __init__(self) -> None:
        self.calls: list[tuple[Path, Batch | None]] = []
        self.rows = 0
        self._held: list[Batch] = []

    def consume(self, directory: Path, batch: Batch) -> None:
        self.calls.append((directory, batch))
        if self._held and self._held[0].partition != batch.partition:
            self._write(directory)
        self._held.append(batch)

    def finish(self, directory: Path) -> int:
        self.calls.append((directory, None))
        if self._held:
            self._write(directory)
        return self.rows

    def _write(self, directory: Path) -> None:
        arrays = {name: np.concatenate([batch[name] for batch in self._held]) for name in self._held[0]}
        np.savez_compressed(directory / f"{self._held[0].partition}{SUFFIX}", allow_pickle=False, **arrays)
        self.rows += sum(batch.rows for batch in self._held)
        self._held = []


def run_task(
    root: StationsWorkflow, consumer: StationsConsumer, *, task: str = TASK, upstream: Path | None = None
) -> Manifest:
    """The project's task over the source `root` configures, or over the target of an earlier task (`upstream`)."""
    return produce(
        task=task,
        root=Path(root.outputs.root),
        dataset=root.dataset,
        stream=root.stream,
        sections={SECTION: root.stations},
        consumer=consumer,
        upstream=upstream,
    )


def run_from_files(config: Path, overlays: Sequence[Path], sets: Sequence[str], consumer: StationsConsumer) -> Manifest:
    """The project's task over the root loaded from a base file, overlays and `--set` items."""
    return run_task(load_config(StationsWorkflow, config, overlays, sets), consumer)


def write_source(directory: Path, lengths: Mapping[Partition, int]) -> Path:
    """A synthetic source in `directory`: one archive per station, `lengths[label]` rows each, `time_s` unique across
    stations, `count` stored as int32 and a NaN `level` every seventh row."""
    directory.mkdir(parents=True)
    start = 0
    for label, rows in lengths.items():
        index = np.arange(start, start + rows)
        level = (index % 11).astype(np.float32) / 4
        level[index % 7 == 0] = np.nan
        count = (index % 5).astype(np.int32)
        np.savez_compressed(directory / f"{label}{SUFFIX}", time_s=index.astype(np.int64), count=count, level=level)
        start += rows
    return directory


def read_in_child(
    dataset: DatasetSection, batch_rows: int, label: Partition
) -> list[list[tuple[Partition, dict[str, NDArray[Any]]]]]:
    """Two reads of the partition `label` by a reader this process builds from `dataset`: what a worker process runs,
    each batch as its label and its arrays."""
    reader = build_reader(dataset, batch_rows)
    return [[(batch.partition, dict(batch)) for batch in reader.read_partition(label)] for _ in range(2)]
```

## The sample project on `run_task`

`dev/tests/basins.py` is a complete project on `run_task`: one NumPy archive per source whose members are
`<label>.<column>`, read by a reader that lists the labels from the member names and holds the archive through
`self.hold`, so a session opens it once; a rule family of its own, `flatline`; a root whose `inputs` bundle streams the
readings, cleaned by `flatline` and DARE's keyless ordering rule, looks up each basin's gauges, reads the catalogue as a
table and the station's attributes; and a consumer that writes one archive per basin and a summary. Text is stored as
`<U` and read as variable-width strings, days as `datetime64[D]` read as int64 days. `dev/tests/test_resources.py` runs
it and checks that this text equals the file.

```python
"""A sample project on dare's `run_task`: its reader, its rule family, its configuration, its consumer and its runner.

Each source is one NumPy archive whose members are `<label>.<column>`, each label a partition (`.<column>` for the
flat one), beside an optional `attributes` member holding the source's attributes as JSON. The task streams the
readings of every basin, cleaned by the project's own `flatline` rule and dare's keyless ordering rule, looks up each
basin's gauge offsets while it streams, reads the catalogue as one table and the station's attributes, and writes one
archive per basin and a summary. Text is stored as `<U` and read as NumPy's variable-width strings; days are stored as
`datetime64[D]` and travel as int64 days. The project imports dare only through its public API.
"""

import json
import zipfile
from collections.abc import Generator, Mapping, Sequence
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any

import numpy as np
from numpy.typing import NDArray
from pydantic import Field

from dare import (
    Batch,
    Column,
    ColumnRule,
    ConfigError,
    Frozen,
    Manifest,
    Mask,
    OutputsSection,
    Partition,
    PartitionedReader,
    Resource,
    Resources,
    RuleFamily,
    Scalar,
    SingleFileReader,
    StreamSection,
    Tally,
    load_config,
    register_reader,
    register_rule_family,
    require_columns,
    run_task,
)

TASK = "basins"
SECTION = "basins"
READINGS, GAUGES, CATALOGUE, STATION = "readings", "gauges", "catalogue", "station"
ATTRIBUTES = "attributes"  # the archive member holding the source's attributes as JSON
SEPARATOR = "."  # between a member's label and its column
SUFFIX = ".npz"
SUMMARY = "summary.json"
STRING = np.dtypes.StringDType()


@register_reader
class BasinsReader(PartitionedReader, SingleFileReader):
    """One archive per source, its members `<label>.<column>`: the labels are listed from the member names, and the
    listing, every partition and the attributes are read through one held archive, so a session opens it once."""

    name = "basins"
    # EOFError: an empty file; KeyError: a member the archive lacks
    LIBRARY_ERRORS = (OSError, EOFError, KeyError, ValueError, zipfile.BadZipFile)

    def _partitions(self) -> tuple[Partition, ...]:
        with self._archive() as archive:
            return tuple(dict.fromkeys(label for label, separator, _ in map(_split, archive.files) if separator))

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        with self._archive() as archive:
            present = (column for member, _, column in map(_split, archive.files) if member == label)
            require_columns(present, self.columns, self.location)
            arrays = {name: _converted(archive[f"{label}{SEPARATOR}{name}"]) for name in self.names}
        yield arrays

    def _attrs(self) -> Mapping[str, Scalar]:
        with self._archive() as archive:
            if ATTRIBUTES not in archive.files:
                return {}
            attributes: dict[str, Scalar] = json.loads(archive[ATTRIBUTES].item())
            return attributes

    def _archive(self) -> AbstractContextManager[Any]:
        path = self._file()
        return self.hold(path, lambda: np.load(path))


def _split(member: str) -> tuple[str, str, str]:
    return member.rpartition(SEPARATOR)


def _converted(array: NDArray[Any]) -> NDArray[Any]:
    """A stored array in the contract's dtype: text as variable-width strings, days as int64 days."""
    if array.dtype.kind == "U":
        return array.astype(STRING)
    if array.dtype.kind == "M":
        return array.astype(np.int64)
    return array


class FlatlineRule(ColumnRule):
    """A row whose columns all hold one value: a stuck sensor."""


@register_rule_family
class FlatlineFamily(RuleFamily[FlatlineRule]):
    """Drops a row whose listed columns all hold one value, under `flatline.<columns>`."""

    name = "flatline"
    Parameters = FlatlineRule

    @classmethod
    def check(cls, rule: FlatlineRule, columns: Mapping[str, Column], path: str) -> None:
        if len(rule.names) < 2:
            raise ConfigError(path, "a flatline rule compares two or more columns")

    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
        first, *others = (arrays[name] for name in self.rule.names)
        tally.drop(self.own_id, keep & np.logical_and.reduce([other == first for other in others]))


class BasinsSection(Frozen):
    """The project's own settings of its task, hashed into its key: the scale applied to the gauge offsets."""

    scale: float = Field(gt=0)


class BasinsWorkflow(Frozen):
    """The project's root: one task's resources, dare's stream and outputs sections, and the project's own."""

    inputs: dict[str, Resource] = Field(min_length=1)
    stream: StreamSection
    outputs: OutputsSection
    basins: BasinsSection


class BasinsConsumer:
    """Writes one archive per basin, its levels shifted by the basin's gauge offsets, looked up while the stream runs;
    then, in `finish`, a summary of the station's attributes, the catalogue's names, the rows of one basin's gauges read
    again, and the rows written."""

    def __init__(self, section: BasinsSection) -> None:
        self.rows = 0
        self._scale = section.scale
        self._held: list[Batch] = []
        self._resources: Resources | None = None

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources

    def consume(self, directory: Path, batch: Batch) -> None:
        if self._held and self._held[0].partition != batch.partition:
            self._write(directory)
        self._held.append(batch)

    def finish(self, directory: Path) -> int:
        if self._held:
            self._write(directory)
        resources = self._served()
        first = resources.partitions(GAUGES)[0]
        summary = {
            "station": dict(resources.attrs(STATION)),
            "basins": resources.table(CATALOGUE)["name"].tolist(),
            "gauges": {first: resources.lookup(GAUGES, first).rows},
            "rows": self.rows,
        }
        (directory / SUMMARY).write_text(json.dumps(summary, sort_keys=True), encoding="utf-8")
        return self.rows

    def _write(self, directory: Path) -> None:
        label = self._held[0].partition
        arrays = {name: np.concatenate([batch[name] for batch in self._held]) for name in self._held[0]}
        gauges = self._served().lookup(GAUGES, label)
        offsets = dict(zip(gauges["gauge"].tolist(), gauges["offset"].tolist(), strict=True))
        offset = np.array([offsets[gauge] for gauge in arrays["gauge"].tolist()], dtype=np.float32) * self._scale
        np.savez_compressed(
            directory / f"{label}{SUFFIX}",
            allow_pickle=False,
            day=arrays["day"].astype("datetime64[D]"),
            low=arrays["low"] + offset,
            high=arrays["high"] + offset,
            quality=np.array(arrays["quality"].tolist(), dtype=np.str_),  # NumPy casts its strings to sized text only
        )
        self.rows += len(arrays["day"])
        self._held = []

    def _served(self) -> Resources:
        if self._resources is None:
            raise ValueError("the consumer runs through run_task, which calls begin before the first batch")
        return self._resources


def run_basins(root: BasinsWorkflow, consumer: BasinsConsumer, *, upstream: Path | None = None) -> Manifest:
    """The project's task over the resources `root` configures, or over the target of an earlier task (`upstream`)."""
    return run_task(
        task=TASK,
        root=Path(root.outputs.root),
        inputs=root.inputs,
        stream=root.stream,
        sections={SECTION: root.basins},
        consumer=consumer,
        upstream=upstream,
    )


def run_from_files(config: Path, overlays: Sequence[Path], sets: Sequence[str]) -> Manifest:
    """The project's task over the root loaded from a base file, overlays and `--set` items."""
    root = load_config(BasinsWorkflow, config, overlays, sets)
    return run_basins(root, BasinsConsumer(root.basins))


def write_archive(path: Path, partitions: Mapping[Partition, Mapping[str, NDArray[Any]]], **attributes: Scalar) -> Path:
    """A source archive at `path`: each partition's columns as members `<label>.<column>`, the attributes as JSON."""
    path.parent.mkdir(parents=True, exist_ok=True)
    members = {
        f"{label}{SEPARATOR}{name}": array for label, arrays in partitions.items() for name, array in arrays.items()
    }
    if attributes:
        members[ATTRIBUTES] = np.array(json.dumps(attributes))
    np.savez(path, allow_pickle=False, **members)
    return path
```

## The sample project on `run_graph`

`dev/tests/orchards.py` is a complete project of three tasks over synthetic sources, one NumPy archive per orchard, each
orchard a partition. `harvest` streams its source, cleaned by its rules, to a consumer that is a `PartitionConsumer` and
a `FailureConsumer`: it writes one archive per orchard when DARE ends that orchard's partition, and drops what it holds
when told of a failure. `yields` pulls a second source of its own (`random`), in reverse listing order, and a spawned
process reads one orchard again through a reader of its own. `summary` streams the harvest's target and looks up the
yields' target, its `upstream` a mapping naming both. `graph` returns the three tasks, each running the consumer the
caller gives or the sample's own; `main`, built from `cli`, runs them inside `cli.exit_on_error()`, with a log format
`brief` the module registers at import. `dev/tests/test_protocol.py` runs it and checks that this text equals the file.

```python
"""A sample project on dare's task graph: three tasks, a reader, the consumers, the graph and the command line.

Each source holds one NumPy archive per orchard, each orchard a partition labelled by the file stem. `harvest` streams
the day's weighings of every tree, cleaned by the source's rules, and writes one archive per orchard when dare ends
that orchard's partition; `yields` pulls the expected yields of every orchard, in reverse listing order, and a worker
process reads one orchard again through a reader of its own; `summary` streams the harvest's target and looks up the
yields' target, both its upstreams, and writes each orchard's totals. The project imports dare only through its public
API.
"""

import argparse
import functools
import json
import logging
import multiprocessing
import zipfile
from collections.abc import Generator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
from numpy.typing import NDArray
from pydantic import Field

from dare import (
    AccessMode,
    Batch,
    Column,
    Consumer,
    Dtype,
    Frozen,
    LoggingSection,
    Manifest,
    OutputsSection,
    Partition,
    PartitionedReader,
    Resource,
    ResourceConsumer,
    Resources,
    Role,
    StreamSection,
    Task,
    build_reader,
    cli,
    logconfig,
    register_reader,
    require_columns,
    run_graph,
    run_task,
)

HARVEST, YIELDS, SUMMARY = "harvest", "yields", "summary"  # the tasks; each resource is named after its task
WEIGHTS = "weights"  # the harvest task's own section
READER = "orchards"
SUFFIX = ".npz"
WORKER = "worker"  # the folder of the yields target in which its worker process writes
SUMMARY_FILE = "summary.json"
WORKER_TIMEOUT_S = 60
BRIEF = "brief"  # a log format of the project's own, registered at import, before a configuration names it
HARVEST_COLUMNS = (
    Column(name="day", dtype=Dtype.INT64, role=Role.TIME, unit="D"),
    Column(name="tree", dtype=Dtype.INT64, role=Role.KEY),
    Column(name="kilos", dtype=Dtype.FLOAT32, role=Role.VALUE, unit="kg"),
)
YIELD_COLUMNS = (
    Column(name="tree", dtype=Dtype.INT64, role=Role.KEY),
    Column(name="expected", dtype=Dtype.FLOAT32, role=Role.VALUE, unit="kg"),
)

logconfig.register_format(BRIEF, functools.partial(logging.Formatter, "%(levelname)s %(name)s: %(message)s"))


@register_reader
class OrchardsReader(PartitionedReader):
    """One archive per orchard in the source directory, labelled by its file stem; one unit per archive, opened
    through `self.hold`, so a session shares it."""

    name = READER
    # EOFError: an empty file; KeyError: a member the archive lacks
    LIBRARY_ERRORS = (OSError, EOFError, KeyError, ValueError, zipfile.BadZipFile)

    def _find(self) -> Iterable[Path]:
        directory = Path(self.source)
        found = directory.glob(f"*{SUFFIX}", case_sensitive=True) if directory.is_dir() else ()
        return (path for path in found if path.is_file())

    def _partitions(self) -> tuple[Partition, ...]:
        return tuple(path.stem for path in self.resolve())

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        path = Path(self.source) / f"{label}{SUFFIX}"
        self._begin_file(path)
        with self.hold(path, lambda: np.load(path)) as archive:
            require_columns(archive.files, self.columns, self.location)
            arrays = {name: archive[name] for name in self.names}
        yield arrays


class WeightsSection(Frozen):
    """The project's own setting of its harvest task, hashed into that task's key: the factor its weights are scaled
    by."""

    scale: float = Field(gt=0)


class OrchardsWorkflow(Frozen):
    """The project's root: the harvest and yields sources, each the one resource of its task, dare's stream and
    outputs sections, the project's own section and the logging `cli.start` applies."""

    harvest: Resource
    yields: Resource
    stream: StreamSection
    outputs: OutputsSection
    weights: WeightsSection
    logging: LoggingSection = Field(default_factory=LoggingSection)


class HarvestConsumer:
    """Writes one archive per orchard, its weights scaled: an orchard's batches are held until dare ends its partition,
    so an orchard without rows, or one the rules emptied, is written without rows; a failure drops what is held."""

    def __init__(self, section: WeightsSection) -> None:
        self.rows = 0
        self._scale = section.scale
        self._held: list[Batch] = []

    def consume(self, directory: Path, batch: Batch) -> None:
        self._held.append(batch)

    def end_partition(self, directory: Path, label: Partition) -> None:
        arrays = {column.name: joined(self._held, column) for column in HARVEST_COLUMNS}
        arrays["kilos"] = arrays["kilos"] * self._scale
        save(directory / f"{label}{SUFFIX}", arrays)
        self.rows += len(arrays["day"])
        self._held = []

    def finish(self, directory: Path) -> int:
        return self.rows

    def abort(self, directory: Path, error: BaseException) -> None:
        self._held = []


class YieldsConsumer:
    """Pulls every orchard of the yields resource whole, in reverse listing order (or in listing order), each written
    as an archive; a worker process then reads the first orchard through a reader it builds from the resource's
    section and writes its copy under `worker/`, as a project's workers read their share. Records the labels it
    pulled, in order."""

    def __init__(self, section: Resource, batch_rows: int, *, reverse: bool = True) -> None:
        self.pulled: list[Partition] = []
        self._section = section
        self._batch_rows = batch_rows
        self._reverse = reverse
        self._resources: Resources | None = None

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources

    def consume(self, directory: Path, batch: Batch) -> None:
        raise ValueError("a pulled task is streamed no batch")

    def finish(self, directory: Path) -> int:
        resources = served(self._resources)
        labels = resources.partitions(YIELDS)
        rows = 0
        for label in reversed(labels) if self._reverse else labels:
            batch = resources.lookup(YIELDS, label)
            save(directory / f"{label}{SUFFIX}", batch)
            self.pulled.append(label)
            rows += batch.rows
        (directory / WORKER).mkdir()
        with multiprocessing.get_context("spawn").Pool(1) as pool:
            work = (self._section, self._batch_rows, labels[0], directory / WORKER)
            pool.apply_async(read_in_child, work).get(timeout=WORKER_TIMEOUT_S)
        return rows


class SummaryConsumer:
    """Sums each orchard's harvested weight from the stream of the harvest's target and, when dare ends the orchard's
    partition, looks up its expected yield in the yields' target; writes the totals in `finish`, one row per orchard."""

    def __init__(self) -> None:
        self.totals: dict[Partition, dict[str, float]] = {}
        self._harvested = 0.0
        self._resources: Resources | None = None

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources

    def consume(self, directory: Path, batch: Batch) -> None:
        self._harvested += float(batch["kilos"].sum())

    def end_partition(self, directory: Path, label: Partition) -> None:
        expected = float(served(self._resources).lookup(YIELDS, label)["expected"].sum())
        self.totals[label] = {"harvested": self._harvested, "expected": expected}
        self._harvested = 0.0

    def finish(self, directory: Path) -> int:
        (directory / SUMMARY_FILE).write_text(json.dumps(self.totals, sort_keys=True), encoding="utf-8")
        return len(self.totals)


def main(argv: Sequence[str] | None = None) -> int:
    """The project's command line: its graph over the root its configuration gives; exit code 1, after each failure's
    own ERROR record, with one line naming the failed and the blocked tasks."""
    parser = argparse.ArgumentParser(description="Run the orchards project's tasks.")
    cli.add_arguments(parser)
    args = parser.parse_args(argv)
    with cli.exit_on_error():
        run_graph(graph(cli.start(args, OrchardsWorkflow)))
    return 0


def graph(
    root: OrchardsWorkflow,
    *,
    harvest: Consumer | None = None,
    yields: ResourceConsumer | None = None,
    summary: Consumer | None = None,
    rebuild: bool = False,
) -> list[Task]:
    """The project's three tasks over `root`, `summary` reading the targets of `harvest` and `yields`; each task runs
    the consumer given for it, else a fresh one of the sample's own, and with `rebuild` every task is built again."""

    def run_harvest_task(targets: Mapping[str, Path]) -> Manifest:
        return run_harvest(root, HarvestConsumer(root.weights) if harvest is None else harvest, rebuild=rebuild)

    def run_yields_task(targets: Mapping[str, Path]) -> Manifest:
        consumer = YieldsConsumer(root.yields, root.stream.batch_rows) if yields is None else yields
        return run_yields(root, consumer, rebuild=rebuild)

    def run_summary_task(targets: Mapping[str, Path]) -> Manifest:
        return run_summary(root, targets, SummaryConsumer() if summary is None else summary, rebuild=rebuild)

    return [
        Task(HARVEST, run_harvest_task),
        Task(YIELDS, run_yields_task),
        Task(SUMMARY, run_summary_task, reads=(HARVEST, YIELDS)),
    ]


def run_harvest(root: OrchardsWorkflow, consumer: Consumer, *, rebuild: bool = False) -> Manifest:
    """The harvest task: its source streamed, cleaned by its rules, to `consumer`."""
    return run_task(
        task=HARVEST,
        root=Path(root.outputs.root),
        inputs={HARVEST: root.harvest},
        stream=root.stream,
        sections={WEIGHTS: root.weights},
        consumer=consumer,
        rebuild=rebuild,
    )


def run_yields(root: OrchardsWorkflow, consumer: ResourceConsumer, *, rebuild: bool = False) -> Manifest:
    """The yields task: its source, a `random` resource, pulled by `consumer`."""
    return run_task(
        task=YIELDS,
        root=Path(root.outputs.root),
        inputs={YIELDS: root.yields},
        stream=root.stream,
        sections={},
        consumer=consumer,
        rebuild=rebuild,
    )


def run_summary(
    root: OrchardsWorkflow, targets: Mapping[str, Path], consumer: Consumer, *, rebuild: bool = False
) -> Manifest:
    """The summary task over the targets of the harvest and the yields, each the upstream its resource is read from."""
    return run_task(
        task=SUMMARY,
        root=Path(root.outputs.root),
        inputs=summary_inputs(targets),
        stream=root.stream,
        sections={},
        consumer=consumer,
        upstream={HARVEST: targets[HARVEST], YIELDS: targets[YIELDS]},
        rebuild=rebuild,
    )


def summary_inputs(targets: Mapping[str, Path]) -> dict[str, Resource]:
    """The summary task's resources, read from `targets`: the harvest's streamed to its consumer, the yields' looked
    up."""
    return {
        HARVEST: Resource(
            reader=READER, source=str(targets[HARVEST]), columns=HARVEST_COLUMNS, access=AccessMode.STREAM
        ),
        YIELDS: Resource(reader=READER, source=str(targets[YIELDS]), columns=YIELD_COLUMNS, access=AccessMode.LOOKUP),
    }


def read_in_child(section: Resource, batch_rows: int, label: Partition, directory: Path) -> None:
    """A worker process's share: the orchard `label` read by a reader this process builds from `section`, written as an
    archive in `directory`."""
    batches = list(build_reader(section, batch_rows).read_partition(label))
    save(directory / f"{label}{SUFFIX}", {column.name: joined(batches, column) for column in section.columns})


def write_orchards(directory: Path, orchards: Mapping[Partition, Mapping[str, NDArray[Any]]]) -> Path:
    """A synthetic source in `directory`: one archive per orchard, each column a member."""
    directory.mkdir(parents=True)
    for label, arrays in orchards.items():
        save(directory / f"{label}{SUFFIX}", arrays)
    return directory


def joined(batches: Sequence[Batch], column: Column) -> NDArray[Any]:
    """The column's rows across `batches`, in order; none, of its dtype, without a batch."""
    return np.concatenate([batch[column.name] for batch in batches]) if batches else np.empty(0, column.numpy_dtype)


def save(path: Path, arrays: Mapping[str, NDArray[Any]]) -> None:
    np.savez_compressed(path, allow_pickle=False, **arrays)


def served(resources: Resources | None) -> Resources:
    """The `Resources` object `begin` handed a consumer."""
    if resources is None:
        raise ValueError("the consumer runs through run_task, which calls begin first")
    return resources
```
