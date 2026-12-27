# ADR 0014: a project's task graph and its failure contract

Status: accepted, amended by ADR 0015

## Context

A project of several tasks, one reading another's target, wrote its own loop: it chose an order, handed each task the
targets it read and decided what a failure stopped. DARE's own DAG runs on Luigi, whose task parameters are
serialisable values, while a project's task closes over its consumer, an object; and within the package only
`src/dare/tasks.py` imports Luigi.

## Decision

- **Tasks, upstream first.** A `Task` holds a name, a `run` callable and the names of the tasks it reads. `run_graph`
  runs the tasks in the standard library's topological order (`graphlib.TopologicalSorter`, given the tasks in their
  declared order, then `static_order()`), after refusing a duplicate name, a read that names no task of the graph, or a
  cycle as a `ValueError` before any task runs. Upstream first is promised; the rest of the order is observed, not
  promised: CPython 3.9, 3.13 and 3.14 order every probed graph by depth, every task after all tasks of a smaller depth,
  alike. Amends [ADR 0008](0008-partitions-and-the-library-seam.md): the library runs a project's tasks too, without a
  workflow engine.
- **The hand-off.** Each task's `run` gets, by name, the target of each task it reads: `Path(manifest.output)`, the
  target's current absolute path, built or reused, so the hand-off holds from any working directory and after an
  outputs root moves, and the runner needs no root. The path still enters the reading task's key, since its `source`
  names the upstream: after an outputs root moves, every task reading no target is reused, and every task reading one
  is rebuilt under a new key, its old target left in place. Amended 2026-12-26: a `source` relative to its upstream
  target ([ADR 0015](0015-project-task-keys.md)) names no path, so a task that states every `source` it reads from a
  target that way is reused after a move, provided every task it reads kept its key. One task that reads a target by
  path gets a new key, and so does every task downstream of it.
- **Failures carried, then raised.** A task whose `run` raises an `Exception`, or returns no manifest (`None`, an object
  lacking `built` or a field its summary line prints, an `output` no `Path` accepts), fails as that task, its exception
  kept in its `Outcome`. Every task reading it, directly or through another, is blocked and never called; the tasks that
  do not read it still run. After the last task that can run, one `GraphError` holds every task's outcome and chains
  from the first failure in run order; its message, one line, joins the failed tasks' lines (each the task's name, then
  its error) by `"; "` in run order, then adds `"; blocked: "` and the blocked tasks' names in run order. A failure is
  carried once the logging call of its ERROR record returns, also where a level or a filter drops that record.
- **What propagates at once.** A `KeyboardInterrupt` or `SystemExit` from a task, an error raised while a failure is
  caught (its exception's `__str__`, or a filter or handler of the logger writing its record) or while a task's summary
  line is logged, and an error of the runner's own propagate at once, unwrapped: each failure carried until then is
  attached as a note, its line, and a failure being caught is the error's `__context__`, its line in no note. No
  `GraphError` is raised and no outcome returned; a built or reused task's target is then in place, and a blocked task
  is never called, any target an earlier run left it untouched.
- **One line per task.** Each task's line goes to the logger, `dare.graph` by default, at its turn in run order, and
  begins with the task's name: a built or reused task's at INFO, in the form of `run_workflow`'s summary lines, its
  status word `built` or `reused`, read from the manifest's `built` ([ADR 0016](0016-manifest-provenance.md)); a failed
  task's, the ERROR record of its failure, with its traceback; a blocked task's at INFO, naming each failed task it
  reads, directly or through a blocked one, once and in run order.

## Consequences

- Every task not downstream of a failure runs, so its target is there for the next run's reuse, and no caller that
  regains control misses a failure: it gets the `GraphError`, or the propagating exception with each carried failure as
  a note. Only a task's own exit request ends the process with that task's code: Python prints neither the traceback
  nor the notes of an uncaught `SystemExit`, so a task's `sys.exit(0)` after a failure exits 0, the failure shown by its
  ERROR record alone.
- An entry point that runs the graph inside `cli.exit_on_error()` exits 1, its one boundary line the `GraphError`'s
  text after each failure's own ERROR record ([ADR 0017](0017-entry-points-and-log-formats.md)).
- A failed task's exception, kept in its outcome with its traceback, keeps the locals of its frames alive until the
  caller drops the outcomes.
- `GraphError` lives in `src/dare/errors.py` beside every DARE error. Its arguments hold its message and outcomes, so
  an error whose outcomes pickle survives a process boundary.
- Trade-offs: the tasks run one at a time, in one process, without retries; a moved outputs root rebuilds every task
  that reads a target by path, and every task downstream of it (amended 2026-12-26).

## Alternatives

- Returning the outcomes: a caller could ignore a failure.
- Stopping at the first failure: the independent tasks would wait for the next run.
- Luigi: a consumer is an object, not a serialisable parameter, and only `src/dare/tasks.py` may import Luigi.
- A hand-written depth-first visit: the standard library's sorter already orders upstream first and reports cycles.
