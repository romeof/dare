"""A project's task graph, run without a workflow engine: each `Task` names the tasks whose targets it reads, and
`run_graph` runs them upstream first, hands each task the targets it reads, reports each as built, reused, failed or
blocked, and raises one `GraphError` after the last task that could run when any failed.

A task's call closes over its consumer, an object no workflow engine's parameter serialises, so the order is the
standard library's topological order (`graphlib`) over the tasks as declared: a task runs after every task it reads,
and the rest of the order is `graphlib`'s, promised by nothing here.
"""

import graphlib
import logging
from collections.abc import Callable, Mapping, Sequence
from enum import StrEnum
from pathlib import Path
from typing import NamedTuple

from dare.constants import TASK_SUMMARY_FORMAT
from dare.errors import GraphError, describe_error
from dare.provenance import Manifest


class Task(NamedTuple):
    """One task of a project's graph: its name; the call that runs it, given the target of each task it reads by that
    task's name and returning its manifest, as `run_task` and `produce` do; and the names of the tasks it reads."""

    name: str
    run: Callable[[Mapping[str, Path]], Manifest]
    reads: tuple[str, ...] = ()


class Status(StrEnum):
    """What a graph run did with a task: built its target, reused it, failed, or never called it, blocked by a failure
    it reads."""

    BUILT = "built"
    REUSED = "reused"
    FAILED = "failed"
    BLOCKED = "blocked"


class Outcome(NamedTuple):
    """A task's outcome in a graph run: its status, its manifest when built or reused, its exception when failed."""

    status: Status
    manifest: Manifest | None
    error: Exception | None


def run_graph(tasks: Sequence[Task], logger: logging.Logger | None = None) -> dict[str, Outcome]:
    """Run `tasks` upstream first and return each task's `Outcome` by name when none failed, each `BUILT` or `REUSED`
    from its manifest's `built`.

    A duplicate name, a read that names no task of `tasks`, or a cycle is a `ValueError` before any task runs. Each
    task's `run` gets the target of each task it reads, by that task's name: `Path(manifest.output)`, the target's
    current absolute path, so the hand-off holds from any working directory and after an outputs root moves (a task then
    gets a new key where a source it reads names a target by its path, and so does every task downstream of it; a source
    relative to its upstream target names no path). A task whose `run` raises an `Exception` or returns no manifest
    (`None`, an object lacking `built` or a field its summary line prints, an `output` no `Path` accepts) is `FAILED`,
    its exception kept in its outcome with its traceback, so the locals of its frames live until the outcomes are
    dropped; every task reading it, directly or through another, is `BLOCKED` and never called, while the tasks that do
    not read it still run. After the last of them, a run with a failure raises one `GraphError` holding every outcome,
    chained from the first failure in run order, its message the failed tasks' lines (each the task's name, then its
    error) joined by `"; "` in run order, then `"; blocked: "` and the blocked tasks' names in run order.

    Any other exception propagates at once, unwrapped, each failure carried until then attached as a note (its line),
    and no outcome is returned: a `KeyboardInterrupt` or `SystemExit` from a task; an error raised while a failure is
    caught (its exception's `__str__`, or a filter or handler of `logger` while its record is written; that failure is
    then the error's `__context__` and no note) or while a summary line is logged; an error of this function's own. An
    uncaught `SystemExit` ends the process with its own code, its notes unprinted.

    One line per task goes to `logger` (this module's by default) at its turn in run order, each beginning with the
    task's name: a built or reused task's at INFO in the form of `run_workflow`'s summary lines, its status `built` or
    `reused`; a failed task's at ERROR, its line with the traceback, logged where its failure is caught; a blocked
    task's at INFO, naming each failed task it reads, directly or through a blocked one, once and in run order. A
    failure is carried once its record is logged, also where a level or a filter drops the record.
    """
    summary = logging.getLogger(__name__) if logger is None else logger
    declared: dict[str, Task] = {}
    for task in tasks:
        if task.name in declared:
            raise ValueError(f"task {task.name!r} is declared twice")
        declared[task.name] = task
    sorter: graphlib.TopologicalSorter[str] = graphlib.TopologicalSorter()
    for task in tasks:
        unknown = [read for read in task.reads if read not in declared]
        if unknown:
            raise ValueError(f"task {task.name!r} reads {unknown[0]!r}, which no task of the graph is")
        sorter.add(task.name, *task.reads)
    try:
        order = tuple(sorter.static_order())
    except graphlib.CycleError as exc:
        raise ValueError(f"the tasks read each other in a cycle: {' -> '.join(exc.args[1])}") from exc
    position = {name: index for index, name in enumerate(order)}
    outcomes: dict[str, Outcome] = {}
    targets: dict[str, Path] = {}
    failing: dict[str, tuple[str, ...]] = {}  # a failed or blocked task: the failed tasks it stands for, in run order
    lines: list[str] = []
    first: Exception | None = None
    error: GraphError | None = None
    try:
        for name in order:
            task = declared[name]
            reached = {failed for read in task.reads for failed in failing.get(read, ())}
            if reached:
                failing[name] = tuple(sorted(reached, key=position.__getitem__))
                outcomes[name] = Outcome(Status.BLOCKED, None, None)
                summary.info("%s blocked by %s", name, ", ".join(failing[name]))
                continue
            given = {read: targets[read] for read in task.reads}
            try:
                manifest = task.run(given)
                status = Status.BUILT if manifest.built else Status.REUSED
                fields = (manifest.wall_s, manifest.rows_in, manifest.rows_out, manifest.output)
                targets[name] = Path(manifest.output)
            except Exception as exc:  # carried, so the tasks not reading it still run; raised after the last of them
                line = f"{name}: {describe_error(exc)}"
                summary.error("%s", line, exc_info=exc)
                lines.append(line)
                first = exc if first is None else first
                failing[name] = (name,)
                outcomes[name] = Outcome(Status.FAILED, None, exc)
                continue
            outcomes[name] = Outcome(status, manifest, None)
            summary.info(TASK_SUMMARY_FORMAT, name, status, *fields)
        if lines:
            blocked = [name for name, outcome in outcomes.items() if outcome.status is Status.BLOCKED]
            message = "; ".join(lines) if not blocked else f"{'; '.join(lines)}; blocked: {', '.join(blocked)}"
            error = GraphError(message, outcomes)
    except BaseException as propagating:  # carried failures noted by their logged lines: none logged again, no rerun
        for line in lines:
            propagating.add_note(line)
        raise
    if error is not None:
        raise error from first
    return outcomes
