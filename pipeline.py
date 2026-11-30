"""Run a workflow: the Reading and Preprocessing tasks as a Luigi DAG with content-addressed outputs.

    python pipeline.py --config configs/workflow.yaml --overlay configs/formats/<format>.yaml [--set k=v] [--force]

A task whose output already exists for the same inputs and settings is skipped; `--force` removes the outputs of the
whole requested DAG first. The run ends with one summary line per task and exit code 0 only when every task succeeded.
"""

import argparse
import logging
import sys
from collections.abc import Sequence
from pathlib import Path

import luigi
import luigi.configuration
import luigi.task
from luigi.execution_summary import LuigiStatusCode

from dare import atomic, cli, tasks
from dare.provenance import read_manifest

logger = logging.getLogger(Path(__file__).stem)

# A run whose failed tasks all succeeded in a retry (a luigi.cfg may enable retries) succeeded too.
SUCCEEDED = (LuigiStatusCode.SUCCESS, LuigiStatusCode.SUCCESS_WITH_RETRY)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the Reading and Preprocessing tasks of a workflow.")
    cli.add_arguments(parser)
    parser.add_argument("--force", action="store_true", help="recompute every task: remove their outputs first")
    args = parser.parse_args(argv)
    with cli.exit_on_error():
        workflow = cli.start(args)
        luigi.configuration.get_config().set("core", "no_configure_logging", "true")  # records reach DARE's handler
        root = tasks.root_task(workflow)
        order = _upstream_first(root)
        complete_before = _prepare(order, args.force)
        result = luigi.build([root], local_scheduler=True, detailed_summary=True)
        _summarize(order, complete_before)
        return 0 if result.status in SUCCEEDED else 1


def _upstream_first(root: luigi.Task) -> list[luigi.Task]:
    """Every task of the DAG, each after the tasks it requires."""
    order: list[luigi.Task] = []

    def visit(task: luigi.Task) -> None:
        if task in order:
            return
        for upstream in luigi.task.flatten(task.requires()):
            visit(upstream)
        order.append(task)

    visit(root)
    return order


def _prepare(order: list[luigi.Task], force: bool) -> dict[luigi.Task, bool]:
    """Compute every target, so a missing source fails here as one located error, before Luigi checks completeness;
    with `force`, remove the existing targets, downstream first. Return each task's completeness before the build."""
    targets = {task: Path(task.output().path) for task in order}
    if force:
        for task in reversed(order):
            if targets[task].exists():
                atomic.remove_directory(targets[task])
    return {task: task.complete() for task in order}


def _summarize(order: list[luigi.Task], complete_before: dict[luigi.Task, bool]) -> None:
    """One line per task: skipped (complete before the build), ran (complete only after it) or incomplete."""
    for task in order:
        target = Path(task.output().path)
        if not task.complete():
            logger.info("%s incomplete: no output at %s", task.task_family, target)
            continue
        manifest = read_manifest(target)
        status = "skipped" if complete_before[task] else "ran"
        logger.info(
            "%s %s: %.3f s, %d -> %d rows, %s",
            task.task_family,
            status,
            manifest.wall_s,
            manifest.rows_in,
            manifest.rows_out,
            manifest.output,
        )


if __name__ == "__main__":
    sys.exit(main())
