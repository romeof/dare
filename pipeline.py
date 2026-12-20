"""Run a workflow from the command line: the Reading and Preprocessing tasks as a Luigi DAG with content-addressed
outputs, through `dare.tasks.run_workflow`.

    python pipeline.py --config configs/workflow.yaml --overlay configs/formats/<format>.yaml [--set k=v] [--force]

A task whose output already exists for the same inputs and settings is skipped; `--force` removes the outputs of the
whole requested DAG first. The run ends with one summary line per task: ran, skipped, invalid or incomplete; exit code 0
only when every task succeeded and no target is invalid; a task Luigi runs in a child process (a luigi.cfg with several
workers, a worker timeout or forced multiprocessing) is reported as published by another process.
"""

import argparse
import logging
import sys
from collections.abc import Sequence
from pathlib import Path

from dare import cli, tasks

logger = logging.getLogger(Path(__file__).stem)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the Reading and Preprocessing tasks of a workflow.")
    cli.add_arguments(parser)
    parser.add_argument("--force", action="store_true", help="recompute every task: remove their outputs first")
    args = parser.parse_args(argv)
    with cli.exit_on_error():
        workflow = cli.start(args)
        return tasks.run_workflow(workflow, args.force, logger)


if __name__ == "__main__":
    sys.exit(main())
