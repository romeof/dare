"""Luigi wiring: the runner of a workflow, the two tasks, the parameter carrying a typed section, and the one
constructor of the requested DAG.

The only module of the package that imports luigi; the task logic lives in `stages`. A task's target is a directory
named by its content key, so Luigi skips a task whose inputs and settings produced an output before. `run_workflow`
runs a validated workflow, loaded from files or built in code; `pipeline.py` is its command line.
"""

import logging
from functools import cached_property
from pathlib import Path
from typing import Any

import luigi
import luigi.configuration
import luigi.task
import luigi.task_register
from luigi.execution_summary import LuigiStatusCode

from dare import atomic
from dare.constants import TASK_PREPROCESSING, TASK_READING, TASK_SUMMARY_FORMAT
from dare.keys import InputStat, input_fingerprint, preprocessing_key, reading_key, target_dir
from dare.provenance import Manifest, manifest_path, reused_manifest
from dare.readers import build_reader
from dare.schema import DatasetSection, Frozen, PreprocessingSection, StreamSection, Workflow
from dare.stages import run_preprocessing, run_reading

# A run whose failed tasks all succeeded in a retry (a luigi.cfg may enable retries) succeeded too.
SUCCEEDED = (LuigiStatusCode.SUCCESS, LuigiStatusCode.SUCCESS_WITH_RETRY)

# The manifest each task wrote in this process since the last `root_task`, by task id: Luigi may run a copy of the
# instance the run summary holds (under `[core] parallel_scheduling` it schedules the unpickled copies its completeness
# checks return), and a copy keeps its task id.
_WRITTEN: dict[str, Manifest] = {}


def run_workflow(workflow: Workflow, force: bool = False, logger: logging.Logger | None = None) -> int:
    """Run the workflow's Reading and Preprocessing tasks as a Luigi DAG; return 0 when every task succeeded and no
    target is invalid, else 1.

    The dataset's reader is built first, so an unknown reader, a bad option or a bad contract of a workflow built in
    code fails as a `ConfigError` before any task exists. A task whose target exists for the same inputs and settings
    is skipped; `force` removes the targets of the whole requested DAG first. The run ends with one summary line per
    task on `logger` (this module's by default): ran, skipped, invalid or incomplete; a task Luigi runs in a child
    process (a luigi.cfg with several workers, a worker timeout or forced multiprocessing) is reported as published by
    another process.
    """
    build_reader(workflow.dataset, workflow.reading.batch_rows)
    summary = logging.getLogger(__name__) if logger is None else logger
    luigi.configuration.get_config().set("core", "no_configure_logging", "true")  # records reach the caller's handlers
    root = root_task(workflow)
    order = _upstream_first(root)
    complete_before = _prepare(order, force)
    result = luigi.build([root], local_scheduler=True, detailed_summary=True)
    valid = _summarize(order, complete_before, summary)
    return 0 if result.status in SUCCEEDED and valid else 1


def root_task(workflow: Workflow) -> "Preprocessing":
    """The requested DAG's root, built from fresh task instances, with no manifest recorded yet.

    Luigi caches task instances per parameter values for the whole process; clearing the cache first means a process
    that builds twice recomputes the input fingerprint instead of reusing a key memoized against an older input.
    Forgetting the manifests an earlier build wrote means the run summary reports only this build's work.
    """
    luigi.task_register.Register.clear_instance_cache()
    _WRITTEN.clear()
    return Preprocessing(
        dataset=workflow.dataset,
        reading=workflow.reading,
        preprocessing=workflow.preprocessing,
        output_root=workflow.outputs.root,
    )


class SectionParameter[M: Frozen](luigi.Parameter[M]):
    """A Luigi parameter holding a configuration section, serialized as its JSON: `parse(serialize(x)) == x`."""

    def __init__(self, model: type[M], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._model = model

    def parse(self, x: str) -> M:
        return self._model.model_validate_json(x)

    def serialize(self, x: M) -> str:
        return x.model_dump_json()


class DareTask(luigi.Task):
    """Base of the two tasks: the outputs root they share, and the manifest this process wrote."""

    output_root = luigi.Parameter()

    @property
    def manifest(self) -> Manifest | None:
        """The manifest this process wrote for this task since the last `root_task`, or None; the run summary reports
        *ran* from it. Kept by task id, so it is the same for every copy of the instance; a task Luigi runs in a child
        process (several workers, `[worker] timeout`, `[worker] force_multiprocessing`) records it in that process
        only."""
        return _WRITTEN.get(self.task_id)


class Reading(DareTask):
    """Store the input, read through its registered reader, as the intermediate."""

    dataset = SectionParameter(model=DatasetSection)
    reading = SectionParameter(model=StreamSection)

    @cached_property
    def fingerprint(self) -> tuple[InputStat, ...]:
        """The input fingerprint, taken once: the key hashes it, and the build checks the inputs against it."""
        return input_fingerprint(self.dataset, self.reading)

    @cached_property
    def key(self) -> str:
        return reading_key(self.dataset, self.reading, self.fingerprint)

    def output(self) -> luigi.LocalTarget:
        return luigi.LocalTarget(str(target_dir(Path(self.output_root), TASK_READING, self.key)))

    def run(self) -> None:
        _WRITTEN[self.task_id] = run_reading(self.dataset, self.reading, Path(self.output().path), self.fingerprint)


class Preprocessing(DareTask):
    """Clean Reading's output with the configured rules."""

    dataset = SectionParameter(model=DatasetSection)
    reading = SectionParameter(model=StreamSection)
    preprocessing = SectionParameter(model=PreprocessingSection)

    def requires(self) -> Reading:
        return Reading(dataset=self.dataset, reading=self.reading, output_root=self.output_root)

    @cached_property
    def key(self) -> str:
        return preprocessing_key(self.requires().key, self.preprocessing)

    def output(self) -> luigi.LocalTarget:
        return luigi.LocalTarget(str(target_dir(Path(self.output_root), TASK_PREPROCESSING, self.key)))

    def run(self) -> None:
        reading_dir = Path(self.requires().output().path)
        _WRITTEN[self.task_id] = run_preprocessing(
            reading_dir, self.dataset.columns, self.preprocessing, Path(self.output().path)
        )


def _upstream_first(root: DareTask) -> list[DareTask]:
    """Every task of the DAG, each after the tasks it requires."""
    order: list[DareTask] = []

    def visit(task: DareTask) -> None:
        if task in order:
            return
        for upstream in luigi.task.flatten(task.requires()):
            visit(upstream)
        order.append(task)

    visit(root)
    return order


def _prepare(order: list[DareTask], force: bool) -> dict[DareTask, bool]:
    """Compute every target, so a missing source fails here as one located error, before Luigi checks completeness;
    with `force`, remove the existing targets, downstream first. Return each task's completeness before the build."""
    targets = {task: Path(task.output().path) for task in order}
    if force:
        for task in reversed(order):
            if targets[task].exists():
                atomic.remove_directory(targets[task])
    return {task: task.complete() for task in order}


def _summarize(order: list[DareTask], complete_before: dict[DareTask, bool], logger: logging.Logger) -> bool:
    """One line per task on `logger`, the first status that applies: incomplete (no output); ran (this process
    published the output: `DareTask.manifest`, kept by task id); invalid (an output without its manifest, logged at
    ERROR); skipped (complete before the build); incomplete (another process published the output during this run).
    Return whether no target is invalid."""
    valid = True
    for task in order:
        target = Path(task.output().path)
        if not task.complete():
            logger.info("%s incomplete: no output at %s", task.task_family, target)
            continue
        if task.manifest is not None:
            status, manifest = "ran", task.manifest
        elif not manifest_path(target).is_file():
            logger.error("%s invalid: no manifest at %s", task.task_family, manifest_path(target))
            valid = False
            continue
        elif complete_before[task]:
            status, manifest = "skipped", reused_manifest(target)
        else:
            logger.info("%s incomplete: %s was published by another process during this run", task.task_family, target)
            continue
        logger.info(
            TASK_SUMMARY_FORMAT,
            task.task_family,
            status,
            manifest.wall_s,
            manifest.rows_in,
            manifest.rows_out,
            manifest.output,
        )
    return valid
