"""Luigi wiring: the two tasks, the parameter carrying a typed section, and the one constructor of the requested DAG.

The only module of the package that imports luigi; the task logic lives in `stages`. A task's target is a directory
named by its content key, so Luigi skips a task whose inputs and settings produced an output before.
"""

from functools import cached_property
from pathlib import Path
from typing import Any

import luigi
import luigi.task_register

from dare.constants import TASK_PREPROCESSING, TASK_READING
from dare.keys import preprocessing_key, reading_key, target_dir
from dare.schema import DatasetSection, Frozen, PreprocessingSection, StreamSection, Workflow
from dare.stages import run_preprocessing, run_reading


def root_task(workflow: Workflow) -> "Preprocessing":
    """The requested DAG's root, built from fresh task instances.

    Luigi caches task instances per parameter values for the whole process; clearing the cache first means a process
    that builds twice recomputes the input fingerprint instead of reusing a key memoized against an older input.
    """
    luigi.task_register.Register.clear_instance_cache()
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


class Reading(luigi.Task):
    """Store the input, read through its registered reader, as the intermediate."""

    dataset = SectionParameter(model=DatasetSection)
    reading = SectionParameter(model=StreamSection)
    output_root = luigi.Parameter()

    @cached_property
    def key(self) -> str:
        return reading_key(self.dataset, self.reading)

    def output(self) -> luigi.LocalTarget:
        return luigi.LocalTarget(str(target_dir(Path(self.output_root), TASK_READING, self.key)))

    def run(self) -> None:
        run_reading(self.dataset, self.reading, Path(self.output().path))


class Preprocessing(luigi.Task):
    """Clean Reading's output with the configured rules."""

    dataset = SectionParameter(model=DatasetSection)
    reading = SectionParameter(model=StreamSection)
    preprocessing = SectionParameter(model=PreprocessingSection)
    output_root = luigi.Parameter()

    def requires(self) -> Reading:
        return Reading(dataset=self.dataset, reading=self.reading, output_root=self.output_root)

    @cached_property
    def key(self) -> str:
        return preprocessing_key(self.requires().key, self.preprocessing)

    def output(self) -> luigi.LocalTarget:
        return luigi.LocalTarget(str(target_dir(Path(self.output_root), TASK_PREPROCESSING, self.key)))

    def run(self) -> None:
        reading_dir = Path(self.requires().output().path)
        run_preprocessing(reading_dir, self.dataset.columns, self.preprocessing, Path(self.output().path))
