"""Luigi wiring (criteria 1 and 7): the DAG, the instance cache, content-addressed keys, reruns, `--force`, and the
parameter that carries a section."""

import math
import os
import shutil
from pathlib import Path

import luigi
import pytest
from helpers import LoadExample

import pipeline
from dare.keys import preprocessing_key, reading_key
from dare.provenance import read_manifest
from dare.schema import DatasetSection, PreprocessingSection, RangeRule, Workflow
from dare.tasks import Preprocessing, Reading, SectionParameter, root_task


@pytest.fixture
def workflow(load_example: LoadExample, tmp_path: Path) -> Workflow:
    """The example workflow over a private copy of the input, writing under `tmp_path`."""
    source = tmp_path / "input" / "sensors.h5"
    source.parent.mkdir()
    shutil.copy2("data/example/sensors.h5", source)
    return load_example("hdf5", f"dataset.source={source.as_posix()}", f"outputs.root={(tmp_path / 'out').as_posix()}")


def build(workflow: Workflow) -> tuple[Path, Path]:
    root = root_task(workflow)
    assert luigi.build([root], local_scheduler=True)
    return Path(root.requires().output().path), Path(root.output().path)


def started(directory: Path) -> str:
    return read_manifest(directory).started_at


def test_preprocessing_requires_reading(workflow: Workflow) -> None:
    root = root_task(workflow)
    assert isinstance(root, Preprocessing)
    assert isinstance(root.requires(), Reading)


def test_equal_parameters_give_the_same_instance(workflow: Workflow) -> None:
    copy = DatasetSection.model_validate(workflow.dataset.model_dump())
    assert copy is not workflow.dataset
    first = Reading(dataset=workflow.dataset, reading=workflow.reading, output_root=workflow.outputs.root)
    second = Reading(dataset=copy, reading=workflow.reading, output_root=workflow.outputs.root)
    assert first is second


def test_build_then_rerun_runs_nothing(workflow: Workflow) -> None:
    reading_dir, preprocessing_dir = build(workflow)
    stamps = started(reading_dir), started(preprocessing_dir)
    assert build(workflow) == (reading_dir, preprocessing_dir)
    assert (started(reading_dir), started(preprocessing_dir)) == stamps


def test_changed_rule_reruns_only_preprocessing(workflow: Workflow) -> None:
    reading_dir, preprocessing_dir = build(workflow)
    stamp = started(reading_dir)
    rules = (RangeRule(column="temperature", min=-20, max=50), *workflow.preprocessing.range[1:])
    changed = workflow.model_copy(update={"preprocessing": workflow.preprocessing.model_copy(update={"range": rules})})
    new_reading, new_preprocessing = build(changed)
    assert new_reading == reading_dir
    assert started(new_reading) == stamp
    assert new_preprocessing != preprocessing_dir
    assert preprocessing_dir.exists() and new_preprocessing.exists()


def test_force_recomputes_both(workflow: Workflow, tmp_path: Path) -> None:
    reading_dir, preprocessing_dir = build(workflow)
    stamps = started(reading_dir), started(preprocessing_dir)
    configs = Path("configs").resolve()
    args = ["--config", str(configs / "workflow.yaml"), "--overlay", str(configs / "formats" / "hdf5.yaml")]
    sets = ["--set", f"dataset.source={workflow.dataset.source}", "--set", f"outputs.root={workflow.outputs.root}"]
    assert pipeline.main([*args, *sets, "--force"]) == 0
    assert started(reading_dir) != stamps[0]
    assert started(preprocessing_dir) != stamps[1]


def test_input_size_and_mtime_change_both_keys(workflow: Workflow) -> None:
    """A later modification time (one second: file systems store times coarser than 1 ns), then a larger file with
    the original modification time, each give new keys."""
    source = Path(workflow.dataset.source)
    keys = [reading_key(workflow.dataset, workflow.reading)]
    stat = source.stat()
    os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10**9))
    keys.append(reading_key(workflow.dataset, workflow.reading))
    with source.open("ab") as file:
        file.write(b"\0")
    os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    keys.append(reading_key(workflow.dataset, workflow.reading))
    assert len(set(keys)) == 3
    assert len({preprocessing_key(key, workflow.preprocessing) for key in keys}) == 3


def test_rebuild_in_process_after_the_input_changes_uses_a_new_key(workflow: Workflow) -> None:
    """Luigi caches task instances per process; `root_task` clears that cache, so the second build recomputes the
    input fingerprint instead of reusing the key memoized by the first build's instance."""
    reading_dir, _ = build(workflow)
    source = Path(workflow.dataset.source)
    stat = source.stat()
    os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10**9))
    new_reading, _ = build(workflow)
    assert new_reading != reading_dir
    assert read_manifest(new_reading).key == new_reading.name


def test_section_parameter_round_trips_infinite_and_exact_int_bounds() -> None:
    parameter = SectionParameter(model=PreprocessingSection)
    section = PreprocessingSection(
        batch_rows=10,
        prefetch_batches=0,
        range=(
            RangeRule(column="temperature", min=-math.inf, max=math.inf),
            RangeRule(column="level", min=2**53 + 1, max=2**62),
        ),
    )
    parsed = parameter.parse(parameter.serialize(section))
    assert parsed == section
    assert parsed.range[0].max == math.inf
    assert parsed.range[1].min == 2**53 + 1
    assert isinstance(parsed.range[1].min, int)


def test_equality_agrees_with_the_hash() -> None:
    first = RangeRule(column="level", min=1, max=5)
    again = RangeRule.model_validate({"column": "level", "min": 1, "max": 5})
    assert first == again
    assert hash(first) == hash(again)
    as_float = RangeRule(column="level", min=1.0, max=5)
    assert first.content_hash != as_float.content_hash
    assert first != as_float
