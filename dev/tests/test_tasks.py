"""Luigi wiring (criteria 1 and 7): the DAG, the instance cache, content-addressed keys, reruns, `--force`, and the
parameter that carries a section."""

import math
import os
import shutil
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated

import luigi
import numpy as np
import numpy.lib.format
import pytest
from helpers import LoadExample, ReadAll, one_second_later, task_keys
from pydantic import Strict

import pipeline
from dare.errors import ReaderError
from dare.inputs import AccessMode, Resource
from dare.keys import preprocessing_key
from dare.provenance import read_manifest
from dare.schema import Column, DatasetSection, Dtype, Frozen, PreprocessingSection, RangeRule, Role, Workflow
from dare.storage import open_intermediate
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
    keys = [task_keys(workflow)]
    stat = source.stat()
    one_second_later(source)
    keys.append(task_keys(workflow))
    with source.open("ab") as file:
        file.write(b"\0")
    os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    keys.append(task_keys(workflow))
    assert len({reading for reading, _ in keys}) == 3
    assert len({preprocessing for _, preprocessing in keys}) == 3


def test_an_edit_keeping_size_and_modification_time_reuses_the_output(
    load_example: LoadExample, read_all: ReadAll, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The key fingerprints each input's path, size and modification time, not its bytes (B-4): row 0 of a copied NPY
    input rewritten in place, its modification time restored, keeps the key; the rerun skips both tasks, and the stored
    value stays the old one."""
    source = tmp_path / "sensors_npy"
    shutil.copytree("data/example/sensors_npy", source)
    out = tmp_path / "out"
    sets = [f"dataset.source={source.as_posix()}", f"outputs.root={out.as_posix()}"]
    workflow = load_example("npy", *sets)
    configs = Path("configs").resolve()
    args = ["--config", str(configs / "workflow.yaml"), "--overlay", str(configs / "formats" / "npy.yaml")]
    args += [argument for item in sets for argument in ("--set", item)]
    assert pipeline.main(args) == 0
    reading_key, _ = task_keys(workflow)
    temperature = source / "temperature.npy"
    stat = temperature.stat()
    with temperature.open("r+b") as file:
        numpy.lib.format.read_magic(file)
        _, _, dtype = numpy.lib.format.read_array_header_1_0(file)
        first = np.frombuffer(file.read(dtype.itemsize), dtype)[0]
        file.seek(-dtype.itemsize, os.SEEK_CUR)
        file.write(np.array([first + 1], dtype).tobytes())
    os.utime(temperature, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert task_keys(workflow)[0] == reading_key
    caplog.clear()
    assert pipeline.main(args) == 0
    lines = [record.getMessage() for record in caplog.records if record.name == "pipeline"]
    assert [" ".join(line.split()[:2]) for line in lines] == ["Reading skipped:", "Preprocessing skipped:"]
    stored = read_all(open_intermediate(out / "reading" / reading_key, workflow.dataset.columns, 100))
    assert stored["temperature"][0] == first
    assert np.load(temperature)[0] == first + 1


def test_rebuild_in_process_after_the_input_changes_uses_a_new_key(workflow: Workflow) -> None:
    """Luigi caches task instances per process; `root_task` clears that cache, so the second build recomputes the
    input fingerprint instead of reusing the key memoized by the first build's instance."""
    reading_dir, _ = build(workflow)
    one_second_later(Path(workflow.dataset.source))
    new_reading, _ = build(workflow)
    assert new_reading != reading_dir
    assert read_manifest(new_reading).key == new_reading.name


def test_reading_checks_the_inputs_against_the_fingerprint_its_key_hashed(workflow: Workflow) -> None:
    reading = root_task(workflow).requires()
    target = Path(reading.output().path)  # the key, and with it the fingerprint, is taken here
    one_second_later(Path(workflow.dataset.source))
    with pytest.raises(ReaderError, match="the input changed during the run"):
        reading.run()
    assert not target.exists()


def test_the_preprocessing_target_derives_from_the_reading_key(workflow: Workflow) -> None:
    """The input changes before and after Reading takes its key, so a Preprocessing key hashing a stat pass of its
    own, taken earlier or later, differs from the one derived from Reading's."""
    root = root_task(workflow)
    source = Path(workflow.dataset.source)
    one_second_later(source)
    reading = Path(root.requires().output().path)
    one_second_later(source)
    assert Path(root.output().path).name == preprocessing_key(reading.name, workflow.preprocessing)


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


class Survey(Resource):
    """A resource whose own settings are strictly typed, each a string, a number or a list in JSON."""

    day: Annotated[date, Strict()]
    at: Annotated[datetime, Strict()]
    hour: Annotated[time, Strict()]
    step: Annotated[timedelta, Strict()]
    bounds: Annotated[tuple[int, ...], Strict()]
    tags: Annotated[frozenset[str], Strict()]
    digest: Annotated[bytes, Strict()]
    level: Annotated[Decimal, Strict()]


class Surveyed(Frozen):
    survey: Survey


def test_section_parameter_round_trips_a_resource_with_strict_settings() -> None:
    survey = Survey(
        reader="npy",
        source="up1/survey",
        columns=(Column(name="day", dtype=Dtype.INT64, role=Role.TIME),),
        access=AccessMode.LOOKUP,
        day=date(2026, 1, 2),
        at=datetime(2026, 1, 2, 3, 4, tzinfo=UTC),
        hour=time(3, 4),
        step=timedelta(minutes=5),
        bounds=(1, 2),
        tags=frozenset({"coast"}),
        digest=b"ab",
        level=Decimal("1.50"),
    )
    parameter = SectionParameter(model=Surveyed)
    assert parameter.parse(parameter.serialize(Surveyed(survey=survey))) == Surveyed(survey=survey)


def test_equality_agrees_with_the_hash() -> None:
    first = RangeRule(column="level", min=1, max=5)
    again = RangeRule.model_validate({"column": "level", "min": 1, "max": 5})
    assert first == again
    assert hash(first) == hash(again)
    as_float = RangeRule(column="level", min=1.0, max=5)
    assert first.content_hash != as_float.content_hash
    assert first != as_float
