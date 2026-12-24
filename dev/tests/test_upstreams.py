"""Several upstream targets, `run_task`'s mapping form: the key over each named upstream's key beside the fingerprint of
the other resources' files, pinned; the mapping checked before any source is resolved; each named resource read from
inside its own target; and a mixed link, the manifest listing every file and the build checking the fingerprinted
ones."""

import re
from pathlib import Path

import pytest
from helpers import one_second_later
from orchards import (
    HARVEST,
    HARVEST_COLUMNS,
    READER,
    SUFFIX,
    YIELD_COLUMNS,
    YIELDS,
    HarvestConsumer,
    YieldsConsumer,
    run_harvest,
    run_yields,
)
from test_keys import STREAM
from test_project import published
from test_protocol import LABELS, Collector, Sources, orchards_root, write_sources

from dare import AccessMode, Batch, Column, Dtype, ReaderError, Resource, Role, run_task
from dare.keys import InputStat, Links, bundle_key

COLUMNS = (Column(name="day", dtype=Dtype.INT64, role=Role.TIME),)
BUNDLE = {
    "readings": Resource(reader="npy", source="up1/readings", columns=COLUMNS, access=AccessMode.STREAM),
    "gauges": Resource(reader="npy", source="up2/gauges", columns=COLUMNS, access=AccessMode.LOOKUP),
}
U, G = "0123456789abcdef", "fedcba9876543210"  # two upstream keys
TASK = "joined"


class Toucher(Collector):
    """A consumer moving `path`'s modification time at its first batch, while the stream still reads."""

    def __init__(self, path: Path) -> None:
        super().__init__()
        self._path = path

    def consume(self, directory: Path, batch: Batch) -> None:
        if not self.batches:
            one_second_later(self._path)
        super().consume(directory, batch)


@pytest.fixture
def sources(tmp_path: Path) -> Sources:
    return write_sources(tmp_path)


def mixed(harvested: Path, sources: Sources) -> dict[str, Resource]:
    """A bundle streaming the harvest's target, `harvested`, and looking up the yields' source, which is no target."""
    return {
        HARVEST: Resource(reader=READER, source=str(harvested), columns=HARVEST_COLUMNS, access=AccessMode.STREAM),
        YIELDS: Resource(reader=READER, source=str(sources.yields), columns=YIELD_COLUMNS, access=AccessMode.LOOKUP),
    }


def test_the_key_of_each_link_form_is_pinned() -> None:
    fingerprint = (InputStat("/synthetic/a.npy", 1, 1),)
    reversed_bundle = dict(reversed(BUNDLE.items()))
    assert bundle_key(BUNDLE, STREAM, U, {}) == "9bd8ec53e59d9e3f"  # one upstream, the `Path` form: the base's key
    assert bundle_key(BUNDLE, STREAM, Links(fingerprint, {"readings": U}), {}) == "90220ca01fb9fbb7"
    assert bundle_key(BUNDLE, STREAM, Links((), {"gauges": G, "readings": U}), {}) == "abd1ef7f74f02175"
    assert bundle_key(reversed_bundle, STREAM, Links((), {"readings": U, "gauges": G}), {}) == "abd1ef7f74f02175"
    assert (
        bundle_key(BUNDLE, STREAM, Links((), {"gauges": "fedcba9876543211", "readings": U}), {}) == "1741c6af73af5a9b"
    )


@pytest.mark.parametrize(
    ("upstream", "message"),
    [
        ({}, "an upstream mapping names at least one resource; a task without upstream passes None"),
        (
            {"absent": Path("absent")},
            "the upstream mapping names ['absent'], which the bundle lacks; its resources: harvest",
        ),
    ],
)
def test_an_upstream_mapping_is_checked_before_any_source_is_resolved(
    tmp_path: Path, upstream: dict[str, Path], message: str
) -> None:
    absent = Resource(reader=READER, source=str(tmp_path / "absent"), columns=HARVEST_COLUMNS, access=AccessMode.STREAM)
    with pytest.raises(ValueError) as caught:
        run_task(
            task=TASK,
            root=tmp_path / "out",
            inputs={HARVEST: absent},
            stream=STREAM,
            sections={},
            consumer=Collector(),
            upstream=upstream,
        )
    assert str(caught.value) == message


def test_each_named_resource_is_read_from_inside_its_own_target(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    targets = {
        HARVEST: Path(run_harvest(root, HarvestConsumer(root.weights)).output),
        YIELDS: Path(run_yields(root, YieldsConsumer(root.yields, root.stream.batch_rows)).output),
    }
    crossed = {  # each resource inside a named target, but the other's
        HARVEST: Resource(reader=READER, source=str(targets[YIELDS]), columns=YIELD_COLUMNS, access=AccessMode.STREAM),
        YIELDS: Resource(
            reader=READER, source=str(targets[HARVEST]), columns=HARVEST_COLUMNS, access=AccessMode.LOOKUP
        ),
    }
    with pytest.raises(ValueError, match=f"lies outside the upstream target {re.escape(str(targets[HARVEST]))}"):
        run_task(
            task=TASK, root=out, inputs=crossed, stream=root.stream, sections={}, consumer=Collector(), upstream=targets
        )


def test_a_mixed_link_lists_every_file_in_the_manifest(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    harvested = Path(run_harvest(root, HarvestConsumer(root.weights)).output)
    manifest = run_task(
        task=TASK,
        root=out,
        inputs=mixed(harvested, sources),
        stream=root.stream,
        sections={},
        consumer=Collector(),
        upstream={HARVEST: harvested},
    )
    assert manifest.upstream_keys == {HARVEST: harvested.name}
    assert manifest.upstream_key is None
    files = [harvested / f"{label}{SUFFIX}" for label in LABELS] + [
        sources.yields / f"{label}{SUFFIX}" for label in LABELS
    ]
    assert [entry["path"] for entry in manifest.inputs] == [str(path.resolve()) for path in files]


def test_a_fingerprinted_file_changed_during_the_stream_fails_the_build(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    harvested = Path(run_harvest(root, HarvestConsumer(root.weights)).output)
    touched = sources.yields / f"o2{SUFFIX}"
    with pytest.raises(ReaderError, match="the input changed during the run") as caught:
        run_task(
            task=TASK,
            root=out,
            inputs=mixed(harvested, sources),
            stream=root.stream,
            sections={},
            consumer=Toucher(touched),
            upstream={HARVEST: harvested},
        )
    assert caught.value.location.source == str(touched.resolve())
    assert published(out, TASK) == []
