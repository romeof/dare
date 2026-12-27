"""The public API: `dare.__all__` is the published list, `dir(dare)` gives the same and every name in it resolves; the
sample project and its tests import dare through it alone; importing dare loads no format library and no workflow
engine; and `run_workflow` runs a workflow built in code, refusing an unknown reader before any target exists, its
tasks ordered upstream first."""

import ast
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from stations import COLUMNS, write_source

import dare
from dare import tasks
from dare.constants import TASK_PREPROCESSING, TASK_READING
from dare.schema import DatasetSection, OutputsSection, PreprocessingSection, StreamSection, Workflow

PUBLIC = [
    "AccessMode",
    "Batch",
    "Column",
    "ColumnRule",
    "ConfigError",
    "Consumer",
    "ContractError",
    "DareError",
    "DatasetSection",
    "Dtype",
    "FLAT_PARTITION",
    "FailureConsumer",
    "Frozen",
    "GraphError",
    "Location",
    "LogFormat",
    "LogLevel",
    "LoggingSection",
    "Manifest",
    "Mask",
    "MemoryMapOptions",
    "MissingAction",
    "MissingRule",
    "NoOptions",
    "OrderingRule",
    "Outcome",
    "OutputsSection",
    "Partition",
    "PartitionConsumer",
    "PartitionedReader",
    "PreprocessingSection",
    "ProvenanceError",
    "RESOURCE_ACCESS",
    "RESOURCE_CONVERTED",
    "RESOURCE_INPUTS",
    "RESOURCE_WIDENED",
    "RangeRule",
    "Reader",
    "ReaderError",
    "Resource",
    "ResourceConsumer",
    "Resources",
    "Role",
    "Rule",
    "RuleError",
    "RuleFamily",
    "Scalar",
    "SingleFileReader",
    "Status",
    "StreamError",
    "StreamSection",
    "Tally",
    "TargetError",
    "Task",
    "Violation",
    "Workflow",
    "build_reader",
    "cli",
    "common_length",
    "datetime_counts",
    "datetimes",
    "load_config",
    "load_workflow",
    "logconfig",
    "natural_key",
    "produce",
    "read_manifest",
    "register_reader",
    "register_rule_family",
    "require_columns",
    "rule_id",
    "run_graph",
    "run_task",
    "run_workflow",
    "strings",
    "target_dir",
    "task_target",
]
PROJECT_MODULES = (  # the samples and their tests
    "stations.py",
    "test_project.py",
    "basins.py",
    "test_resources.py",
    "orchards.py",
    "test_protocol.py",
)
CHILD_TIMEOUT_S = 60  # the bound on the child interpreter that imports dare


def workflow(source: Path, out: Path, reader: str = "stations") -> Workflow:
    """dare's workflow built in code over a stations source."""
    return Workflow(
        dataset=DatasetSection(reader=reader, source=str(source), columns=COLUMNS),
        reading=StreamSection(batch_rows=4, prefetch_batches=0),
        preprocessing=PreprocessingSection(batch_rows=4, prefetch_batches=2),
        outputs=OutputsSection(root=str(out)),
    )


def test_the_public_names_are_the_published_list() -> None:
    assert dare.__all__ == PUBLIC
    assert dir(dare) == PUBLIC  # the names imported on first use included


def test_every_public_name_resolves() -> None:
    for name in PUBLIC:
        getattr(dare, name)
    with pytest.raises(AttributeError, match="module 'dare' has no attribute 'absent'"):
        _ = dare.absent


@pytest.mark.parametrize("module", PROJECT_MODULES)
def test_the_project_imports_dare_through_its_public_api(module: str) -> None:
    imported: list[str] = []
    tree = ast.parse((Path(__file__).parent / module).read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            assert not [alias.name for alias in node.names if alias.name.split(".")[0] == "dare"], module
        elif isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "dare":
            assert (node.module, node.level) == ("dare", 0), module
            imported.extend(alias.name for alias in node.names)
    assert imported
    assert set(imported) <= set(PUBLIC)


def test_importing_dare_loads_no_format_library_and_no_workflow_engine() -> None:
    """In a fresh interpreter: the names whose modules load one are imported on first use."""
    code = "import sys; import dare; print(sorted({'h5py', 'uproot', 'pyarrow', 'luigi'} & sys.modules.keys()))"
    child = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=CHILD_TIMEOUT_S, check=True
    )
    assert child.stdout.strip() == "[]"


def test_run_workflow_runs_a_workflow_built_in_code(tmp_path: Path) -> None:
    out = tmp_path / "out"
    assert dare.run_workflow(workflow(write_source(tmp_path / "source", {"s1": 5, "s2": 3, "s10": 6}), out)) == 0
    for task in (TASK_READING, TASK_PREPROCESSING):
        (target,) = (out / task).iterdir()
        manifest = dare.read_manifest(target)
        assert (manifest.task, manifest.key) == (task, target.name)
        assert manifest.partitions == ["s1", "s2", "s10"]
        assert manifest.rows_out == 14


def test_run_workflow_refuses_an_unknown_reader_before_any_target(tmp_path: Path) -> None:
    out = tmp_path / "out"
    with pytest.raises(dare.ConfigError, match=r"^dataset\.reader: unknown reader 'absent'; registered readers: "):
        dare.run_workflow(workflow(tmp_path, out, reader="absent"))
    assert not out.exists()


class Node:
    """A task of a DAG, as the runner walks it: the tasks it requires."""

    def __init__(self, *upstream: "Node") -> None:
        self.upstream = list(upstream)

    def requires(self) -> list["Node"]:
        return self.upstream


def test_the_runner_orders_a_shared_upstream_once() -> None:
    shared = Node()
    middle = Node(shared)
    root: Any = Node(middle, shared)
    assert tasks._upstream_first(root) == [shared, middle, root]
