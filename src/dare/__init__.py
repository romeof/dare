"""DARE: Data Analysis Reference Environment.

The public API: every name a project needs to load its own configuration, define and register its readers and rule
families, run a task of its own through `produce` (one dataset) or `run_task` (named resources and rules), name a
task's target before it runs through `task_target`, run its graph of tasks through `run_graph`, build its entry point
and its logging from the modules `cli` and `logconfig`, and run dare's workflow through `run_workflow`; a project
imports nothing else. Importing it loads no format library and no workflow engine: `Consumer`, `FailureConsumer`,
`PartitionConsumer`, `ResourceConsumer`, `produce`, `run_task`, `task_target` and `run_workflow` live in modules that
do, and are imported on their first use.
"""

import importlib
from typing import TYPE_CHECKING, Any

from dare import cli, logconfig
from dare.config import load_config, load_workflow
from dare.constants import FLAT_PARTITION, RESOURCE_ACCESS, RESOURCE_CONVERTED, RESOURCE_INPUTS, RESOURCE_WIDENED
from dare.contract import Batch, Partition, datetime_counts, datetimes, strings
from dare.errors import (
    ConfigError,
    ContractError,
    DareError,
    GraphError,
    Location,
    ProvenanceError,
    ReaderError,
    RuleError,
    StreamError,
    TargetError,
)
from dare.graph import Outcome, Status, Task, run_graph
from dare.inputs import AccessMode, Resource, Resources
from dare.keys import target_dir
from dare.provenance import Manifest, read_manifest
from dare.readers.base import (
    MemoryMapOptions,
    NoOptions,
    PartitionedReader,
    Reader,
    Scalar,
    SingleFileReader,
    common_length,
    natural_key,
    require_columns,
)
from dare.readers.registry import build_reader, register_reader
from dare.rules import Mask, RuleFamily, Tally, register_rule_family, rule_id
from dare.schema import (
    Column,
    ColumnRule,
    DatasetSection,
    Dtype,
    Frozen,
    LogFormat,
    LoggingSection,
    LogLevel,
    MissingAction,
    MissingRule,
    OrderingRule,
    OutputsSection,
    PreprocessingSection,
    RangeRule,
    Role,
    Rule,
    StreamSection,
    Violation,
    Workflow,
)

if TYPE_CHECKING:
    from dare.stages import (
        Consumer,
        FailureConsumer,
        PartitionConsumer,
        ResourceConsumer,
        produce,
        run_task,
        task_target,
    )
    from dare.tasks import run_workflow

__all__ = [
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

_LAZY = {  # imported on first use: these modules load a format library or the workflow engine
    "Consumer": "dare.stages",
    "FailureConsumer": "dare.stages",
    "PartitionConsumer": "dare.stages",
    "ResourceConsumer": "dare.stages",
    "produce": "dare.stages",
    "run_task": "dare.stages",
    "task_target": "dare.stages",
    "run_workflow": "dare.tasks",
}


def __getattr__(name: str) -> Any:
    """A lazily imported public name, resolved from its module on first use (PEP 562)."""
    module = _LAZY.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return getattr(importlib.import_module(module), name)


def __dir__() -> list[str]:
    """The public names, so `dir` and completion list the lazily imported ones too (PEP 562)."""
    return sorted(__all__)
