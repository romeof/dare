"""DARE: Data Analysis Reference Environment.

The public API: every name a project needs to load its own configuration, define and register its readers, run a task
of its own through `produce` and run dare's workflow through `run_workflow`; a project imports nothing else. Importing
it loads no format library and no workflow engine: `Consumer`, `produce` and `run_workflow` live in modules that do,
and are imported on their first use.
"""

import importlib
from typing import TYPE_CHECKING, Any

from dare.config import load_config, load_workflow
from dare.constants import FLAT_PARTITION
from dare.contract import Batch, Partition
from dare.errors import (
    ConfigError,
    ContractError,
    DareError,
    Location,
    ProvenanceError,
    ReaderError,
    StreamError,
    TargetError,
)
from dare.keys import target_dir
from dare.provenance import Manifest, read_manifest
from dare.readers.base import (
    MemoryMapOptions,
    NoOptions,
    PartitionedReader,
    Reader,
    SingleFileReader,
    common_length,
    natural_key,
    require_columns,
)
from dare.readers.registry import build_reader, register_reader
from dare.schema import (
    Column,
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
    StreamSection,
    Workflow,
)

if TYPE_CHECKING:
    from dare.stages import Consumer, produce
    from dare.tasks import run_workflow

__all__ = [
    "Batch",
    "Column",
    "ConfigError",
    "Consumer",
    "ContractError",
    "DareError",
    "DatasetSection",
    "Dtype",
    "FLAT_PARTITION",
    "Frozen",
    "Location",
    "LogFormat",
    "LogLevel",
    "LoggingSection",
    "Manifest",
    "MemoryMapOptions",
    "MissingAction",
    "MissingRule",
    "NoOptions",
    "OrderingRule",
    "OutputsSection",
    "Partition",
    "PartitionedReader",
    "PreprocessingSection",
    "ProvenanceError",
    "RangeRule",
    "Reader",
    "ReaderError",
    "Role",
    "SingleFileReader",
    "StreamError",
    "StreamSection",
    "TargetError",
    "Workflow",
    "build_reader",
    "common_length",
    "load_config",
    "load_workflow",
    "natural_key",
    "produce",
    "read_manifest",
    "register_reader",
    "require_columns",
    "run_workflow",
    "target_dir",
]

_LAZY = {  # imported on first use: these modules load a format library or the workflow engine
    "Consumer": "dare.stages",
    "produce": "dare.stages",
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
