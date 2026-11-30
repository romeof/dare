"""Boundaries (criteria 1 and 14): outside the reader layer the workflow names no reader and no format library, except
the one module that stores the intermediate; only the task module imports luigi."""

import ast
import re
from pathlib import Path

from helpers import REPO_ROOT

from dare import storage
from dare.readers import REGISTRY

ALLOWED = Path("src/dare/storage.py")  # the one module allowed to name the intermediate's format
FORMAT_WORDS = re.compile(
    r"(?<![A-Za-z0-9_])(h5py|uproot|awkward|pyarrow|arrow|hdf5|h5|parquet|feather|ipc|csv|jsonl|npy|npz|ttree)"
    r"(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
FORMAT_CALLS = re.compile(r"np\.load|numpy\.lib\.format")


def workflow_files() -> list[Path]:
    """`pipeline.py` and every module of the package outside the reader layer, relative to the repository root."""
    package = REPO_ROOT / "src" / "dare"
    modules = [path for path in sorted(package.rglob("*.py")) if "readers" not in path.relative_to(package).parts]
    return [Path("pipeline.py"), *(path.relative_to(REPO_ROOT) for path in modules)]


def hits(path: Path) -> list[str]:
    lines = (REPO_ROOT / path).read_text(encoding="utf-8").splitlines()
    return [line for line in lines if FORMAT_WORDS.search(line) or FORMAT_CALLS.search(line)]


def test_scanned_files_are_the_workflow_files() -> None:
    files = set(workflow_files())
    known = {"pipeline.py", "src/dare/storage.py", "src/dare/tasks.py", "src/dare/schema.py", "src/dare/stages.py"}
    assert {Path(name) for name in known} <= files
    assert not any("readers" in path.parts for path in files)


def test_no_string_literal_names_a_registered_reader() -> None:
    assert len(REGISTRY) >= 7
    for path in workflow_files():
        if path == ALLOWED:
            continue
        tree = ast.parse((REPO_ROOT / path).read_text(encoding="utf-8"))
        constants = [node.value for node in ast.walk(tree) if isinstance(node, ast.Constant)]
        literals = {value for value in constants if isinstance(value, str)}
        assert not literals & set(REGISTRY), path


def test_format_words_and_calls_appear_only_in_the_intermediate_module() -> None:
    found = {path: hits(path) for path in workflow_files()}
    assert {path for path, lines in found.items() if lines} == {ALLOWED}


def test_the_intermediate_reader_is_registered() -> None:
    assert storage.INTERMEDIATE_READER in REGISTRY


def test_only_the_task_module_imports_luigi() -> None:
    importers = set()
    for path in sorted((REPO_ROOT / "src" / "dare").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = [alias.name for alias in node.names] if isinstance(node, ast.Import) else []
            if isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            if any(name == "luigi" or name.startswith("luigi.") for name in names):
                importers.add(path.relative_to(REPO_ROOT).as_posix())
    assert importers == {"src/dare/tasks.py"}
