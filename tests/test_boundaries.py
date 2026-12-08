"""Boundaries (criteria 1 and 14): outside the reader layer the workflow names no reader and no format library, except
the one module that stores the intermediate; importing the reader package loads no format library; within the package,
only the task module imports luigi."""

import ast
import re
import subprocess
import sys
from pathlib import Path

from helpers import REPO_ROOT

from dare import storage
from dare.readers import reader_names

ALLOWED = Path("src/dare/storage.py")  # the one module allowed to name the intermediate's format
CHILD_TIMEOUT_S = 60  # the bound on the child interpreter that imports the reader package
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
    """Every reader name, a built-in's loaded or not."""
    names = set(reader_names())
    assert len(names) >= 7
    for path in workflow_files():
        if path == ALLOWED:
            continue
        tree = ast.parse((REPO_ROOT / path).read_text(encoding="utf-8"))
        constants = [node.value for node in ast.walk(tree) if isinstance(node, ast.Constant)]
        literals = {value for value in constants if isinstance(value, str)}
        assert not literals & names, path


def test_format_words_and_calls_appear_only_in_the_intermediate_module() -> None:
    found = {path: hits(path) for path in workflow_files()}
    assert {path for path, lines in found.items() if lines} == {ALLOWED}


def test_the_intermediate_reader_is_registered() -> None:
    """Every reader name, a built-in's loaded or not, so neither `storage`'s imports nor an earlier test decides it."""
    assert storage.INTERMEDIATE_READER in reader_names()


def test_importing_the_reader_package_loads_no_format_library() -> None:
    """In a fresh interpreter: the registry imports a built-in reader's module only when a workflow names it."""
    code = "import sys; import dare.readers; print(sorted({'h5py', 'uproot', 'pyarrow'} & sys.modules.keys()))"
    child = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=CHILD_TIMEOUT_S, check=True
    )
    assert child.stdout.strip() == "[]"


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
