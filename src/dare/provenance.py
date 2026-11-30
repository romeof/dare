"""Provenance: the manifest written beside every task output.

It records what produced the output: the task, its key and upstream key, its configuration sections and their hashes,
its inputs with their sha256, the code (git commit and dirty flag of the repository holding the running package, or
null), the Python, package and dependency versions, the row counts and the timings.
"""

import hashlib
import json
import platform
import re
import shutil
import subprocess
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from importlib.metadata import requires, version
from pathlib import Path
from typing import Any, NamedTuple

from dare.atomic import write_json
from dare.constants import GIT_NOT_A_REPOSITORY, MANIFEST_FILE
from dare.schema import Frozen

PACKAGE = __name__.partition(".")[0]
PACKAGE_DIR = Path(__file__).resolve().parent
_NAME_END = re.compile(r"[^A-Za-z0-9._-]")  # a requirement's name ends at its first other character


@dataclass(frozen=True)
class Manifest:
    task: str
    key: str
    upstream_key: str | None
    output: str
    sections: dict[str, Any]
    section_hashes: dict[str, str]
    inputs: list[dict[str, Any]]
    git: dict[str, Any] | None
    python: str
    versions: dict[str, str]
    rows_in: int
    rows_out: int
    started_at: str
    finished_at: str
    wall_s: float


class Started(NamedTuple):
    """When a task's work began: wall-clock UTC time and the monotonic counter."""

    at: datetime
    counter: float


def start_clock() -> Started:
    return Started(datetime.now(UTC), time.perf_counter())


def build_manifest(
    *,
    task: str,
    key: str,
    upstream_key: str | None,
    output: Path,
    sections: Mapping[str, Frozen],
    inputs: Sequence[Path],
    rows_in: int,
    rows_out: int,
    started: Started,
) -> Manifest:
    """The manifest of a task whose work began at `started` and ends now."""
    return Manifest(
        task=task,
        key=key,
        upstream_key=upstream_key,
        output=str(output),
        sections={name: section.model_dump(mode="json") for name, section in sections.items()},
        section_hashes={name: section.content_hash for name, section in sections.items()},
        inputs=[_describe_input(path) for path in inputs],
        git=git_state(PACKAGE_DIR),
        python=platform.python_version(),
        versions=package_versions(),
        rows_in=rows_in,
        rows_out=rows_out,
        started_at=started.at.isoformat(),
        finished_at=datetime.now(UTC).isoformat(),
        wall_s=time.perf_counter() - started.counter,
    )


def write_manifest(directory: Path, manifest: Manifest) -> None:
    write_json(directory / MANIFEST_FILE, asdict(manifest))


def read_manifest(directory: Path) -> Manifest:
    return Manifest(**json.loads((directory / MANIFEST_FILE).read_text(encoding="utf-8")))


def git_state(directory: Path) -> dict[str, Any] | None:
    """The commit and dirty flag of the repository holding `directory`; null when git is absent or `directory` lies in
    no repository. Both are detected without an exception handler: `which` and git's own return code."""
    git = shutil.which("git")
    if git is None:
        return None
    head = subprocess.run([git, "-C", str(directory), "rev-parse", "HEAD"], capture_output=True, text=True)
    if head.returncode == GIT_NOT_A_REPOSITORY:
        return None
    head.check_returncode()
    status = subprocess.run([git, "-C", str(directory), "status", "--porcelain"], capture_output=True, text=True)
    status.check_returncode()
    return {"commit": head.stdout.strip(), "dirty": bool(status.stdout.strip())}


def package_versions() -> dict[str, str]:
    """DARE's installed version and the versions of its runtime dependencies, named by its own package metadata."""
    names = sorted({_requirement_name(requirement) for requirement in requires(PACKAGE) or ()})
    return {PACKAGE: version(PACKAGE), **{name: version(name) for name in names}}


def _requirement_name(requirement: str) -> str:
    return _NAME_END.split(requirement, maxsplit=1)[0]


def _describe_input(path: Path) -> dict[str, Any]:
    with path.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    return {"path": str(path.resolve()), "size": path.stat().st_size, "sha256": digest}
