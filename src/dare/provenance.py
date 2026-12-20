"""Provenance: the manifest written beside every task output.

It records what produced the output: the task, its key and upstream key, its configuration sections and their hashes,
its inputs with their sha256, the code (git commit and dirty flag of the repository holding the running package, the
commit null before the first one; or null), the Python, package and dependency versions, the row counts, the timings,
the labels of the output's partitions and the columns its reader declared widened. The last two have defaults, so a
manifest written before they existed loads as one flat partition with no widening.
"""

import hashlib
import platform
import re
import shutil
import subprocess
import tempfile
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from importlib.metadata import requires, version
from pathlib import Path
from typing import Any, NamedTuple

from dare.atomic import read_json_object, write_json
from dare.constants import FLAT_PARTITION, GIT_NO_SUCH_REVISION, GIT_NOT_A_REPOSITORY, GIT_TIMEOUT_S, MANIFEST_FILE
from dare.contract import Partition
from dare.errors import ProvenanceError, TargetError, describe_error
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
    # Factories: a dataclass refuses a mutable default, such as a list, when the class is created.
    partitions: list[Partition] = field(default_factory=lambda: [FLAT_PARTITION])
    widened: list[str] = field(default_factory=list)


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
    partitions: Sequence[Partition] = (FLAT_PARTITION,),
    widened: Sequence[str] = (),
) -> Manifest:
    """The manifest of a task whose work began at `started` and ends now, over the partitions `partitions`, its reader
    declaring the columns `widened` widened."""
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
        partitions=list(partitions),
        widened=list(widened),
    )


def write_manifest(directory: Path, manifest: Manifest) -> None:
    write_json(manifest_path(directory), asdict(manifest))


def read_manifest(directory: Path) -> Manifest:
    """The manifest of the task output in `directory`; a folder without one, or with a file that is not a manifest,
    is a `TargetError` naming the file."""
    path = manifest_path(directory)
    if not path.is_file():
        raise TargetError(f"no manifest at {path}: not a task output")
    data = read_json_object(path)
    try:
        return Manifest(**data)
    except TypeError as exc:  # missing or unknown keys
        raise TargetError(f"{path}: not a manifest: {describe_error(exc)}") from exc


def manifest_path(directory: Path) -> Path:
    """Where the manifest of the task output in `directory` lives: the one place naming its file."""
    return directory / MANIFEST_FILE


def git_state(directory: Path) -> dict[str, Any] | None:
    """The commit and dirty flag of the repository holding `directory`; null when git is absent or exits 128, its fatal
    error (`directory` lies in no repository, or git refuses the repository, for example one whose owner it does not
    trust); `commit` is null in a repository without a commit. All three are detected without an exception handler:
    `which` and git's own return codes. Each git command is bounded (`_git`)."""
    git = shutil.which("git")
    if git is None:
        return None
    head = _git(git, directory, "rev-parse", "--verify", "--quiet", "HEAD")
    if head.returncode == GIT_NOT_A_REPOSITORY:
        return None
    unborn = head.returncode == GIT_NO_SUCH_REVISION
    if not unborn:
        head.check_returncode()
    status = _git(git, directory, "status", "--porcelain")
    status.check_returncode()
    return {"commit": None if unborn else head.stdout.strip(), "dirty": bool(status.stdout.strip())}


def _git(git: str, directory: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """`git -C <directory> <args>` with its standard output, bounded at `GIT_TIMEOUT_S`: no answer in time is a
    `ProvenanceError`, so the task fails located and publishes nothing.

    The output goes to a temporary file and the standard error is discarded, never through a pipe: the timeout kills
    the process it started, but Git for Windows' `cmd` launcher leaves its git running with the pipe's write end open,
    and `subprocess.run` would wait for that git to end; with no pipe, it returns at the bound. The output is a commit
    id or porcelain paths, which git quotes to ASCII by default; it is decoded as UTF-8, an undecodable byte replaced:
    with `core.quotePath=false` a path is printed in its own bytes, and only whether any path is printed is used."""
    with tempfile.TemporaryFile() as output:
        try:
            done = subprocess.run(
                [git, "-C", str(directory), *args], stdout=output, stderr=subprocess.DEVNULL, timeout=GIT_TIMEOUT_S
            )
        except subprocess.TimeoutExpired as exc:
            raise ProvenanceError(
                f"{directory}: git did not answer within {GIT_TIMEOUT_S} s: git {' '.join(args)}"
            ) from exc
        output.seek(0)
        return subprocess.CompletedProcess(done.args, done.returncode, output.read().decode("utf-8", errors="replace"))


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
