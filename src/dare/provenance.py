"""Provenance: the manifest written beside every task output.

It records what produced the output: the task, its key and upstream key, the target's absolute path, its configuration
sections and their hashes, its inputs with their sha256, the code (git commit and dirty flag of the repository holding
the running package, the commit null before the first one; or null), the Python, package and dependency versions, the
row counts, the timings, the labels of the output's partitions, the columns its reader declared widened and those it
declared converted, and, for a task over resources, each resource's access mode, files, widenings and conversions, the
keys of the upstream targets its resources are read from, by resource, the state of the project's own code and the
versions of the packages it names, and the task of each upstream target, by the resource read from it. The fields
added since the first manifest have defaults, so a manifest written before them loads as one flat partition with no
widening, resource, named upstream, project, upstream task or conversion; `resources`, `upstream_keys`, `project`,
`upstream_tasks` and `converted` are written only when set, so every other manifest keeps its fields. `built`, whether
the call returning the manifest built the target, is never written.
"""

import hashlib
import platform
import re
import shutil
import subprocess
import tempfile
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from importlib.metadata import requires, version
from pathlib import Path
from typing import Any, NamedTuple

from dare.atomic import read_json_object, write_json
from dare.constants import (
    FLAT_PARTITION,
    GIT_NO_SUCH_REVISION,
    GIT_NOT_A_REPOSITORY,
    GIT_TIMEOUT_S,
    MANIFEST_ADDED,
    MANIFEST_BUILT,
    MANIFEST_FILE,
    PROJECT_GIT,
    PROJECT_VERSIONS,
)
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
    resources: dict[str, dict[str, Any]] = field(default_factory=dict)
    upstream_keys: dict[str, str] = field(default_factory=dict)
    project: dict[str, Any] = field(default_factory=dict)
    # Whether this call built the target: kept out of equality, so a target built and the same target reused compare
    # equal, and never written (`write_manifest`), so a target read back says reused.
    built: bool = field(default=False, compare=False)
    # Added after `built`, so no field moves: the positional constructor and `astuple` keep their order.
    upstream_tasks: dict[str, str] = field(default_factory=dict)
    converted: list[str] = field(default_factory=list)


class Started(NamedTuple):
    """When a task's work began: wall-clock UTC time and the monotonic counter."""

    at: datetime
    counter: float


def start_clock() -> Started:
    return Started(datetime.now(UTC), time.perf_counter())


class Project(NamedTuple):
    """What a project's call names of its own provenance: the directory whose repository state its manifest records
    (resolved at the call), or None, and the versions of the packages it names."""

    code: Path | None
    versions: dict[str, str]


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
    resources: Mapping[str, Mapping[str, Any]] | None = None,
    upstream_keys: Mapping[str, str] | None = None,
    project: Project | None = None,
    upstream_tasks: Mapping[str, str] | None = None,
    converted: Sequence[str] = (),
) -> Manifest:
    """The manifest of a task built in this call, `built` set, whose work began at `started` and ends now, over the
    partitions `partitions`, its reader declaring the columns `widened` widened and the columns `converted` converted,
    `output` recorded resolved; `resources` describes each resource of a task over resources by name, `upstream_keys`
    names the key of each upstream target by the resource read from it, `project` gives the project's code, whose
    repository state is read now, as DARE's own is, and the versions of the packages it names, and `upstream_tasks`
    names the task of each upstream target by the resource read from it."""
    state: dict[str, Any] = {}
    if project is not None and project.code is not None:
        state[PROJECT_GIT] = git_state(project.code)
    if project is not None and project.versions:
        state[PROJECT_VERSIONS] = dict(project.versions)
    return Manifest(
        task=task,
        key=key,
        upstream_key=upstream_key,
        output=str(output.resolve()),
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
        resources={name: dict(resource) for name, resource in (resources or {}).items()},
        upstream_keys=dict(upstream_keys or {}),
        project=state,
        built=True,
        upstream_tasks=dict(upstream_tasks or {}),
        converted=list(converted),
    )


def write_manifest(directory: Path, manifest: Manifest) -> None:
    """The manifest as JSON; each field of `MANIFEST_ADDED` left out while empty, so a task that sets none writes the
    fields an earlier dare reads, and `built` never written."""
    data = asdict(manifest)
    del data[MANIFEST_BUILT]
    for name in MANIFEST_ADDED:
        if not data[name]:
            del data[name]
    write_json(manifest_path(directory), data)


def reused_manifest(target: Path) -> Manifest:
    """What an entry returns for the existing target `target`: its manifest, `output` re-stated as the target's current
    absolute path (the file keeps the path it was built at, which a moved or re-linked outputs root no longer names) and
    `built` false, whatever the file holds."""
    return replace(read_manifest(target), output=str(target.resolve()), built=False)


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
    return versions_of((PACKAGE, *names))


def versions_of(names: Iterable[str]) -> dict[str, str]:
    """The installed version of each named distribution, in the names' order; one not installed is importlib's
    `PackageNotFoundError`."""
    return {name: version(name) for name in names}


def _requirement_name(requirement: str) -> str:
    return _NAME_END.split(requirement, maxsplit=1)[0]


def _describe_input(path: Path) -> dict[str, Any]:
    with path.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    return {"path": str(path.resolve()), "size": path.stat().st_size, "sha256": digest}
