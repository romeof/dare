"""Provenance: the git state of the code's repository or null, its bounded git calls, package versions, the manifest
round trip, and the located error of a file that is not a manifest."""

import dataclasses
import importlib.metadata
import json
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest

from dare import errors, provenance
from dare.provenance import (
    Manifest,
    build_manifest,
    git_state,
    manifest_path,
    package_versions,
    read_manifest,
    start_clock,
    write_manifest,
)
from dare.schema import OutputsSection

MANIFEST_PLUS_A_KEY = json.dumps({field.name: None for field in dataclasses.fields(Manifest)} | {"extra": 1}).encode()


def test_git_absent_gives_null(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr("dare.provenance.shutil.which", lambda name: None)
    assert git_state(tmp_path) is None


def test_directory_outside_any_repository_gives_null(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    outside = tmp_path / "plain"
    outside.mkdir()
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    assert git_state(outside) is None


@pytest.fixture
def isolated_git(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Git calls see no global or system configuration and a neutral identity."""
    empty = tmp_path / "gitconfig"
    empty.write_text("", encoding="utf-8")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(empty))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for role in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{role}_NAME", "test")
        monkeypatch.setenv(f"GIT_{role}_EMAIL", "test@example.invalid")


@pytest.mark.usefixtures("isolated_git")
def test_repository_gives_its_commit_and_dirty_flag(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "code.txt").write_text("v1\n", encoding="utf-8")
    for args in (["init", "-q"], ["add", "code.txt"], ["commit", "-q", "-m", "first"]):
        subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)
    state = git_state(repo)
    assert state is not None
    assert re.fullmatch(r"[0-9a-f]{40}", state["commit"])
    assert state["dirty"] is False
    (repo / "code.txt").write_text("v2\n", encoding="utf-8")
    assert git_state(repo) == {"commit": state["commit"], "dirty": True}


@pytest.mark.usefixtures("isolated_git")
def test_repository_without_a_commit_gives_a_null_commit(tmp_path: Path) -> None:
    """In its own folder: `isolated_git` writes `tmp_path / "gitconfig"`, which a repository at `tmp_path` would list
    as untracked."""
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True, capture_output=True)
    assert git_state(repo) == {"commit": None, "dirty": False}
    (repo / "code.txt").write_text("v1\n", encoding="utf-8")
    assert git_state(repo) == {"commit": None, "dirty": True}


def test_git_without_an_answer_in_time_is_a_located_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    def no_answer(command: list[str], **kwargs: Any) -> None:
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    monkeypatch.setattr("dare.provenance.subprocess.run", no_answer)
    with pytest.raises(errors.ProvenanceError) as caught:
        git_state(tmp_path)
    assert str(caught.value).startswith(f"{tmp_path}: git did not answer within 60 s: git rev-parse")


def test_git_output_that_is_not_utf8_is_read_with_replacements(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Under `core.quotePath=false`, `status --porcelain` prints a path in its own bytes, which need not be UTF-8: the
    byte is replaced, and the dirty flag still reads the output."""
    commit = "0123456789abcdef0123456789abcdef01234567"
    answers = {"rev-parse": f"{commit}\n".encode(), "status": b"?? caf\xe9.txt\n"}

    def answer(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[None]:
        kwargs["stdout"].write(answers[command[3]])
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr("dare.provenance.shutil.which", lambda name: "git")
    monkeypatch.setattr("dare.provenance.subprocess.run", answer)
    assert git_state(tmp_path) == {"commit": commit, "dirty": True}


def test_versions_name_the_package_and_its_runtime_dependencies() -> None:
    versions = package_versions()
    assert versions["dare"] == importlib.metadata.version("dare")
    assert {"numpy", "pyarrow", "h5py", "uproot", "luigi", "pydantic", "pyyaml"} <= set(versions)
    assert "pytest" not in versions


def test_manifest_round_trip(tmp_path: Path) -> None:
    data = tmp_path / "input.bin"
    data.write_bytes(b"abc")
    manifest = build_manifest(
        task="reading",
        key="k1",
        upstream_key=None,
        output=tmp_path / "out",
        sections={"outputs": OutputsSection(root="out")},
        inputs=[data],
        rows_in=3,
        rows_out=2,
        started=start_clock(),
    )
    digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"  # sha256 of b"abc"
    assert manifest.inputs == [{"path": str(data.resolve()), "size": 3, "sha256": digest}]
    assert manifest.sections == {"outputs": {"root": "out"}}
    assert manifest.versions["dare"] == importlib.metadata.version("dare")
    assert manifest.wall_s >= 0
    assert manifest.git == git_state(provenance.PACKAGE_DIR)
    write_manifest(tmp_path, manifest)
    assert read_manifest(tmp_path) == manifest


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        (b"[1, 2]", "not a JSON object (got [1, 2]: list)"),
        (b"{}", "not a manifest: TypeError: "),
        (b"not json", "not a JSON file: JSONDecodeError: "),
        (b"", "not a JSON file: JSONDecodeError: "),
        (b"\xff\xfe", "not a JSON file: UnicodeDecodeError: "),
        (MANIFEST_PLUS_A_KEY, "not a manifest: TypeError: "),
    ],
)
def test_a_file_that_is_not_a_manifest_is_a_located_error(content: bytes, reason: str, tmp_path: Path) -> None:
    path = manifest_path(tmp_path)
    path.write_bytes(content)
    with pytest.raises(errors.TargetError) as caught:
        read_manifest(tmp_path)
    assert str(caught.value).startswith(f"{path}: {reason}")
