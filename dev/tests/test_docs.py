"""Documents: every repository path the README and `docs/` name in their prose, as a code span or a relative link,
exists, so a file a change moves or removes leaves no stale reference behind."""

import re
from pathlib import Path

from helpers import REPO_ROOT

# A code-span word names a repository path when it starts with one of the repository's top-level folders.
TREE_FOLDERS = ("src/", "dev/", "docs/", "configs/", "data/", ".github/")
RUN_OUTPUTS = "data/output/"  # where runs write: ignored by the repository, so named but never present in a checkout
# The files the new-format walkthrough tells its reader to create, by the document that names them.
TO_CREATE = {"docs/adding-a-format.md": frozenset({"src/dare/readers/logfmt.py", "dev/tests/test_logfmt.py"})}
FENCE = "```"
CODE_SPAN = re.compile(r"`([^`]+)`")  # `[^`]` crosses line breaks, as a Markdown code span may
LINK = re.compile(r"\]\(([^)\s]+)")
LINE_SUFFIX = re.compile(r":\d+(?:-\d+)?$")  # `path:line` and `path:first-last` cite lines of the file at `path`
SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:")  # an external target: https:, mailto:
PATTERN = re.compile(r"[<>*{}]")  # a placeholder (`<name>`) or a glob, which names no single file


def test_every_path_a_document_names_exists() -> None:
    stale = [
        f"{document.relative_to(REPO_ROOT).as_posix()}:{line}: {path}"
        for document in documents()
        for line, path in stale_paths(document, REPO_ROOT)
    ]
    assert not stale, "\n".join(stale)


def test_a_missing_path_in_prose_is_reported(tmp_path: Path) -> None:
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "kept.py").touch()
    document = tmp_path / "page.md"
    document.write_text(
        "`src/kept.py` and `src/kept.py:3-9` exist, [as does this page](page.md); `src/gone.py:12` does not.\n"
        "A span over a line break, `uv run\ndev/gone.py`, and [a link](docs/gone.md#part).\n"
        "No paths: `configs/<name>.yaml`, `src/**/*.py`, `data/output/reading/`, `report.json`,\n"
        "[a site](https://example.org/src/gone.py), [a section](#part).\n"
        "```\nsrc/fenced.py `src/fenced.py` [a fenced link](docs/fenced.md)\n```\n",
        encoding="utf-8",
    )
    assert stale_paths(document, tmp_path) == [(1, "src/gone.py"), (2, "dev/gone.py"), (3, "docs/gone.md#part")]


def documents() -> list[Path]:
    """The README and every page under `docs/`, in name order."""
    return [REPO_ROOT / "README.md", *sorted((REPO_ROOT / "docs").rglob("*.md"))]


def stale_paths(document: Path, root: Path) -> list[tuple[int, str]]:
    """(line, path) for every path `document` names in its prose that does not exist, in line order: a code span's path
    taken from `root`, a link's from the document's folder. Fenced blocks are skipped: their commands, diagrams and
    sample messages name example paths."""
    text = prose(document.read_text(encoding="utf-8"))
    exempt = TO_CREATE.get(document.relative_to(root).as_posix(), frozenset())
    stale: list[tuple[int, str]] = []
    for match in CODE_SPAN.finditer(text):
        for word in match.group(1).split():
            path = LINE_SUFFIX.sub("", word)
            if not path.startswith(TREE_FOLDERS) or PATTERN.search(path) or path.startswith(RUN_OUTPUTS):
                continue
            if path not in exempt and not (root / path).exists():
                stale.append((line_of(text, match), path))
    for match in LINK.finditer(text):
        target = match.group(1)
        if target.startswith("#") or SCHEME.match(target):
            continue
        if not (document.parent / target.partition("#")[0]).exists():
            stale.append((line_of(text, match), target))
    return sorted(stale)


def prose(text: str) -> str:
    """`text` with the lines of every fenced block blanked, so each line keeps its number."""
    lines: list[str] = []
    fenced = False
    for line in text.splitlines():
        delimiter = line.lstrip().startswith(FENCE)
        fenced ^= delimiter
        lines.append("" if fenced or delimiter else line)
    return "\n".join(lines)


def line_of(text: str, match: re.Match[str]) -> int:
    return text.count("\n", 0, match.start()) + 1
