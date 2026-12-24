"""Guides: each sample a guide shows is the code of the module it names, so no guide drifts from what the tests run."""

import re
from pathlib import Path

import orchards
from helpers import REPO_ROOT

PYTHON_BLOCK = re.compile(r"^```python\n(.*?)^```$", re.MULTILINE | re.DOTALL)
RULE_FAMILY_EXCERPTS = 4  # the rule's parameters, the family and its registration, its check, its apply


def test_the_library_guide_embeds_the_graph_sample() -> None:
    text = (REPO_ROOT / "docs" / "library.md").read_text(encoding="utf-8")
    module = Path(orchards.__file__).read_text(encoding="utf-8")
    assert text.count(f"```python\n{module}```\n") == 1


def test_every_rule_family_excerpt_is_code_of_the_sample() -> None:
    text = (REPO_ROOT / "docs" / "adding-a-rule-family.md").read_text(encoding="utf-8")
    module = (REPO_ROOT / "dev" / "tests" / "basins.py").read_text(encoding="utf-8")
    excerpts = PYTHON_BLOCK.findall(text)
    assert len(excerpts) == RULE_FAMILY_EXCERPTS
    assert [excerpt for excerpt in excerpts if excerpt not in module] == []
