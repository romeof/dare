"""Guides: each sample a guide shows is the code of the module it names, and each example the text of a test module, so
no guide drifts from what the tests run."""

import re
from pathlib import Path

import orchards
import pytest
from helpers import REPO_ROOT

PYTHON_BLOCK = re.compile(r"^```python\n(.*?)^```$", re.MULTILINE | re.DOTALL)
EXAMPLE = re.compile(r"^```(?:python|yaml)\n(.*?)^```$", re.MULTILINE | re.DOTALL)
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


@pytest.mark.parametrize(("guide", "blocks"), [("library.md", 7), ("adding-a-format.md", 3)])
def test_every_example_of_a_guide_is_text_of_the_tests(guide: str, blocks: int) -> None:
    """Every Python or YAML block at the guide's left margin, its samples among them; an indented block, a step of the
    new-format walkthrough, is code a contributor is to add."""
    examples = EXAMPLE.findall((REPO_ROOT / "docs" / guide).read_text(encoding="utf-8"))
    assert len(examples) == blocks
    modules = [path.read_text(encoding="utf-8") for path in (REPO_ROOT / "dev" / "tests").glob("*.py")]
    assert [example for example in examples if not any(example in module for module in modules)] == []
