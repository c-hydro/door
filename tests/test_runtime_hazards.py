"""Static regression tests for execution-stopping runtime hazards."""

import ast
from pathlib import Path

import pytest


SOURCE_ROOT = Path(__file__).parents[1] / "src" / "door"
PYTHON_SOURCES = sorted(SOURCE_ROOT.rglob("*.py"))


@pytest.mark.parametrize(
    "source_path",
    PYTHON_SOURCES,
    ids=lambda path: str(path.relative_to(SOURCE_ROOT)),
)
def test_runtime_modules_do_not_call_breakpoint(source_path):
    """Keep interactive debugger calls out of package execution paths."""
    syntax_tree = ast.parse(source_path.read_text(), filename=str(source_path))

    calls = [
        node
        for node in ast.walk(syntax_tree)
        if isinstance(node, ast.Call)
        and (
            isinstance(node.func, ast.Name)
            and node.func.id == "breakpoint"
            or isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "builtins"
            and node.func.attr == "breakpoint"
        )
    ]

    assert calls == []
