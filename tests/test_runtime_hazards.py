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


@pytest.mark.parametrize(
    "source_path",
    PYTHON_SOURCES,
    ids=lambda path: str(path.relative_to(SOURCE_ROOT)),
)
def test_runtime_modules_do_not_use_unsafe_execution(source_path):
    """Reject dynamic evaluation, shell commands, and shell-enabled subprocesses."""
    syntax_tree = ast.parse(source_path.read_text(), filename=str(source_path))
    offenders = []
    for node in ast.walk(syntax_tree):
        if not isinstance(node, ast.Call):
            continue
        if isinstance(node.func, ast.Name) and node.func.id == "eval":
            offenders.append((node.lineno, "eval"))
        if (
            isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "os"
            and node.func.attr == "system"
        ):
            offenders.append((node.lineno, "os.system"))
        for keyword in node.keywords:
            if (
                keyword.arg == "shell"
                and isinstance(keyword.value, ast.Constant)
                and keyword.value.value is True
            ):
                offenders.append((node.lineno, "shell=True"))
            if (
                keyword.arg == "verify"
                and isinstance(keyword.value, ast.Constant)
                and keyword.value.value is False
            ):
                offenders.append((node.lineno, "verify=False"))

    assert offenders == []


@pytest.mark.parametrize(
    "source_path",
    PYTHON_SOURCES,
    ids=lambda path: str(path.relative_to(SOURCE_ROOT)),
)
def test_runtime_modules_do_not_bypass_shared_http_policy(source_path):
    """Reject direct requests operations that bypass timeouts and bounded retries."""
    syntax_tree = ast.parse(source_path.read_text(), filename=str(source_path))
    direct_methods = {"delete", "get", "head", "options", "patch", "post", "put", "request"}
    offenders = [
        (node.lineno, node.func.attr)
        for node in ast.walk(syntax_tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "requests"
        and node.func.attr in direct_methods
    ]

    assert offenders == []
