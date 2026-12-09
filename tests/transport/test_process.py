"""Tests for safe external command execution."""

import sys

import pytest

from door.core import ExternalToolError
from door.transport import run_command


def test_run_command_captures_successful_output():
    result = run_command([sys.executable, "-c", "print('ok')"])

    assert result.args[0] == sys.executable
    assert result.stdout == "ok\n"
    assert result.stderr == ""


def test_run_command_rejects_shell_command_strings():
    with pytest.raises(TypeError, match="not a shell command"):
        run_command("echo unsafe")


def test_run_command_raises_typed_failure():
    with pytest.raises(ExternalToolError, match="exit code 7"):
        run_command([sys.executable, "-c", "raise SystemExit(7)"])
