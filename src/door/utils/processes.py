"""Safe external command execution without shell interpolation."""

import os
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from door.core.errors import ExternalToolError


@dataclass(frozen=True)
class CommandResult:
    """Captured output from a successful external command."""

    args: tuple[str, ...]
    stdout: str
    stderr: str


def run_command(
    args: Sequence[str],
    *,
    timeout: float = 300.0,
    cwd: str | Path | None = None,
    env: Mapping[str, str] | None = None,
) -> CommandResult:
    """Run an argument-list command with a bounded timeout and no shell.

    Raises:
        TypeError: If `args` is a string or contains non-string values.
        ValueError: If `args` is empty or the timeout is not positive.
        ExternalToolError: If the executable is unavailable, times out, or exits with a
            non-zero status.
    """
    if isinstance(args, (str, bytes)) or not isinstance(args, Sequence):
        raise TypeError("args must be a sequence of strings, not a shell command")
    if not args or not all(isinstance(value, str) for value in args):
        raise TypeError("args must be a non-empty sequence of strings")
    if timeout <= 0:
        raise ValueError("timeout must be positive")

    command = tuple(args)
    command_env = None if env is None else {**os.environ, **env}
    try:
        completed = subprocess.run(
            command,
            cwd=cwd,
            env=command_env,
            shell=False,
            check=True,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except FileNotFoundError as error:
        raise ExternalToolError(f"External tool is not installed: {command[0]}") from error
    except subprocess.TimeoutExpired as error:
        raise ExternalToolError(
            f"External command exceeded the {timeout:g}-second timeout: {command[0]}"
        ) from error
    except subprocess.CalledProcessError as error:
        raise ExternalToolError(
            f"External command failed with exit code {error.returncode}: {command[0]}"
        ) from error
    return CommandResult(command, completed.stdout, completed.stderr)
