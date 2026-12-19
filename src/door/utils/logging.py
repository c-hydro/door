"""Scoped controls for third-party logging."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager


@contextmanager
def silence_package_logging(package_name: str) -> Iterator[None]:
    """Temporarily suppress a package logger hierarchy and restore its state.

    Args:
        package_name: Root logger name to suppress, including existing children.

    Yields:
        Control while matching loggers are suppressed.
    """
    package_logger = logging.getLogger(package_name)
    loggers = [
        package_logger,
        *(
            logger
            for name, logger in logging.Logger.manager.loggerDict.items()
            if name.startswith(f"{package_name}.")
            and isinstance(logger, logging.Logger)
        ),
    ]
    states = {
        logger: (
            logger.level,
            logger.disabled,
            tuple(logger.handlers),
            tuple(logger.filters),
            logger.propagate,
        )
        for logger in loggers
    }
    package_logger.setLevel(logging.CRITICAL + 1)
    for logger in loggers[1:]:
        logger.disabled = True
    try:
        yield
    finally:
        for logger, state in states.items():
            logger.setLevel(state[0])
            logger.disabled = state[1]
            logger.handlers[:] = state[2]
            logger.filters[:] = state[3]
            logger.propagate = state[4]
