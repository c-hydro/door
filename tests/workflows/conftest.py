"""Shared isolation for offline workflow tests."""

import logging

import pytest


@pytest.fixture(autouse=True)
def restore_logging_configuration():
    """Restore global logging changed by d3tools workflow construction."""
    root_state = (list(logging.root.handlers), logging.root.level)
    logger_states = {
        name: (list(logger.handlers), logger.level, logger.propagate, logger.disabled)
        for name, logger in logging.root.manager.loggerDict.items()
        if isinstance(logger, logging.Logger)
    }
    yield
    logging.root.handlers = root_state[0]
    logging.root.setLevel(root_state[1])
    for name, logger in logging.root.manager.loggerDict.items():
        if isinstance(logger, logging.Logger) and name not in logger_states:
            logger.handlers = []
            logger.setLevel(logging.NOTSET)
            logger.propagate = True
            logger.disabled = False
    for name, state in logger_states.items():
        logger = logging.getLogger(name)
        logger.handlers = state[0]
        logger.setLevel(state[1])
        logger.propagate = state[2]
        logger.disabled = state[3]
