"""Compatibility imports for meteorological transformations.

New code should import these functions from :mod:`door.utils.meteorology`.
"""

from .meteorology import (
    decumulate,
    lead_interval_hours,
    relative_humidity_from_dewpoint,
)

__all__ = [
    "decumulate",
    "lead_interval_hours",
    "relative_humidity_from_dewpoint",
]
