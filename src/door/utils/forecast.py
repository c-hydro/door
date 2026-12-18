"""Shared transformations for forecast fields."""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable

import numpy as np
import xarray as xr


def decumulate(data: xr.DataArray) -> xr.DataArray:
    """Convert a cumulative forecast field to interval values.

    The first value is treated as an accumulation from a zero-valued field at
    issue time. Negative increments are preserved for provider-specific
    validation by the caller.

    Args:
        data: Cumulative values with a ``time`` dimension.

    Returns:
        Values accumulated within each forecast interval.
    """
    first = data.isel(time=0).copy(deep=True)
    differences = data.diff("time")
    return xr.concat(
        [first.expand_dims(time=[data.time.values[0]]), differences],
        dim="time",
    ).assign_coords(time=data.time)


def lead_interval_hours(
    time_values: Iterable[object],
    issue_time: dt.datetime,
) -> np.ndarray:
    """Return each forecast interval length in hours.

    Args:
        time_values: Ordered forecast valid times.
        issue_time: Forecast issue time used as the first interval boundary.

    Returns:
        One positive interval length per valid time.

    Raises:
        ValueError: If valid times are not strictly later than their boundary.
    """
    values = np.asarray(list(time_values), dtype="datetime64[ns]")
    lead = (values - np.datetime64(issue_time)) / np.timedelta64(1, "h")
    intervals = np.diff(np.concatenate(([0.0], lead.astype(float))))
    if np.any(intervals <= 0):
        raise ValueError("forecast valid times must increase after issue time")
    return intervals


def relative_humidity_from_dewpoint(
    temperature_c: xr.DataArray,
    dewpoint_c: xr.DataArray,
) -> xr.DataArray:
    """Calculate relative humidity from air and dew-point temperatures.

    Args:
        temperature_c: Air temperature in degrees Celsius.
        dewpoint_c: Dew-point temperature in degrees Celsius.

    Returns:
        Relative humidity clipped to the physical range from 0 to 100 percent.
    """
    saturation = 6.112 * np.exp(
        (17.67 * temperature_c) / (temperature_c + 243.5)
    )
    actual = 6.112 * np.exp((17.67 * dewpoint_c) / (dewpoint_c + 243.5))
    return (100.0 * actual / saturation).clip(min=0, max=100)
