"""Tests for shared forecast transformations."""

import datetime as dt

import pytest
import xarray as xr

from door.utils.forecast import (
    decumulate,
    lead_interval_hours,
    relative_humidity_from_dewpoint,
)


def test_decumulate_uses_zero_baseline_for_first_value():
    data = xr.DataArray([1.0, 3.5, 3.0], dims="time", coords={"time": [3, 6, 9]})

    result = decumulate(data)

    assert result.values.tolist() == [1.0, 2.5, -0.5]
    assert result.time.values.tolist() == [3, 6, 9]


def test_lead_interval_hours_uses_issue_as_first_boundary():
    issue = dt.datetime(2026, 12, 17)
    times = [issue + dt.timedelta(hours=value) for value in (3, 6, 12)]

    assert lead_interval_hours(times, issue).tolist() == [3.0, 3.0, 6.0]


def test_lead_interval_hours_rejects_non_increasing_times():
    issue = dt.datetime(2026, 12, 17)

    with pytest.raises(ValueError, match="must increase"):
        lead_interval_hours([issue + dt.timedelta(hours=3)] * 2, issue)


def test_relative_humidity_matches_formula_and_clips_physical_range():
    temperature = xr.DataArray([20.0, 10.0], dims="point")
    dewpoint = xr.DataArray([10.0, 20.0], dims="point")

    result = relative_humidity_from_dewpoint(temperature, dewpoint)

    assert result.values[0] == pytest.approx(52.5116545)
    assert result.values[1] == 100.0
