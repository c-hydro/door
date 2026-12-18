"""Delivery representations for provider results."""

from enum import StrEnum


class DataRepresentation(StrEnum):
    """Shape in which concrete provider outputs are yielded.

    `SEPARATE` yields one item per concrete variable and aggregation output.
    `DATASET` groups all concrete outputs for one logical timestep or issue in an
    `xarray.Dataset`.
    """

    SEPARATE = "separate"
    DATASET = "dataset"
