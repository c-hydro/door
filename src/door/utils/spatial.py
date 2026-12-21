"""Shared spatial metadata normalization for provider payloads."""

from __future__ import annotations

import rioxarray  # noqa: F401  # Register the xarray .rio accessor.
import xarray as xr


def encode_geographic_metadata(
    data: xr.DataArray | xr.Dataset,
    crs: str,
    *,
    x_dimension: str = "lon",
    y_dimension: str = "lat",
) -> xr.DataArray | xr.Dataset:
    """Encode CF longitude/latitude axes and a rioxarray CRS on a payload.

    Args:
        data: Provider payload containing the named spatial coordinates.
        crs: CRS identifier declared by the selected product capability.
        x_dimension: Longitude coordinate name.
        y_dimension: Latitude coordinate name.

    Returns:
        A shallow copy with persistent axis metadata and CRS encoding.
    """
    encoded = data.copy(deep=False)
    encoded[x_dimension].attrs = {
        **encoded[x_dimension].attrs,
        "axis": "X",
        "standard_name": "longitude",
        "units": "degrees_east",
    }
    encoded[y_dimension].attrs = {
        **encoded[y_dimension].attrs,
        "axis": "Y",
        "standard_name": "latitude",
        "units": "degrees_north",
    }
    return encoded.rio.write_crs(crs)
