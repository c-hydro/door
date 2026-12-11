"""Destination completeness cases for provider-independent requests."""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from .items import PublicationState
from .request import DownloadRequest


def destination_cases(
    request: DownloadRequest,
    destination,
    *,
    publication_states: Iterable[PublicationState] = (PublicationState.FINAL,),
) -> tuple[Mapping[str, object], ...]:
    """Build every destination identity case required by a request.

    Args:
        request: Complete request whose outputs are being checked.
        destination: d3tools dataset. Its optional `tile_names` define required tiles.
        publication_states: Publication states required for completeness.

    Returns:
        Immutable sequence of independent destination filter mappings.

    Raises:
        TypeError: If `request` or publication states have invalid types.
        ValueError: If no publication state is supplied.
    """
    if not isinstance(request, DownloadRequest):
        raise TypeError("'request' must be a DownloadRequest")
    states = tuple(publication_states)
    if not states:
        raise ValueError("'publication_states' cannot be empty")
    if any(not isinstance(state, PublicationState) for state in states):
        raise TypeError("'publication_states' must contain PublicationState values")

    tiles = getattr(destination, "tile_names", None) or ("__tile__",)
    common = dict(request.qualifiers)
    if request.product is not None:
        common["product"] = request.product
    common["representation"] = request.representation.name
    if request.representation.temporal_frequency is not None:
        common["temporal_frequency"] = request.representation.temporal_frequency
    if request.representation.partitioning is not None:
        common["partitioning"] = request.representation.partitioning

    cases = []
    for variable in request.variables:
        aggregation = request.representation.reductions.get(
            variable,
            "__agg_method__",
        )
        for tile in tiles:
            for state in states:
                cases.append(
                    {
                        **common,
                        "variable": variable,
                        "agg_method": aggregation,
                        "tile": tile,
                        "publication_state": state.value,
                    }
                )
    return tuple(cases)
