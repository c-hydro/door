"""Starting point for a new DOOR data source.

Before editing, identify the provider's products, variables, time model, temporal and
spatial coverage, authentication, and publication states. Keep provider I/O lazy:
imports and source construction must not contact the provider. Replace every ``NEW``
placeholder and delete capabilities that the source does not support.

Only :meth:`_fetch_data` is required by the base class. A source must also implement
:meth:`get_last_published_ts` before it can be marked stable, because workflows use
live availability discovery. Override the other optional hooks shown at the end only
when the provider needs them.

Every new source, and every behavioral change to an existing source, must add or update
two complete-path tests: an offline provider-mocked test under ``tests/workflows`` and
an opt-in genuine provider test under ``tests/live``. For monitoring sources with
persistence, the live test starts from maintained JSON, discovers current availability,
retrieves real data, and verifies the saved artifact. A source that does not support
persistence must test its complete supported public path instead.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeStep

from door.core import (
    CredentialMechanism,
    DataSource,
    DownloadContext,
    DownloadRequest,
    OptionCapability,
    ProductCapabilities,
    PublicationState,
    QualifierCapability,
    SourceCapabilities,
    SpatialCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
)

# Reuse provider facts instead of repeating literals in capabilities and fetch logic.
_COVERAGE = BoundingBox(-180, -90, 180, 90)
_TEMPORAL_FREQUENCIES = ("day", "month")


class NEWDataSource(DataSource):
    """Retrieve and normalize data from the NEW provider."""

    capabilities = SourceCapabilities(
        source="NEW",  # Must match the canonical registry key.
        status=SupportStatus.EXPERIMENTAL,
        time_model=TimeModel.MONITORING,  # Or TimeModel.FORECAST.
        credential_mechanisms=(CredentialMechanism.NONE,),
        optional_dependency_group="raster",  # A pyproject extra, or None.
        options=(
            # Operational behavior that does not identify the resulting data.
            OptionCapability(name="allow_preliminary", value_type=bool, default=True),
        ),
        products=(
            ProductCapabilities(
                # Use None for one unnamed product; otherwise use the provider name.
                name=None,
                default=True,
                variables=("precipitation",),
                temporal=TemporalCapabilities(
                    frequencies=_TEMPORAL_FREQUENCIES,
                    default_frequency="month",
                    aggregations={"precipitation": ("sum", "mean")},
                    default_aggregations={"precipitation": "sum"},
                ),
                qualifiers=(
                    # Qualifiers identify a data stream, such as a level or version.
                    QualifierCapability(
                        name="version",
                        values=("v1", "v2"),
                        required=False,
                    ),
                ),
                spatial=SpatialCapabilities(
                    coverage=_COVERAGE,
                    coordinate_reference_systems=("EPSG:4326",),
                    resolutions=(0.05,),
                ),
                publication_states=(
                    PublicationState.FINAL,
                    PublicationState.PRELIMINARY,
                ),
            ),
        ),
    )

    def _fetch_data(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[tuple[Any, Mapping[str, Any]]]:
        """Yield normalized payloads and identity/metadata attributes lazily.

        Open provider connections and use ``context.workspace`` for temporary files
        here, not during import or construction. Monitoring items must include
        ``valid_time``. They must also include ``publication_state`` when the product
        declares more than one state. Forecast items additionally require
        ``issue_time``, ``lead_time``, and ``ensemble``.

        Expected missing data is not an exception. Emit an event and continue, for
        example::

            context.emit(
                AbsenceEvent(
                    reason=AbsenceReason.NOT_PUBLISHED,
                    message="NEW data is not published for this timestep",
                    scope={"valid_time": timestep},
                )
            )
            continue

        Add ``AbsenceEvent`` and ``AbsenceReason`` to the imports when using this
        pattern. Raise a typed provider or validation error for operational failures
        or invalid content instead.

        Yields:
            Pairs of payload and attributes for each available item. Provider URLs
            and similar provenance may be included as non-identity metadata.
        """
        del request, context
        raise NotImplementedError("Implement provider retrieval for NEW")

    def get_last_published_ts(self, request: DownloadRequest) -> TimeStep:
        """Return the newest timestep published for the selected provider stream.

        This live operation is required before changing the source status to
        ``SupportStatus.STABLE``. Use the resolved request's product, frequency,
        qualifiers, and options to select the same stream that `_fetch_data()` reads.
        The request time is normally only a discovery placeholder. A provider may
        return ``TimeRange`` instead; adjust the annotation and import when needed.
        """
        del request
        raise NotImplementedError("Implement availability discovery for NEW")

    # Optional: override _resolve_request(request) only for defaults or validation
    # that depend on multiple selectors. Static defaults belong in capabilities. The
    # base implementation returns the already-resolved request unchanged.
