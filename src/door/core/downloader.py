"""Provider-independent facade and legacy configuration router."""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Mapping, Sequence

from d3tools import spatial as sp
from d3tools import timestepping as ts
from d3tools.data import Dataset

from ..base_downloaders import LegacyDownloader
from ._download_logging import DownloadLogObserver, log_request
from .completeness import destination_cases
from .errors import RequestValidationError
from .persistence import DatasetItemMapper, save_to_d3dataset
from .registry import DataSourceRegistry, data_source_registry
from .representation import DataRepresentation
from .request import DownloadRequest
from .result import DownloadResult
from .source import DataSource

_UNSET = object()


class DOORDownloader:
    """Composition facade for provider-independent DOOR data sources.

    Direct construction always selects a source registered in `DataSourceRegistry`.
    `from_options()` additionally acts as the workflow compatibility factory: it
    returns this facade for migrated sources and a `LegacyDownloader` subclass for
    sources that have not yet migrated.
    """

    name = "DOOR_Downloader"
    _new_contract_registry = data_source_registry

    def __init__(
        self,
        *,
        source: str,
        source_registry: DataSourceRegistry | None = None,
        product: str | None = None,
        variables: Sequence[str] | None = None,
        bounds: sp.BoundingBox | list[float] | tuple[float] | Dataset | str | None = None,
        destination: Dataset | Mapping | str | None = None,
        resolution: str | int | float | None = None,
        temporal_frequency: str | None = None,
        representation: DataRepresentation | str = DataRepresentation.SEPARATE,
        aggregations: Mapping | None = None,
        qualifiers: Mapping | None = None,
        options: Mapping | None = None,
        mapper: DatasetItemMapper | None = None,
    ) -> None:
        """Create a lazily resolved provider-independent facade.

        Args:
            source: Registered new-contract source key or alias.
            source_registry: Registry used to resolve `source`. Defaults to the shared
                provider-independent registry.
            product: Optional source product retained as a request default.
            variables: Optional variables retained as request defaults. When omitted,
                requests select every variable advertised by their selected product.
            bounds: Optional spatial bounds retained as a request default.
            destination: Optional d3tools destination used by persistence calls.
            resolution: Optional output grid resolution retained as a request default.
            temporal_frequency: Optional output frequency retained as a request default.
            representation: Default result representation.
            aggregations: Optional variable-to-aggregation defaults. Each value may
                select one method or a sequence of methods.
            qualifiers: Optional identity qualifier defaults.
            options: Optional operational option defaults.
            mapper: Optional item-to-destination mapping used by `get_data()`.

        Raises:
            TypeError: If the registry, mappings, or destination are invalid.
            ValueError: If `source` is not registered or bounds are invalid.

        Note:
            Construction does not create the selected `DataSource`, authenticate, or
            contact its provider. Caller-owned default containers are copied.
        """
        self.log = logging.getLogger("door." + self.name)
        self._data_source = None
        self._data_source_registry = source_registry or self._new_contract_registry
        if not isinstance(self._data_source_registry, DataSourceRegistry):
            raise TypeError("'source_registry' must be a DataSourceRegistry or None")
        self._contract_source = self._data_source_registry.canonical_source(source)
        if qualifiers is not None and not isinstance(qualifiers, Mapping):
            raise TypeError("'qualifiers' must be a mapping or None")
        if aggregations is not None and not isinstance(aggregations, Mapping):
            raise TypeError("'aggregations' must be a mapping or None")
        if options is not None and not isinstance(options, Mapping):
            raise TypeError("'options' must be a mapping or None")
        self._request_defaults = {
            "product": product,
            "variables": self._copy_option_value(variables),
            "bounds": None,
            "resolution": resolution,
            "temporal_frequency": temporal_frequency,
            "representation": representation,
            "aggregations": self._copy_option_value(aggregations or {}),
            "qualifiers": self._copy_option_value(qualifiers or {}),
            "options": self._copy_option_value(options or {}),
        }
        self._dataset_mapper = mapper
        self.set_bounds(bounds)
        self.set_destination(destination)

    @classmethod
    def from_options(
        cls,
        source: Mapping | str | None,
        *args,
        **kwargs,
    ) -> DOORDownloader | LegacyDownloader:
        """Build a new facade or route an unmigrated source to its legacy class.

        Args:
            source: Registered source name or complete downloader configuration.
            *args: Positional arguments forwarded only to a legacy downloader.
            **kwargs: Values merged over a configuration mapping.

        Returns:
            A `DOORDownloader` for a migrated source, otherwise the selected
            `LegacyDownloader` subclass instance.

        Raises:
            TypeError: If configuration values have invalid types.
            ValueError: If no source is specified or the source is unknown.

        Note:
            Direct `DOORDownloader(...)` construction never returns a legacy object;
            compatibility routing occurs only through this factory method.
        """
        if isinstance(source, Mapping):
            init_options = dict(source)
            init_options.update(kwargs)
            source_name = init_options.pop("source", None)
        elif isinstance(source, str) or source is None:
            source_name = source
            init_options = kwargs.copy()
        else:
            raise TypeError("'source' must be a mapping, a string, or None")
        if source_name is None:
            raise ValueError("No data source specified in downloader options")

        try:
            canonical_source = cls._new_contract_registry.canonical_source(source_name)
        except ValueError:
            legacy_options = {"source": source_name, **init_options}
            return LegacyDownloader.from_options(legacy_options, *args)
        if args:
            raise TypeError("positional arguments are supported only by legacy sources")
        return cls(source=canonical_source, **init_options)

    def _resolve_data_source(self) -> DataSource:
        """Return the selected adapter, constructing it on first use."""
        if self._data_source is None:
            self._data_source = self._data_source_registry.create(self._contract_source)
        return self._data_source

    @staticmethod
    def _copy_option_value(value):
        """Copy option containers while retaining built dataset-like objects."""
        return LegacyDownloader._copy_option_value(value)

    @staticmethod
    def _normalize_time_range(
        time_range: ts.TimeRange | Sequence[dt.datetime],
    ) -> ts.TimeRange:
        """Convert supported time inputs to a d3tools time range."""
        return LegacyDownloader._normalize_time_range(time_range)

    @staticmethod
    def _coerce_bounds(
        bounds: sp.BoundingBox | list[float] | tuple[float] | Dataset | str,
    ) -> sp.BoundingBox:
        """Return a bounding box for one supported configuration value."""
        return LegacyDownloader._coerce_bounds(bounds)

    @staticmethod
    def _coerce_destination(destination: Dataset | Mapping | str) -> Dataset:
        """Return a d3tools dataset for one supported destination value."""
        return LegacyDownloader._coerce_destination(destination)

    def set_bounds(
        self,
        bounds: sp.BoundingBox | list[float] | tuple[float] | Dataset | str | None,
    ) -> None:
        """Set retained facade bounds from one supported value.

        Args:
            bounds: Bounding box, four coordinates, raster path, d3tools dataset, or
                `None` to retain existing bounds.
        """
        if bounds is not None:
            resolved = self._coerce_bounds(bounds)
            self.bounds = resolved
            self._request_defaults["bounds"] = resolved

    def set_destination(self, destination: Dataset | Mapping | str | None) -> None:
        """Set the retained d3tools destination from one supported value.

        Args:
            destination: Dataset, dataset configuration, path, or `None` to retain the
                existing destination.
        """
        if destination is not None:
            self.destination = self._coerce_destination(destination)

    @classmethod
    def _merge_request_mapping(
        cls,
        name: str,
        defaults: Mapping,
        overrides: Mapping | None,
    ) -> dict:
        """Copy and merge one retained request mapping."""
        if overrides is not None and not isinstance(overrides, Mapping):
            raise TypeError(f"'{name}' must be a mapping or None")
        merged = cls._copy_option_value(defaults)
        if overrides is not None:
            merged.update({key: cls._copy_option_value(value) for key, value in overrides.items()})
        return merged

    def build_request(
        self,
        time_range: ts.TimeRange | Sequence[dt.datetime],
        space_bounds: sp.BoundingBox | list[float] | tuple[float] | Dataset | str | None = None,
        *,
        product=_UNSET,
        variables=_UNSET,
        resolution=_UNSET,
        temporal_frequency=_UNSET,
        representation=_UNSET,
        aggregations: Mapping | None = None,
        qualifiers: Mapping | None = None,
        options: Mapping | None = None,
    ) -> DownloadRequest:
        """Build an immutable request from facade defaults and call overrides.

        Scalar selectors replace retained defaults. Qualifier and operational option
        mappings merge by key, with call values taking precedence. Call-specific bounds
        do not replace retained facade bounds.

        Args:
            time_range: d3tools time range or non-empty datetime sequence.
            space_bounds: Optional call-specific bounds.
            product: Optional call-specific product, including an explicit `None`.
            variables: Optional call-specific variable sequence. If neither the call
                nor facade defaults provide one, all variables from the selected
                product capabilities are used.
            resolution: Optional call-specific output grid resolution.
            temporal_frequency: Optional call-specific output frequency.
            representation: Optional call-specific result representation.
            aggregations: Temporal aggregation overrides merged by variable. Each
                value may select one method or a sequence of methods.
            qualifiers: Identity qualifier overrides.
            options: Operational option overrides.

        Returns:
            A new immutable provider-bound request.

        Raises:
            TypeError: If input containers or supported configuration forms are invalid.
            ValueError: If a datetime sequence or bounds value is invalid.
            RequestValidationError: If required request fields are absent or invalid.
        """
        normalized_time = self._normalize_time_range(time_range)
        bounds = (
            self._request_defaults["bounds"]
            if space_bounds is None
            else self._coerce_bounds(space_bounds)
        )
        selected_product = self._request_defaults["product"] if product is _UNSET else product
        selected_variables = (
            self._request_defaults["variables"] if variables is _UNSET else variables
        )
        if selected_variables is None:
            selected_variables = self._default_variables(selected_product)
        selected_frequency = (
            self._request_defaults["temporal_frequency"]
            if temporal_frequency is _UNSET
            else temporal_frequency
        )
        selected_resolution = (
            self._request_defaults["resolution"] if resolution is _UNSET else resolution
        )
        selected_representation = (
            self._request_defaults["representation"] if representation is _UNSET else representation
        )
        return DownloadRequest(
            product=selected_product,
            variables=self._copy_option_value(selected_variables),
            time=normalized_time,
            bounds=bounds,
            resolution=selected_resolution,
            temporal_frequency=selected_frequency,
            representation=selected_representation,
            aggregations=self._merge_request_mapping(
                "aggregations", self._request_defaults["aggregations"], aggregations
            ),
            qualifiers=self._merge_request_mapping(
                "qualifiers", self._request_defaults["qualifiers"], qualifiers
            ),
            options=self._merge_request_mapping(
                "options", self._request_defaults["options"], options
            ),
        )

    def _default_variables(self, product: str | None) -> tuple[str, ...]:
        """Return every variable advertised by the selected product."""
        capabilities = self._resolve_data_source().source_capabilities()
        if product is None:
            matches = [value for value in capabilities.products if value.default]
            if not matches:
                raise RequestValidationError(
                    f"source '{capabilities.source}' requires an explicit product"
                )
        else:
            if not isinstance(product, str) or not product.strip():
                raise RequestValidationError("'product' must be a non-empty string or None")
            matches = [
                value
                for value in capabilities.products
                if value.name is not None and value.name.casefold() == product.casefold()
            ]
            if not matches:
                raise RequestValidationError(
                    f"unsupported product for '{capabilities.source}': {product}"
                )
        return matches[0].variables

    def fetch(
        self,
        time_range: ts.TimeRange | Sequence[dt.datetime],
        space_bounds: sp.BoundingBox | list[float] | tuple[float] | Dataset | str | None = None,
        *,
        product=_UNSET,
        variables=_UNSET,
        resolution=_UNSET,
        temporal_frequency=_UNSET,
        representation=_UNSET,
        aggregations: Mapping | None = None,
        qualifiers: Mapping | None = None,
        options: Mapping | None = None,
    ) -> DownloadResult:
        """Build a request and return its caller-owned streaming provider result.

        Args:
            time_range: d3tools time range or non-empty datetime sequence.
            space_bounds: Optional call-specific bounds.
            product: Optional call-specific product, including an explicit `None`.
            variables: Optional call-specific variable sequence.
            resolution: Optional call-specific output grid resolution.
            temporal_frequency: Optional call-specific output frequency.
            representation: Optional call-specific result representation.
            aggregations: Temporal aggregation overrides merged by variable.
            qualifiers: Identity qualifier overrides.
            options: Operational option overrides.

        Returns:
            An open single-pass result. The caller owns its context and cleanup.

        Raises:
            RequestValidationError: If request or capability validation fails.
            UnsupportedSelectionError: If temporal or spatial selectors are
                unsupported.
            ProviderError: If the provider fails while preparing the result.

        Note:
            Fetching does not require, inspect, or write a destination.
        """
        request = self.build_request(
            time_range,
            space_bounds,
            product=product,
            variables=variables,
            resolution=resolution,
            temporal_frequency=temporal_frequency,
            representation=representation,
            aggregations=aggregations,
            qualifiers=qualifiers,
            options=options,
        )
        return self._resolve_data_source().fetch(request)

    def get_data(
        self,
        time_range: ts.TimeRange | Sequence[dt.datetime],
        space_bounds: sp.BoundingBox | None = None,
        destination: Dataset | Mapping | str | None = None,
        options: Mapping | None = None,
    ) -> None:
        """Fetch and persist data while retaining the workflow `None` return.

        Args:
            time_range: d3tools time range or non-empty datetime sequence.
            space_bounds: Optional call-specific bounds.
            destination: Optional call-specific destination. The retained destination is
                used when omitted.
            options: Operational option overrides.

        Raises:
            ValueError: If no destination is configured.
            ProviderError: If provider retrieval fails.
            PersistenceError: If mapping, writing, or payload cleanup fails.
        """
        resolved_destination = (
            getattr(self, "destination", None)
            if destination is None
            else self._coerce_destination(destination)
        )
        if resolved_destination is None:
            raise ValueError("No destination specified")
        request = self.build_request(
            time_range,
            space_bounds,
            options=options,
        )
        source = self._resolve_data_source()
        result = self.fetch(time_range, space_bounds, options=options)
        resolved_request = getattr(result, "_resolved_request", None)
        if resolved_request is None:
            resolved_request = source.resolve_request(request)
        capabilities = source.source_capabilities()
        log_request(self.log, resolved_request, capabilities=capabilities)
        observer = DownloadLogObserver(
            resolved_destination,
            resolved_request,
            capabilities,
            self.log,
        )
        result.add_event_observer(observer)
        try:
            save_to_d3dataset(result, observer, self._dataset_mapper)
        except Exception as error:
            observer.log_failure(error)
            raise
        return None

    def get_last_ts(self, **kwargs) -> tuple[ts.TimeStep | ts.TimeRange, ts.TimeStep | None]:
        """Return provider availability and complete destination availability.

        Args:
            **kwargs: Additional filters forwarded to destination lookups.

        Returns:
            Provider availability and the earliest last output across every required
            destination identity case. The destination value is `None` if any case is
            absent.

        Raises:
            ValueError: If no destination is configured.
            ProviderError: If live provider availability discovery fails.
        """
        source = self._resolve_data_source()
        reference_time = dt.datetime.now()
        default_request = self.build_request(ts.TimeRange(reference_time, reference_time))
        resolved_request = source.resolve_request(default_request)
        last_ts_input = source.get_last_published_ts(resolved_request)
        availability_range = ts.TimeRange(last_ts_input.start, last_ts_input.end)
        request = source.resolve_request(self.build_request(availability_range))
        if not hasattr(self, "destination"):
            raise ValueError("No destination specified")
        outputs = [
            self.destination.get_last_ts(**case, **kwargs)
            for case in destination_cases(request, self.destination)
        ]
        if any(output is None for output in outputs):
            return last_ts_input, None
        return last_ts_input, min(outputs)


Downloader = DOORDownloader
