from __future__ import annotations

import datetime as dt
import ftplib
import logging
import os
import tempfile
from abc import ABC, ABCMeta
from collections.abc import Mapping
from copy import deepcopy
from typing import Iterable, Optional, Sequence

import xarray as xr
from d3tools import spatial as sp
from d3tools import timestepping as ts
from d3tools.data import Dataset

from .core.completeness import destination_cases
from .core.errors import ProviderError, RequestValidationError
from .core.persistence import DatasetItemMapper, save_to_d3dataset
from .core.registry import DataSourceRegistry, data_source_registry
from .core.request import DownloadRequest
from .core.result import DownloadResult
from .core.source import DataSource
from .utils import HTTPTransport
from .utils.io import check_download, handle_missing


class MetaLegacyDownloader(ABCMeta):
    def __init__(cls, name, bases, attrs):
        super().__init__(name, bases, attrs)
        if not hasattr(cls, 'subclasses'):
            cls.subclasses = {}
        elif 'source' in attrs:
            cls.subclasses[attrs['source']] = cls


_UNSET = object()


class LegacyDownloader(ABC, metaclass=MetaLegacyDownloader):
    """Compatibility base for provider subclasses not yet migrated to `DataSource`.

    Legacy downloaders retain the timestep-oriented `_get_data_ts()` retrieval and
    direct destination-write lifecycle. New providers must implement `DataSource` and
    be selected through `DOORDownloader` instead of inheriting this class.
    """

    name = "DOOR_Downloader"
    default_options = {}

    single_temp_folder = False
    separate_vars = False
    def __init__(self) -> None:
        """Initialise logging without contacting the provider."""
        self.log = logging.getLogger("door." + self.name)

    ## CLASS METHODS FOR FACTORY
    @classmethod
    def from_options(
        cls,
        source: Mapping | str | None,
        *args,
        **kwargs,
    ) -> LegacyDownloader:
        """Build a downloader from a source name or configuration mapping.

        Args:
            source: Registered source name, downloader configuration mapping, or
                `None` when the class defines its own source.
            *args: Positional arguments forwarded to the selected downloader.
            **kwargs: Configuration values merged over a source mapping and forwarded
                to the selected downloader.

        Returns:
            Configured legacy downloader for the resolved source.

        Raises:
            TypeError: If `source` or the nested `options` value has an invalid type.
            ValueError: If no source is specified or the source is not registered.

        Note:
            The supplied mappings are not mutated. Bounds, destination, and runtime
            options are applied after the downloader is constructed.
        """
        if isinstance(source, Mapping):
            init_options = dict(source)
            init_options.update(kwargs)
            source = init_options.pop('source', None)
        elif isinstance(source, str) or source is None:
            init_options = kwargs.copy()
        else:
            raise TypeError("'source' must be a mapping, a string, or None")

        source = cls.get_source(source)
        if source is None:
            raise ValueError("No data source specified in downloader options")

        bdo = {}
        bdo['bounds'] = init_options.pop('bounds', None)
        bdo['destination'] = init_options.pop('destination', None)
        bdo['options'] = init_options.pop('options', None)
        
        if bdo['options'] is None:
            bdo['options'] = {}
        if not isinstance(bdo['options'], Mapping):
            raise TypeError("'options' must be a mapping")

        Subclass: 'LegacyDownloader' = cls.get_subclass(source)

        downloader = Subclass(*args, **init_options)
        downloader.set_bounds(bdo['bounds'])
        downloader.set_destination(bdo['destination'])
        downloader.set_options(bdo['options'])

        return downloader

    @classmethod
    def get_subclass(cls, source: str):
        source = cls.get_source(source)
        Subclass: 'LegacyDownloader' | None = cls.subclasses.get(source)
        if Subclass is None and isinstance(source, str):
            Subclass = next(
                (
                    subclass
                    for key, subclass in cls.subclasses.items()
                    if key.casefold() == source.casefold()
                ),
                None,
            )
        if Subclass is None:
            from .data_sources.registry import canonical_source, load_source

            source = canonical_source(source)
            Subclass = load_source(source)
        if Subclass is None:
            raise ValueError(f"Invalid data source: {source}")
        return Subclass
    
    @classmethod
    def get_source(cls, source: Optional[str] = None):
        if source is not None:
            return source
        elif hasattr(cls, 'source'):
            return cls.source

    def set_bounds(
        self,
        bounds: None | sp.BoundingBox | list[float] | tuple[float] | Dataset | str,
    ) -> None:
        """Configure the spatial bounds used by this downloader.

        Args:
            bounds: Existing d3tools bounding box, four-value sequence in
                left/bottom/right/top order, raster file path, d3tools dataset, or
                `None` to retain the currently configured bounds.

        Raises:
            TypeError: If `bounds` is not one of the supported forms.
            ValueError: If a coordinate sequence is malformed or bounds cannot be
                derived from a d3tools dataset.

        Note:
            Existing `BoundingBox` objects are retained by identity.
        """
        if bounds is None:
            return
        self.bounds = self._coerce_bounds(bounds)

    @staticmethod
    def _coerce_bounds(
        bounds: sp.BoundingBox | list[float] | tuple[float] | Dataset | str,
    ) -> sp.BoundingBox:
        """Return a bounding box for one supported configuration value."""
        if isinstance(bounds, sp.BoundingBox):
            return bounds
        elif isinstance(bounds, (list, tuple)):
            if len(bounds) != 4:
                raise ValueError("'bounds' must contain exactly four coordinates")
            try:
                return sp.BoundingBox(*bounds)
            except (TypeError, ValueError) as error:
                raise ValueError("Invalid bounding-box coordinates") from error
        elif isinstance(bounds, str):
            return sp.BoundingBox.from_file(bounds)
        elif isinstance(bounds, Dataset):
            try:
                return sp.BoundingBox.from_dataset(bounds)
            except Exception as error:
                raise ValueError("Could not derive bounds from the dataset") from error
        else:
            raise TypeError(
                "'bounds' must be a BoundingBox, four-value sequence, raster path, "
                "d3tools Dataset, or None"
            )

    def set_destination(
        self,
        destination: Dataset | Mapping | str | None,
    ) -> None:
        """Configure the d3tools dataset receiving downloaded data.

        Args:
            destination: Existing d3tools dataset, dataset configuration mapping,
                local path string, or `None` to retain the configured destination.

        Raises:
            TypeError: If `destination` is not one of the supported forms.

        Note:
            Existing `Dataset` objects are retained by identity. Mappings are copied
            before being passed to the d3tools dataset factory.
        """
        if destination is None:
            return
        self.destination = self._coerce_destination(destination)

    @staticmethod
    def _coerce_destination(
        destination: Dataset | Mapping | str,
    ) -> Dataset:
        """Return a d3tools dataset for one supported destination value."""
        if isinstance(destination, Dataset):
            return destination
        elif isinstance(destination, str):
            path = os.path.dirname(destination)
            filename = os.path.basename(destination)
            return Dataset.from_options({'path': path, 'filename': filename})
        elif isinstance(destination, Mapping):
            return Dataset.from_options(dict(destination))
        else:
            raise TypeError(
                "'destination' must be a d3tools Dataset, configuration mapping, "
                "path string, or None"
            )

    def get_data(self,
                 time_range: ts.TimeRange|Sequence[dt.datetime],
                 space_bounds:  Optional[sp.BoundingBox] = None,
                 destination: Optional[Dataset|dict|str] = None,
                 options:  Optional[dict] = None) -> None:
        """Download and persist data for a time range and spatial extent.

        Args:
            time_range: A d3tools time range or a non-empty sequence of datetimes.
                Datetime sequences are copied, sorted, and converted to a `TimeRange`
                spanning their earliest and latest values.
            space_bounds: Bounds for the requested data. `None` reuses bounds already
                configured on the downloader.
            destination: d3tools dataset or dataset configuration receiving downloaded
                data. `None` reuses an already configured destination.
            options: Runtime downloader option overrides.

        Raises:
            TypeError: If `time_range` is neither a `TimeRange` nor a sequence composed
                entirely of datetimes.
            ValueError: If a datetime sequence is empty or required bounds or destination
                configuration is unavailable.

        Note:
            A valid range that produces no source timesteps is logged and skipped.
        """
        # get options and check them against the default options
        time_range = self._check_get_data_args(time_range, space_bounds, destination, options)

        timesteps = self._get_timesteps(time_range)
        if not timesteps:
            self.log.warning(
                "No timesteps found from %s to %s; no data will be downloaded",
                time_range.start,
                time_range.end,
            )
            return

        self.log.info(f"Getting data from {time_range.start:%Y-%m-%d} to {time_range.end:%Y-%m-%d} ({len(timesteps)}{timesteps[0].unit}) and space bounds {self.bounds.bbox}")

        # sometimes it is convenient to download each variable separately, others it is better to download all the data at once
        if self.separate_vars:
            for variable in self.variables:
                self.variable = variable
                self._loop_timesteps_and_save_data(timesteps)
        else:
            self._loop_timesteps_and_save_data(timesteps)

    def _check_get_data_args(self,
                             time_range: ts.TimeRange|Sequence[dt.datetime],
                             space_bounds:  Optional[sp.BoundingBox] = None,
                             destination: Optional[Dataset|dict|str] = None,
                             options:  Optional[dict] = None) -> ts.TimeRange:
        """Validate runtime arguments and return a normalised time range."""
        time_range = self._normalize_time_range(time_range)

        # get options and check them against the default options
        if options is not None: 
            self.set_options(options)

        # set the space bounds
        self.set_bounds(space_bounds)
        # check if the space bounds are set
        if not hasattr(self, 'bounds'):
            raise ValueError('No space bounds specified')
        
        # set the destination
        self.set_destination(destination)
        # check if the destination is set
        if not hasattr(self, 'destination'):
            raise ValueError('No destination specified')
        
        return time_range

    @staticmethod
    def _normalize_time_range(
        time_range: ts.TimeRange | Sequence[dt.datetime],
    ) -> ts.TimeRange:
        """Convert supported time inputs to a d3tools time range."""
        if isinstance(time_range, ts.TimeRange):
            return time_range
        if isinstance(time_range, (str, bytes)) or not isinstance(time_range, Sequence):
            raise TypeError(
                "'time_range' must be a TimeRange or a non-empty sequence of datetimes"
            )
        if not time_range:
            raise ValueError("'time_range' sequence cannot be empty")
        if not all(isinstance(value, dt.datetime) for value in time_range):
            raise TypeError("'time_range' sequence must contain only datetimes")

        ordered_times = sorted(time_range)
        return ts.TimeRange(ordered_times[0], ordered_times[-1])
        
    def _loop_timesteps_and_save_data(self, timesteps: list[ts.TimeStep]) -> None:
        """Process timesteps using shared or per-timestep temporary storage.

        Args:
            timesteps: Source timesteps to retrieve and persist.

        Note:
            Temporary directories exist only for the duration of this method and are
            cleaned when processing succeeds or raises. Sources with
            `single_temp_folder = True` receive the same directory for every timestep;
            other sources receive one directory per timestep.
        """
        if self.single_temp_folder:
            with tempfile.TemporaryDirectory(ignore_cleanup_errors=True, dir=os.getenv('TMP')) as tmp_path:
                for timestep in timesteps:
                    self._get_and_save_data_ts(timestep, tmp_path)
        else:
            for timestep in timesteps:
                with tempfile.TemporaryDirectory(ignore_cleanup_errors=True, dir=os.getenv('TMP')) as tmp_path:
                    self._get_and_save_data_ts(timestep, tmp_path)

    def _get_and_save_data_ts(self,
                              timestep: ts.TimeStep,
                              tmp_path: str) -> None:
        """Retrieve, persist, and close every item for one source timestep.

        Args:
            timestep: Source timestep being processed. Individual items may provide a
                destination timestep in their tags without changing this source value.
            tmp_path: Temporary directory available to the source adapter.

        Note:
            Yielded tag mappings are copied before destination-only tags are removed.
            Every yielded data object is closed after its write attempt, including when
            the destination raises an exception. `None` and empty iterables are logged as
            missing data.
        """
        data_struct = self._get_data_ts(timestep, self.bounds, tmp_path)
        if data_struct is None:
            self.log.warning(f'No data found for timestep {timestep}')
            return

        data_written = False
        for data, item_tags in data_struct:
            data_written = True
            tags = dict(item_tags or {})
            write_timestep = tags.pop('timestep', timestep)
            try:
                self.destination.write_data(data, write_timestep, **tags)
            finally:
                data.close()

            tags_str = ', '.join(f'{k}={v}' for k, v in tags.items())
            msg0 = f"Data for {write_timestep}"
            msg2 = f" saved to {self.destination.get_key(write_timestep, **tags)}"
            msg1 = f" [{tags_str}]" if tags_str else ""
            self.log.info(msg0 + msg1 + msg2)

        if not data_written:
            self.log.warning(f'No data found for timestep {timestep}')

    def _get_data_ts(
        self,
        timestep: ts.TimeStep,
        space_bounds: sp.BoundingBox,
        tmp_path: str,
    ) -> Iterable[tuple[xr.DataArray, dict]]:
        """Retrieve data for one timestep.

        Args:
            timestep: Source timestep to retrieve.
            space_bounds: Requested spatial extent.
            tmp_path: Temporary directory available for downloads and processing.

        Yields:
            Pairs containing an xarray data object and destination tags.
        """
        raise NotImplementedError

    def get_last_published_ts(self) -> ts.TimeStep:
        """
        Get the last timestep available in the downloader.
        """
        raise NotImplementedError

    def _get_timesteps(self, time_range: ts.TimeRange) -> list[ts.TimeStep]:
        """
        Get the timesteps to download, assuming.
        """
        if hasattr(self, 'ts_per_year'):
            return time_range.get_timesteps_from_tsnumber(self.ts_per_year)
        elif hasattr(self, 'frequency') or hasattr(self, 'freq'):
            self.freq = getattr(self, 'frequency', None) or self.freq
        else:
            raise ValueError('No frequency or ts_per_year attribute found')

        freq = self.freq.lower()
        if freq in ['d', 'days', 'day', 'daily']:
            return time_range.days
        elif freq in ['t', 'dekads', 'dekad', 'dekadly', '10-day', '10-days']:
            return time_range.dekads
        elif freq in ['m', 'months', 'month', 'monthly']:
            return time_range.months
        elif freq in ['y', 'years', 'year', 'yearly', 'a', 'annual']:
            return time_range.years
        elif freq in ['8-days', '8day', '8dayly', '8-day', 'viirs']:
            return time_range.viirstimes
        elif freq in ['h', 'hours', 'hour', 'hourly']:
            return time_range.hours
        else:
            raise ValueError(f'Frequency {freq} not supported')

    @staticmethod
    def _copy_option_value(value):
        """Copy option containers while retaining built dataset-like objects."""
        if hasattr(value, 'get_key'):
            return value
        if isinstance(value, dict):
            return {
                key: LegacyDownloader._copy_option_value(item)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [LegacyDownloader._copy_option_value(item) for item in value]
        if isinstance(value, tuple):
            return tuple(LegacyDownloader._copy_option_value(item) for item in value)
        if isinstance(value, set):
            return {LegacyDownloader._copy_option_value(item) for item in value}
        return deepcopy(value)

    def check_options(self, options: Optional[Mapping] = None) -> dict:
        """Merge downloader options with independent copies of their defaults.

        Args:
            options: User overrides. Unknown keys are ignored with a warning. `None`
                selects the complete default configuration.

        Returns:
            A new dictionary containing copied defaults and accepted overrides. Nested
            containers are copied, while built dataset-like workflow objects exposing
            `get_key()` retain their identity.

        Raises:
            TypeError: If `options` is not a mapping or `None`.

        Note:
            Neither `default_options` nor the supplied mapping is mutated.
        """
        checked = {
            key: self._copy_option_value(value)
            for key, value in self.default_options.items()
        }
        if options is None:
            return checked
        if not isinstance(options, Mapping):
            raise TypeError("'options' must be a mapping or None")

        for key, value in options.items():
            if key not in self.default_options:
                self.log.warning(f'Unknown option {key} will be ignored')
                continue
            checked[key] = self._copy_option_value(value)

        return checked

    def set_options(self, options: Optional[Mapping] = None) -> None:
        """Validate options and apply them to this downloader.

        Args:
            options: User overrides merged with the downloader defaults. `None` applies
                fresh copies of all defaults.

        Raises:
            TypeError: If `options` is not a mapping or `None`.

        Note:
            This method sets one instance attribute per accepted option. If `variables`
            is present, it also delegates variable validation and normalisation to
            `set_variables()`.
        """
        checked = self.check_options(options)
        for key, value in checked.items():
            setattr(self, key, value)
        
        if 'variables' in checked:
            variables = checked['variables']
            self.set_variables(variables)

    def set_product(self, product: str) -> None:
        """Select a product and apply an independent copy of its metadata.

        Args:
            product: Product name. Matching is case-insensitive.

        Raises:
            TypeError: If `product` is not a string.
            ValueError: If the product is not present in `available_products`.

        Note:
            Validation happens before instance state is changed. Product metadata is
            copied so runtime changes cannot mutate the class-level catalogue.
        """
        if not isinstance(product, str):
            raise TypeError("'product' must be a string")

        normalized_product = product.lower()
        if normalized_product not in self.available_products:
            available = ", ".join(self.available_products)
            raise ValueError(
                f"Product {product} not available. Choose one of: {available}"
            )

        product_options = {
            key: self._copy_option_value(value)
            for key, value in self.available_products[normalized_product].items()
        }
        self.product = normalized_product
        for key, value in product_options.items():
            setattr(self, key, value)

    def set_variables(self, variables: Sequence[str] | str | None) -> None:
        """Select variables from the active product catalogue.

        Args:
            variables: Variable name, sequence of names, or `None` to select every
                available variable.

        Raises:
            TypeError: If `variables` is not a string, a sequence of strings, or
                `None`.
            ValueError: If the selection is empty or contains unavailable variables.

        Note:
            Selected metadata is copied so runtime changes cannot mutate
            `available_variables`.
        """
        available_variables = self.available_variables
        if hasattr(self, 'product') and self.product in available_variables:
            available_variables = available_variables[self.product]

        if variables is None:
            requested_variables = list(available_variables)
        elif isinstance(variables, str):
            requested_variables = [variables]
        elif isinstance(variables, Sequence) and not isinstance(variables, bytes):
            requested_variables = list(variables)
        else:
            raise TypeError(
                "'variables' must be a string, a sequence of strings, or None"
            )

        if not requested_variables:
            raise ValueError("'variables' cannot be empty")
        if not all(isinstance(variable, str) for variable in requested_variables):
            raise TypeError("'variables' must contain only strings")

        invalid_variables = [
            variable
            for variable in requested_variables
            if variable not in available_variables
        ]
        if invalid_variables:
            invalid = ", ".join(invalid_variables)
            available = ", ".join(available_variables)
            raise ValueError(
                f"Variables not available: {invalid}. Choose from: {available}"
            )

        if isinstance(available_variables, Mapping):
            selected_variables = {
                variable: self._copy_option_value(available_variables[variable])
                for variable in requested_variables
            }
        else:
            selected_variables = {
                variable: variable for variable in requested_variables
            }

        self.variables = selected_variables

    def get_last_ts(
        self,
        **kwargs,
    ) -> tuple[ts.TimeStep | ts.TimeRange, ts.TimeStep | None]:
        """Return source availability and complete destination availability.

        Args:
            **kwargs: Additional catalogue filters forwarded to destination lookups.

        Returns:
            A pair containing the source's last published timestep or range and the
            earliest last timestep found across every configured variable,
            aggregation, and tile. The destination value is `None` when any required
            combination has no data.
        """
        
        last_ts_output = None

        if hasattr(self, 'variables'):
            if isinstance(self.variables, list):
                variables = self.variables
            elif isinstance(self.variables, dict):
                variables = list(self.variables.keys())
        else:
            variables = ['__var__']

        tiles = self.destination.tile_names
        if tiles is None:
            tiles = ['__tile__']

        for i, variable in enumerate(variables):
            if variable == '__var__':
                agg_methods = self.agg_method if hasattr(self, 'agg_method') else ['__agg_method__']
            else:
                agg_methods = self.agg_method[i] if hasattr(self, 'agg_method') else ['__agg_method__']
            if not isinstance(agg_methods, list):
                agg_methods = [agg_methods]

            for agg_method in agg_methods:
                for tile in tiles:
                    case = {'variable': variable, 'tile': tile, 'agg_method': agg_method}
                    now = None if last_ts_output is None else last_ts_output.end + dt.timedelta(days = 1)
                    output = self.destination.get_last_ts(now = now, **case, **kwargs)
                    if output is not None:
                        last_ts_output = output if last_ts_output is None else min(output, last_ts_output)
                    else:
                        return self.get_last_published_ts(), None
                         
        last_ts_input = self.get_last_published_ts()
        return last_ts_input, last_ts_output

    #TODO: this is a bit of an akward spot to put this, but it is used by all forecast downloaders, so it makes some sense to have it here
    def postprocess_forecast(self, ds: xr.Dataset, space_bounds: sp.BoundingBox) -> None:
        """
        Postprocess the forecast data.
        """
        # Drop existing time dimension (it refers to issue forecast time)
        ds = ds.drop_vars("time", errors='ignore')

        # Assign new time dimension and rename spatial coordinates
        ds = ds.assign_coords({self.frc_dims["time"]: self.frc_time_range}).rename({v: k for k, v in self.frc_dims.items()})

        # Crop with bounding box
        ds = sp.crop_to_bb(ds, space_bounds)

        # If lat is a decreasing vector, flip it and the associated variables vertically
        if ds.lat.values[0] > ds.lat.values[-1]:
            print(" --> WARNING! Latitude is decreasing, flip it and the associated variables vertically!")
            ds = ds.reindex(lat=ds.lat[::-1])
            for var in ds.data_vars:
                ds[var] = ds[var].reindex(lat=ds.lat[::-1])

        # Drop unused variables
        ds = ds.drop(["valid_time", "step", "surface", "heightAboveGround"], errors='ignore')
        ds["lat"].attrs["units"] = "degrees_north"
        ds["lon"].attrs["units"] = "degrees_east"

        return ds

class URLDownloader(LegacyDownloader):
    """
    Downloader for data from a URL.
    This typer of downloader is useful for data that can be downloaded from a URL.
    It allows to specify a URL template with placeholders for various parameters (as keyword arguments).
    """

    name = "URL_Downloader"

    def __init__(
        self,
        url_blank: str,
        protocol: str = 'http',
        *,
        transport: HTTPTransport | None = None,
    ) -> None:

        self.url_blank = url_blank
        if protocol.lower() not in ['http', 'https']:
            raise ValueError(f'Protocol {protocol} not supported')
        else:
            self.protocol = protocol.lower()

        self._http_transport = HTTPTransport() if transport is None else transport
        self._owns_http_transport = transport is None
        super().__init__()

    def close(self) -> None:
        """Close the HTTP session owned by this downloader."""
        if self._owns_http_transport:
            self._http_transport.close()

    def format_url(self, **kwargs) -> str:
        """
        Format the URL with the specified parameters.
        """
        return self.url_blank.format(**kwargs)

    def download(self, destination: str, min_size: float = None, missing_action: str = 'error',
                 **kwargs) -> bool:
        """
        Downloads data from url
        Eventually check file size to avoid empty files
        """
        auth = kwargs.pop("auth", None)

        url = self.format_url(**kwargs)
        self.log.info(f"Downloading file from {url}")
        try:
            self._http_transport.download(
                url,
                destination,
                auth=auth,
                min_size=None if min_size is None else int(min_size),
            )
        except (ProviderError, OSError) as e:
            handle_missing(missing_action, kwargs)
            self.log.debug(f'Error downloading {url}: {e}')
            return False

        success_flag, success_msg = check_download(destination, min_size, missing_action)
        if success_flag > 0:
            handle_missing(missing_action, kwargs)
            self.log.debug(f'Error downloading file from {url}: {success_msg}')
            return False

        return True

class FTPDownloader(LegacyDownloader):
    """
    Downloader for data from an FTP server via FTP or SFTP.
    This typer of downloader is useful for data that can be downloaded from an FTP server.
    It allows to specify a URL template with placeholders for various parameters (as keyword arguments).
    """

    name = "FTP_Downloader"

    def __init__(self, host: str, port: int = 21, protocol: str = 'ftp', user: str = 'anonymous', password: str = 'anonymous') -> None:
        if protocol.lower() not in ['ftp', 'sftp']:
            raise ValueError(f'Protocol {protocol} not supported')
        self.protocol = protocol.lower()
        
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.client = None
        self.transport = None
        super().__init__()

    def connect(self) -> None:
        """Open the configured FTP or SFTP connection if it is not already open.

        Raises:
            ModuleNotFoundError: If SFTP is selected without the `sftp` extra.
            OSError: If the remote connection or authentication fails.

        Note:
            Construction never opens a connection. Callers may use the downloader as a
            context manager or call `close()` explicitly after one or more operations.
        """
        if getattr(self, "client", None) is not None:
            return
        if self.protocol == 'sftp':
            try:
                import paramiko
            except ModuleNotFoundError as error:
                raise ModuleNotFoundError(
                    "SFTP support requires 'pip install cima-door[sftp]'",
                    name=error.name,
                ) from error
            self.transport = paramiko.Transport((self.host, self.port))
            self.transport.connect(username=self.user, password=self.password)
            self.client = paramiko.SFTPClient.from_transport(self.transport)
        elif self.protocol == 'ftp':
            self.client = ftplib.FTP()
            self.client.connect(self.host, self.port)
            self.client.login(self.user, self.password)

    def close(self) -> None:
        """Close the active client and transport, if any."""
        if self.client is not None:
            try:
                self.client.close()
            except Exception as e:
                self.log.debug(f'Error closing {self.protocol} client: {e}')
            finally:
                self.client = None

        if getattr(self, "transport", None) is not None:
            try:
                self.transport.close()
            except Exception as e:
                self.log.debug(f'Error closing {self.protocol} transport: {e}')
            finally:
                self.transport = None

    def __enter__(self):
        """Open the connection and return this downloader."""
        self.connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        """Close the connection when leaving a context manager."""
        self.close()

    def __del__(self):
        """Best-effort fallback for legacy callers that do not close the downloader."""
        self.close()
        
    def download(self, blank_path, destination: str, min_size: float = None, missing_action: str = 'error', **kwargs) -> bool:
        """
        Downloads data from FTP or SFTP server.
        Eventually check file size to avoid empty files.
        """

        url = blank_path.format(**kwargs)

        try:
            self.connect()
            if self.protocol == 'sftp':
                self.client.get(url, destination)
            elif self.protocol == 'ftp':
                with open(destination, 'wb') as f:
                    self.client.retrbinary(f'RETR {url}', f.write)
        except Exception as e:
            handle_missing(missing_action, kwargs)
            self.log.debug(f'Error downloading {url} via {self.protocol}: {e}')
            return False

        success_flag, success_msg = check_download(destination, min_size, missing_action)
        if success_flag > 0:
            handle_missing(missing_action, kwargs)
            self.log.debug(f'Error downloading file from {url}: {success_msg}')
            return False

        return True

    def check_data(self, blank_path,  **kwargs) -> bool:
        """
        Check if the data is available on the FTP or SFTP server.
        This method can be used to check if the data is available before downloading it.
        """
        url = blank_path.format(**kwargs)
        self.connect()
        if self.protocol == 'ftp':
            # For FTP, we can use the 'nlst' command to check if the file exists
            if len(self.client.nlst(url)) > 0:
                return True
        elif self.protocol == 'sftp':
            try:
                self.client.stat(url)
                return True
            except Exception as e:
                pass
        return False
                
class APIDownloader(LegacyDownloader):
    """
    Downloader for data from an API.
    This typer of downloader is useful for data that can be downloaded from an API.
    Once and API client is specified, it uses a dict to send a request.
    """

    name = "API_Downloader"

    def __init__(self, client=None) -> None:
        self._client = client
        super().__init__()

    def _get_client(self):
        """Return the configured API client, creating it in a subclass if needed."""
        if self._client is None:
            raise RuntimeError("No API client has been configured")
        return self._client

    def download(self, destination: str, min_size: float = None, missing_action: str = 'error', **kwargs) -> bool:
        """
        Downloads data from the CDS API based on the request.
        dataset: the name of the dataset to download from
        request: a dictionary with the request parameters
        output: the name of the output file
        """
        # send request to the client (this works for ecmwf and cdsapi, not sure how generalisable it is)
        try:
            output = self._get_client().retrieve(**kwargs)
            self.log.debug(f'Output: {output}')
        except Exception as e:
            handle_missing(missing_action, kwargs)
            self.log.debug(f'Error downloading data: {e}')
            return False

        success_flag, success_msg = check_download(destination, min_size, missing_action)
        if success_flag > 0:
            handle_missing(missing_action, kwargs)
            self.log.debug(f'Error downloading data: {success_msg}')
            return False

        return True
    
    def retrieve(self, **kwargs):
        return self._get_client().retrieve(**kwargs)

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
        temporal_frequency: str | None = None,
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
            variables: Optional variables retained as request defaults.
            bounds: Optional spatial bounds retained as a request default.
            destination: Optional d3tools destination used by persistence calls.
            temporal_frequency: Optional output frequency retained as a request default.
            aggregations: Optional variable-to-aggregation defaults.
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
            "temporal_frequency": temporal_frequency,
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
        init_options = cls._new_contract_registry.translate_configuration(
            canonical_source,
            init_options,
        )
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
            self.bounds = self._coerce_bounds(bounds)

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
            merged.update(
                {key: cls._copy_option_value(value) for key, value in overrides.items()}
            )
        return merged

    def build_request(
        self,
        time_range: ts.TimeRange | Sequence[dt.datetime],
        space_bounds: sp.BoundingBox | list[float] | tuple[float] | Dataset | str | None = None,
        *,
        product=_UNSET,
        variables=_UNSET,
        temporal_frequency=_UNSET,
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
            variables: Optional call-specific variable sequence.
            temporal_frequency: Optional call-specific output frequency.
            aggregations: Temporal aggregation overrides merged by variable.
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
            getattr(self, "bounds", None)
            if space_bounds is None
            else self._coerce_bounds(space_bounds)
        )
        selected_product = (
            self._request_defaults["product"] if product is _UNSET else product
        )
        selected_variables = (
            self._request_defaults["variables"] if variables is _UNSET else variables
        )
        if selected_variables is None:
            raise RequestValidationError("'variables' must be configured")
        selected_frequency = (
            self._request_defaults["temporal_frequency"]
            if temporal_frequency is _UNSET
            else temporal_frequency
        )
        return DownloadRequest(
            product=selected_product,
            variables=self._copy_option_value(selected_variables),
            time=normalized_time,
            bounds=bounds,
            temporal_frequency=selected_frequency,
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

    def fetch(
        self,
        time_range: ts.TimeRange | Sequence[dt.datetime],
        space_bounds: sp.BoundingBox | list[float] | tuple[float] | Dataset | str | None = None,
        *,
        product=_UNSET,
        variables=_UNSET,
        temporal_frequency=_UNSET,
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
            temporal_frequency: Optional call-specific output frequency.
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
            temporal_frequency=temporal_frequency,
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
        result = self.fetch(time_range, space_bounds, options=options)
        save_to_d3dataset(result, resolved_destination, self._dataset_mapper)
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
        last_ts_input = source.get_last_published_ts()
        availability_range = ts.TimeRange(last_ts_input.start, last_ts_input.end)
        request = source.source_capabilities().resolve_request(
            self.build_request(availability_range)
        )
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
