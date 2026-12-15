"""Lazy registry for provider-independent data sources."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass

from .errors import ConfigurationError
from .source import DataSource

DataSourceFactory = Callable[[], DataSource]
DataSourceLoader = Callable[[], type[DataSource] | DataSourceFactory]
ConfigurationTranslator = Callable[[Mapping[str, object]], Mapping[str, object]]


@dataclass(frozen=True, slots=True)
class _Registration:
    canonical: str
    loader: DataSourceLoader
    configuration_translator: ConfigurationTranslator | None


class DataSourceRegistry:
    """Resolve source keys and aliases without importing unrelated providers.

    Loaders are called only when their source is selected. Registration stores routing
    metadata without importing or constructing the source. When a loader returns a
    `DataSource` class, selection verifies its canonical capability key before
    construction.
    """

    def __init__(self) -> None:
        """Create an empty registry."""
        self._registrations: dict[str, _Registration] = {}
        self._names: dict[str, str] = {}

    def register(
        self,
        source: str,
        loader: DataSourceLoader,
        *,
        aliases: tuple[str, ...] = (),
        configuration_translator: ConfigurationTranslator | None = None,
    ) -> None:
        """Register a lazy source loader under its capability keys.

        Args:
            source: Canonical public source key.
            loader: Zero-argument callable returning a `DataSource` class or factory.
            aliases: Case-insensitive compatibility names for the source.
            configuration_translator: Optional source-owned migration function applied
                to workflow configuration before facade construction.

        Raises:
            ConfigurationError: If names are invalid or conflict with an existing
                source, or if `loader` is not callable.
        """
        if not isinstance(source, str) or not source.strip():
            raise ConfigurationError("data source key must be a non-empty string")
        if not callable(loader):
            raise ConfigurationError("data source loader must be callable")
        if configuration_translator is not None and not callable(
            configuration_translator
        ):
            raise ConfigurationError("configuration translator must be callable or None")
        if not isinstance(aliases, tuple) or any(
            not isinstance(alias, str) or not alias.strip() for alias in aliases
        ):
            raise ConfigurationError("data source aliases must be non-empty strings")
        source = source.strip()
        aliases = tuple(alias.strip() for alias in aliases)
        names = (source, *aliases)
        if len({name.casefold() for name in names}) != len(names):
            raise ConfigurationError("data source key and aliases must be unique")
        conflicts = [name for name in names if name.casefold() in self._names]
        if conflicts:
            raise ConfigurationError(
                f"data source keys are already registered: {', '.join(conflicts)}"
            )
        registration = _Registration(source, loader, configuration_translator)
        self._registrations[source] = registration
        for name in names:
            self._names[name.casefold()] = source

    def canonical_source(self, source: str) -> str:
        """Return the canonical key for a registered source or alias.

        Args:
            source: Case-insensitive canonical key or alias.

        Raises:
            TypeError: If `source` is not a string.
            ValueError: If no source is registered under the supplied name.
        """
        if not isinstance(source, str):
            raise TypeError("'source' must be a string")
        try:
            return self._names[source.casefold()]
        except KeyError as error:
            raise ValueError(f"Invalid data source: {source}") from error

    def create(self, source: str) -> DataSource:
        """Construct only the selected registered data source.

        Args:
            source: Case-insensitive canonical key or alias.

        Returns:
            A new provider adapter instance.

        Raises:
            TypeError: If `source` is not a string or the factory returns an invalid
                object.
            ValueError: If `source` is not registered.
        """
        canonical = self.canonical_source(source)
        source_factory = self._registrations[canonical].loader()
        if isinstance(source_factory, type) and issubclass(source_factory, DataSource):
            capabilities = source_factory.source_capabilities()
            if capabilities.source.casefold() != canonical.casefold():
                raise TypeError(
                    "registered data source capabilities do not match its registry key"
                )
        instance = source_factory()
        if not isinstance(instance, DataSource):
            raise TypeError("registered data source factory must return a DataSource")
        return instance

    def translate_configuration(
        self,
        source: str,
        configuration: Mapping[str, object],
    ) -> dict[str, object]:
        """Apply a selected source's compatibility translation to configuration.

        Args:
            source: Case-insensitive canonical key or alias.
            configuration: Facade options excluding the source key.

        Returns:
            A detached configuration mapping accepted by the migrated facade.

        Raises:
            TypeError: If configuration or translator output is not a mapping.
            ValueError: If no source is registered under the supplied name.
        """
        if not isinstance(configuration, Mapping):
            raise TypeError("'configuration' must be a mapping")
        canonical = self.canonical_source(source)
        translator = self._registrations[canonical].configuration_translator
        translated = dict(configuration)
        if translator is not None:
            translated = translator(translated)
            if not isinstance(translated, Mapping):
                raise TypeError("configuration translator must return a mapping")
            translated = dict(translated)
        return translated

    def available_sources(self) -> tuple[str, ...]:
        """Return canonical source keys in registration order."""
        return tuple(self._registrations)


data_source_registry = DataSourceRegistry()
