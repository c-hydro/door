"""Private operational logging for compatibility download entry points."""

from __future__ import annotations

import datetime as dt
import logging
import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from d3tools.timestepping import TimeRange, TimeStep

from .capabilities import SourceCapabilities
from .request import DownloadRequest
from .result import AbsenceEvent, ProgressEvent, ResultEvent, WarningEvent

_SENSITIVE_PARTS = (
    "authorization",
    "credential",
    "password",
    "secret",
    "token",
    "api_key",
    "apikey",
)
_SAFE_SCOPE_FIELDS = (
    "valid_time",
    "time",
    "issue_time",
    "lead_time",
    "variable",
    "aggregation",
    "agg_method",
    "product",
    "publication_state",
    "partition",
    "elapsed_seconds",
)


def log_request(
    logger: logging.Logger,
    request: DownloadRequest,
    *,
    capabilities: SourceCapabilities,
) -> None:
    """Log one fully resolved request in a readable multi-line form."""
    product = capabilities.validate_request(request)
    logger.info(
        "Getting data:\n"
        "  source: %s\n"
        "  product: %s\n"
        "  time: %s\n"
        "  temporal frequency: %s\n"
        "  bounds: %s\n"
        "  variables: %s\n"
        "  aggregations: %s\n"
        "  qualifiers: %s\n"
        "  options: %s",
        capabilities.source,
        product.name,
        _display_value(request.time),
        request.temporal_frequency,
        request.bounds.bbox,
        request.variables,
        _safe_value(request.aggregations),
        _safe_value(request.qualifiers),
        _safe_value(request.options),
    )


class DownloadLogObserver:
    """Wrap a destination and report result progress through one logger."""

    def __init__(
        self,
        destination: Any,
        request: DownloadRequest,
        capabilities: SourceCapabilities,
        logger: logging.Logger,
    ) -> None:
        self._destination = destination
        self._request = request
        self._capabilities = capabilities
        self._logger = logger
        self._active_write: Mapping[str, Any] | None = None
        self._failure_logged = False
        self._product = capabilities.validate_request(request)

    def write_data(self, data: Any, **write_options: Any) -> Any:
        """Delegate one write and log it only after it succeeds."""
        self._active_write = write_options
        try:
            returned = self._destination.write_data(data, **write_options)
        except Exception as error:
            self._log_failure(error, write_options=write_options, action="save")
            raise
        finally:
            self._active_write = None
        self._logger.info("%s saved", self._item_description(write_options))
        return returned

    def __call__(self, event: ResultEvent) -> None:
        """Log one result event immediately after the result retains it."""
        self._log_event(event)

    def log_failure(self, error: BaseException, *, action: str = "get") -> None:
        """Log a request-level failure unless a write already logged it."""
        if self._failure_logged:
            return
        self._log_failure(error, write_options=self._active_write, action=action)

    def _log_event(self, event: ResultEvent) -> None:
        context = self._event_context(event)
        if isinstance(event, AbsenceEvent):
            label = "Data unavailable"
            details = [("reason", event.reason.value), *context]
        elif isinstance(event, WarningEvent):
            label = "Provider warning"
            details = [("code", event.code), *context]
        elif isinstance(event, ProgressEvent):
            label = "Provider progress"
            details = [("code", event.code), *context]
            suffix = _format_details(details)
            self._logger.info(
                "%s%s: %s",
                label,
                suffix,
                _safe_value(event.message),
            )
            self._logger.debug(
                "Provider event detail: %s", _safe_value(event.scope)
            )
            return
        else:
            raise TypeError(f"unsupported result event: {type(event).__name__}")
        suffix = _format_details(details)
        self._logger.warning(
            "%s%s: %s",
            label,
            suffix,
            _safe_value(event.message),
        )
        self._logger.debug("Provider event detail: %s", _safe_value(event.scope))

    def _event_context(self, event: ResultEvent) -> list[tuple[str, Any]]:
        values = {
            key: event.scope[key]
            for key in _SAFE_SCOPE_FIELDS
            if key in event.scope
        }
        if "time" not in values and "valid_time" not in values:
            if self._request.time.start == self._request.time.end:
                values["time"] = self._request.time.start
        if "variable" not in values and len(self._request.variables) == 1:
            values["variable"] = self._request.variables[0]
        variable = values.get("variable")
        if (
            "aggregation" not in values
            and "agg_method" not in values
            and variable in self._request.aggregations
            and len(self._request.aggregations[variable]) == 1
        ):
            values["aggregation"] = self._request.aggregations[variable][0]
        if (
            isinstance(event, ProgressEvent)
            and "aggregation" not in values
            and "agg_method" not in values
        ):
            values["agg_method"] = None

        return self._make_details(values, withtime=True)

    def _item_description(self, write_options: Mapping[str, Any]) -> str:
        timestep = write_options.get("time")
        description = "Data" if timestep is None else f"Data for {_display_value(timestep)}"
        details = self._make_details(write_options)
        return description + _format_details(details)

    def _make_details(
        self,
        options: Mapping[str, Any],
        withtime: bool = False,
    ) -> list[tuple[str, Any]]:
        details: list[tuple[str, Any]] = []
        if withtime and ("time" in options or "valid_time" in options):
            details.append(("time", options.get("time") or options.get("valid_time")))
        if len(self._request.variables) > 1:
            details.append(("variable", options.get("variable", "unknown")))
        variable = options.get("variable")
        if variable is None and len(self._request.variables) == 1:
            variable = self._request.variables[0]
        if variable is not None and len(self._request.aggregations.get(variable, ())) > 1:
            details.append(
                ("aggregation", options.get("agg_method", "unknown"))
            )
        if len(self._product.publication_states) > 1:
            details.append(
                (
                    "publication_state",
                    options.get("publication_state", "unknown"),
                )
            )
        for key in (
            "issue_time",
            "valid_start",
            "valid_end",
            "lead_seconds",
            "member",
            "partition",
            "elapsed_seconds",
        ):
            if key in options:
                details.append((key, options[key]))

        return details

    def _log_failure(
        self,
        error: BaseException,
        *,
        write_options: Mapping[str, Any] | None,
        action: str,
    ) -> None:
        self._failure_logged = True
        safe_error = _safe_value(str(error))
        if action == "save" and write_options is not None:
            subject = self._item_description(write_options)
            self._logger.error("Could not save %s: %s", subject.lower(), safe_error)
        else:
            self._logger.error(
                "Could not get requested data [source=%s, time=%s, "
                "variables=%s, aggregations=%s]: %s",
                self._capabilities.source,
                _display_value(self._request.time),
                self._request.variables,
                _safe_value(self._request.aggregations),
                safe_error,
            )
        self._logger.debug(
            "Download failure detail: %s",
            _exception_detail(error),
        )


def _format_details(values: list[tuple[str, Any]]) -> str:
    """Format non-empty identity details as one bracketed suffix."""
    rendered = [
        f"{key}={_display_value(value)}" for key, value in values if value is not None
    ]
    return f" [{', '.join(rendered)}]" if rendered else ""


def _safe_value(value: Any, *, key: str | None = None) -> Any:
    """Return a log-safe representation with common secrets redacted."""
    if key is not None and _is_sensitive(key):
        return "<redacted>"
    if isinstance(value, Mapping):
        return {
            str(item_key): _safe_value(item_value, key=str(item_key))
            for item_key, item_value in value.items()
        }
    if isinstance(value, tuple):
        return tuple(_safe_value(item) for item in value)
    if isinstance(value, list):
        return [_safe_value(item) for item in value]
    if isinstance(value, str):
        return _sanitize_url(value)
    return value


def _is_sensitive(key: str) -> bool:
    normalized = key.casefold().replace("-", "_")
    return any(part in normalized for part in _SENSITIVE_PARTS)


def _sanitize_url(value: str) -> str:
    """Redact credentials and sensitive query values from URL-like strings."""
    return re.sub(r"https?://[^\s]+", _sanitize_url_match, value)


def _sanitize_url_match(match: re.Match[str]) -> str:
    """Sanitize one URL found inside a larger diagnostic string."""
    value = match.group(0)
    try:
        parsed = urlsplit(value)
    except ValueError:
        return value
    if not parsed.scheme or not parsed.netloc:
        return value
    hostname = parsed.hostname or ""
    if parsed.port is not None:
        hostname = f"{hostname}:{parsed.port}"
    query = urlencode(
        [
            (key, "<redacted>" if _is_sensitive(key) else item_value)
            for key, item_value in parse_qsl(parsed.query, keep_blank_values=True)
        ]
    )
    return urlunsplit((parsed.scheme, hostname, parsed.path, query, parsed.fragment))


def _exception_detail(error: BaseException) -> str:
    """Render a sanitized exception chain without exposing a raw traceback."""
    details = []
    current: BaseException | None = error
    while current is not None:
        details.append(f"{type(current).__name__}: {_safe_value(str(current))}")
        current = current.__cause__ or current.__context__
    return " caused by ".join(details)


def _display_value(value: Any) -> str:
    """Render temporal identities compactly and leave other values readable."""
    if isinstance(value, TimeStep):
        if value.unit == "d":
            return value.start.date().isoformat()
        if value.start == value.end:
            return value.start.isoformat(sep=" ")
        if value.unit == "m":
            return value.start.strftime("%Y-%m")
        if value.unit == "y":
            return value.start.strftime("%Y")
        if value.unit == "h":
            return f"{value.start.isoformat(sep=' ')} to {value.end.isoformat(sep=' ')}"
        return f"{value.start.strftime("%Y-%m-%d")} to {value.end.strftime("%Y-%m-%d")}"
    if isinstance(value, TimeRange):
        return f"{value.start.isoformat(sep=' ')} to {value.end.isoformat(sep=' ')}"
    if isinstance(value, dt.datetime):
        return value.isoformat(sep=" ")
    return str(value)
