"""Session-based HTTP operations with bounded retries and atomic downloads."""

import os
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import requests

from door.core.errors import AuthenticationError, AuthorizationError, TransportError

from .retry import RetryPolicy


class HTTPTransport:
    """Perform verified HTTP requests with a shared session and retry policy.

    Args:
        session: Session used for connection pooling. A new session is created by
            default and owned by this transport.
        retry: Bounded retry policy.
        timeout: Connect and read timeout pair in seconds.
        sleep: Delay function, injectable for deterministic tests.
    """

    def __init__(
        self,
        *,
        session: requests.Session | None = None,
        retry: RetryPolicy | None = None,
        timeout: tuple[float, float] = (10.0, 60.0),
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if len(timeout) != 2 or any(value <= 0 for value in timeout):
            raise ValueError("timeout must contain positive connect and read values")
        self._session = requests.Session() if session is None else session
        self._owns_session = session is None
        self.retry = RetryPolicy() if retry is None else retry
        self.timeout = timeout
        self._sleep = sleep

    def close(self) -> None:
        """Close a session created by this transport."""
        if self._owns_session:
            self._session.close()

    def __enter__(self):
        """Return this transport for context-managed operations."""
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        """Close the owned session when leaving a context manager."""
        self.close()

    def request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        """Send one HTTP operation under the configured retry policy.

        TLS certificate verification is always enabled. Caller-supplied `timeout` and
        `verify` values are rejected so provider adapters cannot silently weaken the
        shared policy.

        Raises:
            AuthenticationError: If the provider responds with HTTP 401.
            AuthorizationError: If the provider responds with HTTP 403.
            TransportError: If a request fails or returns an error response.
        """
        if "timeout" in kwargs or "verify" in kwargs:
            raise ValueError("timeout and TLS verification are controlled by HTTPTransport")

        last_error: Exception | None = None
        for attempt in range(1, self.retry.max_attempts + 1):
            try:
                response = self._session.request(
                    method,
                    url,
                    timeout=self.timeout,
                    verify=True,
                    **kwargs,
                )
            except (requests.ConnectionError, requests.Timeout) as error:
                last_error = error
                if attempt == self.retry.max_attempts:
                    break
            else:
                if response.status_code == 401:
                    response.close()
                    raise AuthenticationError(f"Authentication rejected by {url}")
                if response.status_code == 403:
                    response.close()
                    raise AuthorizationError(f"Access forbidden by {url}")
                if response.status_code < 400:
                    return response
                if response.status_code not in self.retry.retry_statuses:
                    status = response.status_code
                    response.close()
                    raise TransportError(f"HTTP {status} returned by {url}")
                last_error = TransportError(
                    f"HTTP {response.status_code} returned by {url}"
                )
                response.close()
                if attempt == self.retry.max_attempts:
                    break
            self._sleep(self.retry.delay(attempt))

        raise TransportError(
            f"Request to {url} failed after {self.retry.max_attempts} attempts"
        ) from last_error

    def download(
        self,
        url: str,
        destination: str | Path,
        *,
        chunk_size: int = 1024 * 1024,
        min_size: int | None = None,
        **kwargs: Any,
    ) -> Path:
        """Stream a response to a partial file and atomically publish it.

        Args:
            url: Remote object URL.
            destination: Final local path.
            chunk_size: Maximum response chunk size written at a time.
            min_size: Optional minimum accepted byte count.
            **kwargs: Additional arguments forwarded to `request()`.

        Returns:
            The final destination path.

        Raises:
            ValueError: If a size argument is invalid.
            TransportError: If retrieval or content-size validation fails. Partial files
                are removed before the error is propagated.
        """
        if chunk_size < 1:
            raise ValueError("chunk_size must be positive")
        if min_size is not None and min_size < 0:
            raise ValueError("min_size cannot be negative")

        destination_path = Path(destination)
        destination_path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(
            dir=destination_path.parent,
            prefix=f".{destination_path.name}.",
            suffix=".part",
            delete=False,
        ) as temporary:
            partial_path = Path(temporary.name)
        response = None
        try:
            response = self.request("GET", url, stream=True, **kwargs)
            written = self._write_chunks(response.iter_content(chunk_size), partial_path)
            if min_size is not None and written < min_size:
                raise TransportError(
                    f"Downloaded {written} bytes from {url}; expected at least {min_size}"
                )
            os.replace(partial_path, destination_path)
        except Exception:
            partial_path.unlink(missing_ok=True)
            raise
        finally:
            if response is not None:
                response.close()
        return destination_path

    @staticmethod
    def _write_chunks(chunks: Iterator[bytes], destination: Path) -> int:
        written = 0
        with destination.open("wb") as stream:
            for chunk in chunks:
                if not chunk:
                    continue
                stream.write(chunk)
                written += len(chunk)
            stream.flush()
            os.fsync(stream.fileno())
        return written
