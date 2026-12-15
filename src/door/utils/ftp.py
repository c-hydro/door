"""FTP operations with bounded retries and atomic downloads."""

import ftplib
import os
import time
from collections.abc import Callable
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Protocol

from door.core.errors import (
    AssetNotPublished,
    AuthenticationError,
    AuthorizationError,
    TransportError,
)

from .retry import RetryPolicy


class _FTPClient(Protocol):
    """Operations used from an FTP client."""

    def connect(self, host: str, port: int, timeout: float) -> object: ...

    def login(self, user: str, passwd: str) -> object: ...

    def retrbinary(
        self,
        command: str,
        callback: Callable[[bytes], object],
        blocksize: int,
    ) -> object: ...

    def nlst(self, directory: str) -> list[str]: ...

    def quit(self) -> object: ...

    def close(self) -> object: ...


class FTPTransport:
    """Download files over FTP with connection reuse and bounded retries.

    Construction does not contact the provider. The connection is opened lazily by
    the first download and reused until it fails or the transport closes.

    Args:
        host: FTP server hostname without an ``ftp://`` prefix.
        port: FTP server port.
        username: Login username. Defaults to anonymous access.
        password: Login password.
        retry: Bounded retry policy.
        timeout: Socket timeout in seconds.
        sleep: Delay function, injectable for deterministic tests.
        client_factory: FTP client factory, injectable for deterministic tests.
    """

    def __init__(
        self,
        host: str,
        *,
        port: int = 21,
        username: str = "anonymous",
        password: str = "",
        retry: RetryPolicy | None = None,
        timeout: float = 60.0,
        sleep: Callable[[float], None] = time.sleep,
        client_factory: Callable[[], _FTPClient] = ftplib.FTP,
    ) -> None:
        if not isinstance(host, str) or not host.strip():
            raise ValueError("host must be a non-empty string")
        if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
            raise ValueError("port must be an integer between 1 and 65535")
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self.host = host.strip()
        self.port = port
        self.username = username
        self.password = password
        self.retry = RetryPolicy() if retry is None else retry
        self.timeout = timeout
        self._sleep = sleep
        self._client_factory = client_factory
        self._client: _FTPClient | None = None

    def __enter__(self):
        """Return this transport without opening a connection."""
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        """Close the active connection when leaving the context manager."""
        self.close()

    def close(self) -> None:
        """Close the active FTP connection, if any."""
        client, self._client = self._client, None
        if client is None:
            return
        try:
            client.quit()
        except Exception:
            client.close()

    def download(
        self,
        remote_path: str,
        destination: str | Path,
        *,
        chunk_size: int = 1024 * 1024,
        min_size: int | None = None,
    ) -> Path:
        """Download one remote file and atomically publish it locally.

        Args:
            remote_path: Absolute or login-relative path on the FTP server.
            destination: Final local path.
            chunk_size: Maximum block size requested from the FTP client.
            min_size: Optional minimum accepted byte count.

        Returns:
            The final destination path.

        Raises:
            AssetNotPublished: If the server reports FTP status 550.
            AuthenticationError: If login is rejected with FTP status 530.
            AuthorizationError: If another permanent permission failure occurs.
            TransportError: If transient failures exhaust the retry policy or the
                downloaded file is smaller than `min_size`.
            ValueError: If an argument is invalid.
        """
        if not isinstance(remote_path, str) or not remote_path.strip():
            raise ValueError("remote_path must be a non-empty string")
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

        last_error: Exception | None = None
        try:
            for attempt in range(1, self.retry.max_attempts + 1):
                try:
                    written = self._retrieve(remote_path.strip(), partial_path, chunk_size)
                    if min_size is not None and written < min_size:
                        raise TransportError(
                            f"Downloaded {written} bytes from {remote_path}; "
                            f"expected at least {min_size}"
                        )
                    os.replace(partial_path, destination_path)
                    return destination_path
                except (AssetNotPublished, AuthenticationError, AuthorizationError):
                    raise
                except (ftplib.error_temp, EOFError, OSError, TransportError) as error:
                    last_error = error
                    self._discard_client()
                    if attempt == self.retry.max_attempts:
                        break
                    self._sleep(self.retry.delay(attempt))
        except Exception:
            partial_path.unlink(missing_ok=True)
            raise

        partial_path.unlink(missing_ok=True)
        raise TransportError(
            f"FTP download from {self.host} failed after "
            f"{self.retry.max_attempts} attempts"
        ) from last_error

    def list_names(self, directory: str) -> tuple[str, ...]:
        """List names in one FTP directory with bounded retries.

        Args:
            directory: Absolute or login-relative provider directory.

        Returns:
            Names returned by the FTP server, in provider order.

        Raises:
            AssetNotPublished: If the server reports FTP status 550.
            AuthenticationError: If login is rejected with FTP status 530.
            AuthorizationError: If another permanent permission failure occurs.
            TransportError: If transient failures exhaust the retry policy.
            ValueError: If `directory` is empty.
        """
        if not isinstance(directory, str) or not directory.strip():
            raise ValueError("directory must be a non-empty string")
        directory = directory.strip()
        last_error: Exception | None = None
        for attempt in range(1, self.retry.max_attempts + 1):
            try:
                client = self._connected_client()
                try:
                    return tuple(client.nlst(directory))
                except ftplib.error_perm as error:
                    self._raise_permanent_error(error, directory)
            except (AssetNotPublished, AuthenticationError, AuthorizationError):
                raise
            except (ftplib.error_temp, EOFError, OSError) as error:
                last_error = error
                self._discard_client()
                if attempt == self.retry.max_attempts:
                    break
                self._sleep(self.retry.delay(attempt))
        raise TransportError(
            f"FTP listing from {self.host} failed after "
            f"{self.retry.max_attempts} attempts"
        ) from last_error

    def _retrieve(self, remote_path: str, partial_path: Path, chunk_size: int) -> int:
        client = self._connected_client()
        written = 0
        with partial_path.open("wb") as stream:

            def write(chunk: bytes) -> None:
                nonlocal written
                stream.write(chunk)
                written += len(chunk)

            try:
                client.retrbinary(f"RETR {remote_path}", write, blocksize=chunk_size)
            except ftplib.error_perm as error:
                self._raise_permanent_error(error, remote_path)
            stream.flush()
            os.fsync(stream.fileno())
        return written

    def _connected_client(self) -> _FTPClient:
        if self._client is not None:
            return self._client
        client = self._client_factory()
        try:
            client.connect(self.host, self.port, timeout=self.timeout)
            client.login(user=self.username, passwd=self.password)
        except ftplib.error_perm as error:
            client.close()
            self._raise_permanent_error(error, self.host)
        except Exception:
            client.close()
            raise
        self._client = client
        return client

    def _discard_client(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            client.close()

    @staticmethod
    def _raise_permanent_error(error: ftplib.error_perm, resource: str) -> None:
        status = str(error).partition(" ")[0]
        if status == "550":
            raise AssetNotPublished(resource) from error
        if status == "530":
            raise AuthenticationError(f"FTP authentication rejected for {resource}") from error
        raise AuthorizationError(f"FTP access denied for {resource}: {error}") from error
