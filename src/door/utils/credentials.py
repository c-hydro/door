"""Credential values and side-effect-free resolver configuration."""

import base64
import netrc
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

from door.core.errors import AuthenticationError


@dataclass(frozen=True)
class Credentials:
    """A username and secret that do not expose the secret in representations."""

    username: str
    password: str = field(repr=False)

    def __post_init__(self) -> None:
        if not self.username or not self.password:
            raise ValueError("username and password must be non-empty")

    def as_tuple(self) -> tuple[str, str]:
        """Return credentials in the form accepted by common client libraries."""
        return self.username, self.password

    def basic_authorization(self) -> str:
        """Return the base64 payload used by HTTP Basic authentication."""
        raw = f"{self.username}:{self.password}".encode()
        return base64.b64encode(raw).decode("ascii")


class CredentialResolver:
    """Resolve credentials from environment variables and then netrc.

    Args:
        environ: Environment mapping. The live process environment is used by default.
        netrc_path: Optional explicit netrc path. The platform default is used when
            omitted.

    Note:
        Construction performs no filesystem or authentication work. Resolution reads
        netrc only when the requested environment variables are unavailable.
    """

    def __init__(
        self,
        *,
        environ: Mapping[str, str] | None = None,
        netrc_path: str | Path | None = None,
    ) -> None:
        self._environ = os.environ if environ is None else environ
        self._netrc_path = None if netrc_path is None else str(netrc_path)

    def resolve(
        self,
        *,
        username_env: str | None = None,
        password_env: str | None = None,
        url: str | None = None,
    ) -> Credentials:
        """Resolve credentials without validating them against a remote service.

        Args:
            username_env: Environment variable containing the username.
            password_env: Environment variable containing the password.
            url: Provider URL whose hostname identifies a netrc entry.

        Returns:
            Resolved credentials, preferring a complete environment pair.

        Raises:
            AuthenticationError: If configuration is incomplete or no credentials are
                available.
        """
        if (username_env is None) != (password_env is None):
            raise AuthenticationError(
                "username_env and password_env must be supplied together"
            )

        if username_env is not None and password_env is not None:
            username = self._environ.get(username_env)
            password = self._environ.get(password_env)
            if username and password:
                return Credentials(username, password)

        host = urlparse(url).hostname if url else None
        if host:
            try:
                entry = netrc.netrc(self._netrc_path).authenticators(host)
            except (FileNotFoundError, netrc.NetrcParseError, OSError) as error:
                entry = None
                netrc_error = error
            else:
                netrc_error = None
            if entry is not None:
                username, _account, password = entry
                return Credentials(username, password)
        else:
            netrc_error = None

        locations = []
        if username_env and password_env:
            locations.append(f"environment variables {username_env} and {password_env}")
        if host:
            locations.append(f"netrc entry for {host}")
        location_text = " or ".join(locations) or "a configured credential source"
        message = f"No credentials found in {location_text}"
        if netrc_error is not None:
            raise AuthenticationError(message) from netrc_error
        raise AuthenticationError(message)
