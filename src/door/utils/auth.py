"""Compatibility credential helpers backed by the shared credential resolver."""

import os
from collections.abc import Mapping

from door.utils.credentials import CredentialResolver
from door.utils.http import HTTPTransport


def get_credentials(
    *,
    env_variables: Mapping[str, str] | None = None,
    url: str | None = None,
    test_url: str | None = None,
    encode: bool = True,
) -> str:
    """Resolve legacy string credentials from environment variables or netrc.

    New code should use `door.utils.CredentialResolver`, which retains username and
    password as a redacted structured value. Remote validation occurs only when the
    caller explicitly supplies `test_url`.
    """
    env_variables = {} if env_variables is None else env_variables
    credentials = CredentialResolver().resolve(
        username_env=env_variables.get("username"),
        password_env=env_variables.get("password"),
        url=url,
    )
    value = (
        credentials.basic_authorization()
        if encode
        else f"{credentials.username}:{credentials.password}"
    )
    if test_url:
        test_credentials(credentials.basic_authorization(), test_url)
    return value


def get_credentials_from_env(env_variables: Mapping[str, str]) -> str | None:
    """Return legacy colon-joined environment credentials when both values exist."""
    username_name = env_variables.get("username")
    password_name = env_variables.get("password")
    if username_name is None or password_name is None:
        return None
    username = os.environ.get(username_name)
    password = os.environ.get(password_name)
    if not username or not password:
        return None
    return f"{username}:{password}"


def get_credentials_from_netrc(url: str) -> str:
    """Return legacy colon-joined credentials for a URL's netrc host."""
    credentials = CredentialResolver(environ={}).resolve(url=url)
    return f"{credentials.username}:{credentials.password}"


def test_credentials(credentials: str, test_url: str) -> None:
    """Validate an encoded HTTP Basic credential with a bounded request."""
    with HTTPTransport() as transport:
        response = transport.request(
            "GET",
            test_url,
            headers={"Authorization": f"Basic {credentials}"},
        )
        response.close()
