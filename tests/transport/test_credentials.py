"""Tests for credential resolution and secret handling."""

from pathlib import Path

import pytest

from door.core import AuthenticationError
from door.transport import CredentialResolver, Credentials


def test_credentials_do_not_expose_password_in_repr():
    credentials = Credentials("alice", "very-secret")

    assert "very-secret" not in repr(credentials)
    assert credentials.as_tuple() == ("alice", "very-secret")
    assert credentials.basic_authorization() == "YWxpY2U6dmVyeS1zZWNyZXQ="


def test_resolver_prefers_complete_environment_pair(tmp_path):
    missing_netrc = tmp_path / "missing-netrc"
    resolver = CredentialResolver(
        environ={"PROVIDER_USER": "alice", "PROVIDER_PASSWORD": "secret"},
        netrc_path=missing_netrc,
    )

    credentials = resolver.resolve(
        username_env="PROVIDER_USER",
        password_env="PROVIDER_PASSWORD",
        url="https://provider.example/data",
    )

    assert credentials == Credentials("alice", "secret")


def test_resolver_falls_back_to_netrc(tmp_path):
    netrc_path = Path(tmp_path, "netrc")
    netrc_path.write_text("machine provider.example login bob password hidden\n")
    netrc_path.chmod(0o600)
    resolver = CredentialResolver(environ={}, netrc_path=netrc_path)

    credentials = resolver.resolve(url="https://provider.example/data")

    assert credentials == Credentials("bob", "hidden")


def test_resolver_reports_names_but_not_environment_values():
    resolver = CredentialResolver(
        environ={"PROVIDER_USER": "alice"},
        netrc_path="/does/not/exist",
    )

    with pytest.raises(AuthenticationError) as captured:
        resolver.resolve(
            username_env="PROVIDER_USER",
            password_env="PROVIDER_PASSWORD",
            url="https://provider.example/data",
        )

    assert "PROVIDER_USER" in str(captured.value)
    assert "PROVIDER_PASSWORD" in str(captured.value)
    assert "alice" not in str(captured.value)
