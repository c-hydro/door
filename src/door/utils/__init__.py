"""Shared acquisition, archive, credential, and external-process utilities."""

from .archives import decompress_bz2, decompress_gzip, safe_extract_tar, safe_extract_zip
from .credentials import CredentialResolver, Credentials
from .http import HTTPTransport
from .processes import CommandResult, run_command
from .retry import RetryPolicy

__all__ = [
    "CommandResult",
    "Credentials",
    "CredentialResolver",
    "HTTPTransport",
    "RetryPolicy",
    "decompress_bz2",
    "decompress_gzip",
    "run_command",
    "safe_extract_tar",
    "safe_extract_zip",
]
