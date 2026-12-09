"""Bounded retry policies shared by provider transports."""

import random
from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicy:
    """Define a bounded exponential-backoff retry policy.

    Args:
        max_attempts: Total attempts including the initial request.
        backoff_base: Initial delay in seconds before the second attempt.
        max_delay: Maximum delay in seconds.
        jitter: Maximum random delay added to each backoff.
        retry_statuses: HTTP statuses considered transient.

    Raises:
        ValueError: If a limit or delay is invalid.
    """

    max_attempts: int = 3
    backoff_base: float = 0.5
    max_delay: float = 30.0
    jitter: float = 0.25
    retry_statuses: frozenset[int] = frozenset({429, 500, 502, 503, 504})

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least one")
        if self.backoff_base < 0 or self.max_delay < 0 or self.jitter < 0:
            raise ValueError("retry delays cannot be negative")

    def delay(self, failed_attempt: int, *, random_value: float | None = None) -> float:
        """Return the delay after a failed one-based attempt number."""
        if failed_attempt < 1:
            raise ValueError("failed_attempt must be at least one")
        if random_value is None:
            random_value = random.random()
        if not 0 <= random_value <= 1:
            raise ValueError("random_value must be between zero and one")
        exponential = self.backoff_base * (2 ** (failed_attempt - 1))
        return min(self.max_delay, exponential + self.jitter * random_value)
