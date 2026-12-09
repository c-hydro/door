"""Tests for bounded retry policy values."""

import pytest

from door.transport import RetryPolicy


def test_retry_delay_is_exponential_bounded_and_jittered():
    policy = RetryPolicy(backoff_base=2, max_delay=5, jitter=1)

    assert policy.delay(1, random_value=0.5) == 2.5
    assert policy.delay(3, random_value=0.5) == 5


@pytest.mark.parametrize("max_attempts", [0, -1])
def test_retry_policy_requires_an_attempt(max_attempts):
    with pytest.raises(ValueError, match="at least one"):
        RetryPolicy(max_attempts=max_attempts)
