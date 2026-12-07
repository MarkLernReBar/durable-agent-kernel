from __future__ import annotations

from datetime import timedelta

import pytest

from durable_agent_kernel.contracts import RetryPolicy
from durable_agent_kernel.domain import Outcome, OutcomeKind
from durable_agent_kernel.resilience import CircuitBreaker, CircuitOpen, RetryExecutor
from tests.conftest import FakeClock


def success(value: str = "ok") -> Outcome:
    return Outcome(kind=OutcomeKind.SUCCEEDED, value=value)


def test_retryable_failure_is_retried_until_primary_succeeds() -> None:
    attempts = 0

    def primary() -> Outcome:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            return Outcome(kind=OutcomeKind.RETRYABLE_FAILURE, reason_code="timeout")
        return success()

    executor = RetryExecutor(
        RetryPolicy(
            max_attempts=3,
            base_delay_seconds=0,
            max_delay_seconds=0,
            fallback_provider=None,
        )
    )
    result = executor.execute("primary", primary)
    assert result.outcome.kind is OutcomeKind.SUCCEEDED
    assert result.degraded is False
    assert result.attempts == 3


def test_permanent_failure_is_not_retried() -> None:
    attempts = 0

    def primary() -> Outcome:
        nonlocal attempts
        attempts += 1
        return Outcome(kind=OutcomeKind.PERMANENT_FAILURE, reason_code="invalid_input")

    result = RetryExecutor.default().execute("primary", primary)
    assert result.outcome.kind is OutcomeKind.PERMANENT_FAILURE
    assert attempts == 1


def test_fallback_success_remains_degraded() -> None:
    executor = RetryExecutor.default(fallback_provider="backup")
    result = executor.execute(
        "primary",
        lambda: Outcome(kind=OutcomeKind.PROVIDER_UNAVAILABLE, reason_code="outage"),
        fallback=lambda: success("fallback-result"),
    )
    assert result.outcome.kind is OutcomeKind.SUCCEEDED
    assert result.degraded is True
    assert result.provider == "backup"
    assert result.primary_outcome is not None
    assert result.primary_outcome.kind is OutcomeKind.PROVIDER_UNAVAILABLE


def test_fallback_is_not_used_for_validation_failure() -> None:
    executor = RetryExecutor.default(fallback_provider="backup")
    result = executor.execute(
        "primary",
        lambda: Outcome(kind=OutcomeKind.VALIDATION_FAILED),
        fallback=lambda: success("must-not-run"),
    )
    assert result.outcome.kind is OutcomeKind.VALIDATION_FAILED
    assert result.degraded is False


def test_circuit_opens_and_recovers_half_open(clock: FakeClock) -> None:
    breaker = CircuitBreaker(
        failure_threshold=2,
        recovery_timeout=timedelta(seconds=30),
        clock=clock.now,
    )
    breaker.record_failure()
    breaker.record_failure()
    with pytest.raises(CircuitOpen):
        breaker.before_call()
    clock.advance(31)
    breaker.before_call()
    breaker.record_success()
    breaker.before_call()
