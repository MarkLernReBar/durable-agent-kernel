from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from uuid import UUID, uuid4

from durable_agent_kernel.contracts import RetryPolicy
from durable_agent_kernel.domain import Outcome, OutcomeKind
from durable_agent_kernel.repositories import BudgetRepository, BudgetReservationRequest


class BudgetExceeded(RuntimeError):
    pass


class ReservationState(StrEnum):
    ACTIVE = "active"
    SETTLED = "settled"
    RELEASED = "released"


@dataclass(frozen=True)
class BudgetSnapshot:
    reserved_usd: Decimal
    spent_usd: Decimal
    total_limit_usd: Decimal


@dataclass(frozen=True)
class BudgetReservation:
    reservation_id: UUID
    amount_usd: Decimal
    _ledger: BudgetLedger

    def settle(self, actual_usd: Decimal) -> None:
        self._ledger.settle(self.reservation_id, actual_usd)


class BudgetLedger:
    def __init__(
        self,
        repository: BudgetRepository,
        *,
        run_id: str,
        total_usd: Decimal,
        phase_usd: dict[str, Decimal],
        provider_usd: dict[str, Decimal],
    ) -> None:
        self.repository = repository
        self.run_id = run_id
        self.total_cents = _to_cents(total_usd)
        self.phase_cents = {key: _to_cents(value) for key, value in phase_usd.items()}
        self.provider_cents = {key: _to_cents(value) for key, value in provider_usd.items()}

    def reserve(self, phase: str, provider: str, amount_usd: Decimal) -> BudgetReservation:
        amount_cents = _to_cents(amount_usd)
        if amount_cents <= 0:
            raise ValueError("Reservation must be positive")
        reservation_id = uuid4()
        self.repository.reserve_budget(
            BudgetReservationRequest(
                reservation_id=reservation_id,
                run_id=self.run_id,
                phase=phase,
                provider=provider,
                amount_cents=amount_cents,
                total_limit_cents=self.total_cents,
                phase_limit_cents=self.phase_cents.get(phase),
                provider_limit_cents=self.provider_cents.get(provider),
            )
        )
        return BudgetReservation(reservation_id, _from_cents(amount_cents), self)

    def settle(self, reservation_id: UUID, actual_usd: Decimal) -> None:
        actual_cents = _to_cents(actual_usd)
        self.repository.settle_budget(reservation_id, actual_cents)

    def snapshot(self) -> BudgetSnapshot:
        rows = self.repository.budget_usage(self.run_id)
        reserved = sum(
            row.reserved_cents for row in rows if row.status == ReservationState.ACTIVE.value
        )
        spent = sum(
            row.actual_cents or 0 for row in rows if row.status == ReservationState.SETTLED.value
        )
        return BudgetSnapshot(
            reserved_usd=_from_cents(reserved),
            spent_usd=_from_cents(spent),
            total_limit_usd=_from_cents(self.total_cents),
        )


@dataclass(frozen=True)
class ExecutionResult:
    outcome: Outcome
    provider: str
    attempts: int
    degraded: bool
    primary_outcome: Outcome | None = None


class RetryExecutor:
    def __init__(
        self,
        policy: RetryPolicy,
        *,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.policy = policy
        self.sleeper = sleeper

    @classmethod
    def default(cls, *, fallback_provider: str | None = None) -> RetryExecutor:
        return cls(
            RetryPolicy(
                max_attempts=3,
                base_delay_seconds=0,
                max_delay_seconds=0,
                fallback_provider=fallback_provider,
            )
        )

    def execute(
        self,
        primary_provider: str,
        primary: Callable[[], Outcome],
        *,
        fallback: Callable[[], Outcome] | None = None,
    ) -> ExecutionResult:
        last_outcome: Outcome | None = None
        for attempt in range(1, self.policy.max_attempts + 1):
            last_outcome = primary()
            if last_outcome.kind is OutcomeKind.SUCCEEDED:
                return ExecutionResult(last_outcome, primary_provider, attempt, False)
            if (
                last_outcome.kind is OutcomeKind.RETRYABLE_FAILURE
                and attempt < self.policy.max_attempts
            ):
                self.sleeper(self._delay_for(attempt))
                continue
            break
        assert last_outcome is not None
        if (
            last_outcome.kind in {OutcomeKind.PROVIDER_UNAVAILABLE, OutcomeKind.RETRYABLE_FAILURE}
            and fallback is not None
            and self.policy.fallback_provider is not None
        ):
            fallback_outcome = fallback()
            return ExecutionResult(
                outcome=fallback_outcome,
                provider=self.policy.fallback_provider,
                attempts=attempt,
                degraded=True,
                primary_outcome=last_outcome,
            )
        return ExecutionResult(last_outcome, primary_provider, attempt, False)

    def _delay_for(self, attempt: int) -> float:
        return float(
            min(
                self.policy.base_delay_seconds * (2 ** (attempt - 1)),
                self.policy.max_delay_seconds,
            )
        )


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitOpen(RuntimeError):
    pass


class CircuitBreaker:
    def __init__(
        self,
        *,
        failure_threshold: int,
        recovery_timeout: timedelta,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("Failure threshold must be positive")
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.clock = clock or (lambda: datetime.now(tz=UTC))
        self.state = CircuitState.CLOSED
        self.failures = 0
        self.opened_at: datetime | None = None

    def before_call(self) -> None:
        if self.state is CircuitState.OPEN:
            assert self.opened_at is not None
            if self.clock() - self.opened_at < self.recovery_timeout:
                raise CircuitOpen("Provider circuit is open")
            self.state = CircuitState.HALF_OPEN

    def record_failure(self) -> None:
        self.failures += 1
        if self.state is CircuitState.HALF_OPEN or self.failures >= self.failure_threshold:
            self.state = CircuitState.OPEN
            self.opened_at = self.clock()

    def record_success(self) -> None:
        self.state = CircuitState.CLOSED
        self.failures = 0
        self.opened_at = None


def _to_cents(value: Decimal) -> int:
    quantized = value.quantize(Decimal("0.01"))
    if quantized != value:
        raise ValueError("Currency values may have at most two decimal places")
    return int(quantized * 100)


def _from_cents(value: int) -> Decimal:
    return Decimal(value) / 100
