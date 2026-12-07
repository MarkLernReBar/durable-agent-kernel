from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from durable_agent_kernel.contracts import RunContract
from durable_agent_kernel.domain import RunState


class RepositoryError(RuntimeError):
    pass


class RunNotFound(RepositoryError):
    pass


class ConcurrencyConflict(RepositoryError):
    pass


class LeaseConflict(RepositoryError):
    pass


class StaleFencingToken(RepositoryError):
    pass


@dataclass(frozen=True)
class RunRecord:
    run_id: UUID
    contract: RunContract
    contract_hash: str
    state: RunState
    version: int
    degraded: bool = False


@dataclass(frozen=True)
class Lease:
    work_key: str
    owner: str
    fencing_token: int
    expires_at: datetime


@dataclass(frozen=True)
class Checkpoint:
    checkpoint_id: UUID
    journal_key: str
    generation: int
    content_hash: str
    payload: dict[str, Any]


@dataclass(frozen=True)
class AuditEvent:
    event_id: UUID
    run_id: UUID
    sequence: int
    event_type: str
    payload: dict[str, Any]
    created_at: datetime


@dataclass(frozen=True)
class BudgetReservationRequest:
    reservation_id: UUID
    run_id: str
    phase: str
    provider: str
    amount_cents: int
    total_limit_cents: int
    phase_limit_cents: int | None
    provider_limit_cents: int | None


@dataclass(frozen=True)
class BudgetReservationRecord:
    reservation_id: UUID
    run_id: str
    phase: str
    provider: str
    reserved_cents: int
    actual_cents: int | None
    status: str


class RunRepository(Protocol):
    def create_run(self, contract: RunContract) -> RunRecord: ...

    def get_run(self, run_id: UUID) -> RunRecord: ...

    def transition_run(
        self,
        run_id: UUID,
        *,
        from_state: RunState,
        to_state: RunState,
        expected_version: int,
    ) -> RunRecord: ...

    def acquire_lease(
        self, work_key: str, owner: str, *, ttl_seconds: int, now: datetime
    ) -> Lease: ...

    def heartbeat_lease(
        self,
        work_key: str,
        owner: str,
        fencing_token: int,
        *,
        ttl_seconds: int,
        now: datetime,
    ) -> Lease: ...

    def commit_work(
        self, work_key: str, fencing_token: int, result_payload: dict[str, Any]
    ) -> None: ...

    def put_checkpoint(self, journal_key: str, payload: dict[str, Any]) -> Checkpoint: ...

    def get_latest_checkpoint(self, journal_key: str) -> Checkpoint | None: ...

    def delete_run(self, run_id: UUID) -> None: ...

    def mark_degraded(self, run_id: UUID, reason: dict[str, Any]) -> RunRecord: ...

    def close(self) -> None: ...


class AuditRepository(Protocol):
    def append(self, run_id: UUID, event_type: str, payload: dict[str, Any]) -> AuditEvent: ...

    def list(self, run_id: UUID) -> tuple[AuditEvent, ...]: ...

    def receipt(self, run_id: UUID, command: str, key: str) -> dict[str, Any] | None: ...

    def store_receipt(
        self, run_id: UUID, command: str, key: str, response: dict[str, Any]
    ) -> None: ...


class BudgetRepository(Protocol):
    def reserve_budget(self, request: BudgetReservationRequest) -> BudgetReservationRecord: ...

    def settle_budget(self, reservation_id: UUID, actual_cents: int) -> None: ...

    def budget_usage(self, run_id: str) -> tuple[BudgetReservationRecord, ...]: ...
