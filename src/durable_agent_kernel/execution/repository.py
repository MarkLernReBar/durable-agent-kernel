from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from durable_agent_kernel.domain import OutcomeKind
from durable_agent_kernel.execution.models import (
    DeliveryCandidateManifest,
    LaneControllerState,
    PhaseContract,
    PhaseGateReport,
    PublicationIntent,
    PublicationState,
    RunRevision,
    RuntimeCounts,
    WorkAttempt,
    WorkCounts,
    WorkItem,
    WorkResult,
)


class ExecutionRepositoryError(RuntimeError):
    pass


class RevisionConflict(ExecutionRepositoryError):
    pass


class WorkMaterializationConflict(ExecutionRepositoryError):
    pass


class WorkClaimConflict(ExecutionRepositoryError):
    pass


class StaleAttemptCommit(ExecutionRepositoryError):
    pass


class LaneStateConflict(ExecutionRepositoryError):
    pass


class RecordNotFound(ExecutionRepositoryError):
    pass


@dataclass(frozen=True)
class ClaimedWork:
    work_item: WorkItem
    attempt: WorkAttempt


@dataclass(frozen=True)
class AttemptSpec:
    operator_name: str
    operator_version: str
    prompt_version: str
    input_schema_version: str
    output_schema_version: str
    provider: str
    model: str
    input_hash: str
    estimated_max_cost_cents: int
    total_limit_cents: int
    phase_limit_cents: int | None
    provider_limit_cents: int | None
    timeout_seconds: int
    max_attempts: int


@dataclass(frozen=True)
class AttemptCommit:
    attempt_id: UUID
    work_key: str
    fencing_token: int
    outcome_kind: OutcomeKind
    reason_code: str | None
    result_payload: dict[str, Any] | None
    evidence_payload: dict[str, Any] | None
    actual_cost_cents: int
    next_attempt_at: datetime | None = None


class ExecutionRepository(Protocol):
    def create_revision(self, revision: RunRevision) -> RunRevision: ...
    def get_revision(self, revision_id: UUID) -> RunRevision: ...
    def materialize_work(self, items: tuple[WorkItem, ...]) -> tuple[WorkItem, ...]: ...
    def claim_next(
        self,
        revision_id: UUID,
        *,
        phase: str,
        owner: str,
        now: datetime,
        lease_seconds: int,
        attempt_spec: AttemptSpec,
    ) -> ClaimedWork | None: ...
    def claim_available(
        self,
        revision_id: UUID,
        *,
        phase: str,
        owner: str,
        now: datetime,
        lease_seconds: int,
        limit: int,
        attempt_spec: AttemptSpec,
    ) -> tuple[ClaimedWork, ...]: ...
    def claim_work(
        self,
        work_key: str,
        *,
        owner: str,
        now: datetime,
        lease_seconds: int,
        attempt_spec: AttemptSpec,
    ) -> ClaimedWork: ...
    def heartbeat(
        self,
        work_key: str,
        owner: str,
        fencing_token: int,
        *,
        now: datetime,
        lease_seconds: int,
    ) -> WorkItem: ...
    def commit_attempt(self, commit: AttemptCommit, *, now: datetime) -> WorkItem: ...
    def recover_expired(self, revision_id: UUID, *, now: datetime) -> tuple[str, ...]: ...
    def list_work(self, revision_id: UUID, *, phase: str | None = None) -> tuple[WorkItem, ...]: ...
    def list_attempts(
        self, revision_id: UUID, *, phase: str | None = None
    ) -> tuple[WorkAttempt, ...]: ...
    def get_result(self, result_id: UUID) -> WorkResult: ...
    def list_results(self, revision_id: UUID) -> tuple[WorkResult, ...]: ...
    def ledger_watermark(self, revision_id: UUID) -> str: ...
    def store_phase_contract(self, contract: PhaseContract) -> PhaseContract: ...
    def list_phase_contracts(self, revision_id: UUID) -> tuple[PhaseContract, ...]: ...
    def store_gate_report(self, report: PhaseGateReport) -> PhaseGateReport: ...
    def latest_gate_report(self, revision_id: UUID, phase: str) -> PhaseGateReport | None: ...
    def get_lane_state(self, revision_id: UUID, phase: str) -> LaneControllerState: ...
    def list_lane_states(self, revision_id: UUID) -> tuple[LaneControllerState, ...]: ...
    def reserve_canary_slots(
        self,
        revision_id: UUID,
        phase: str,
        *,
        requested: int,
        now: datetime,
    ) -> int: ...
    def release_canary_slots(
        self,
        revision_id: UUID,
        phase: str,
        *,
        count: int,
        now: datetime,
    ) -> None: ...
    def set_lane_state(
        self, state: LaneControllerState, *, expected_version: int
    ) -> LaneControllerState: ...
    def store_candidate(self, manifest: DeliveryCandidateManifest) -> DeliveryCandidateManifest: ...
    def latest_candidate(self, revision_id: UUID) -> DeliveryCandidateManifest | None: ...
    def create_publication_intent(self, intent: PublicationIntent) -> PublicationIntent: ...
    def get_publication_intent(self, idempotency_key_hash: str) -> PublicationIntent | None: ...
    def update_publication_intent(
        self,
        intent: PublicationIntent,
        *,
        expected_state: PublicationState,
        expected_fencing_token: int,
    ) -> PublicationIntent: ...
    def renew_publication_lease(
        self,
        intent_id: UUID,
        *,
        writer_id: str,
        fencing_token: int,
        now: datetime,
        lease_seconds: float,
    ) -> PublicationIntent: ...
    def active_runtime_counts(self, revision_id: UUID, phase: str) -> RuntimeCounts: ...
    def count_work(self, revision_id: UUID) -> WorkCounts: ...
    def duplicate_result_count(self, revision_id: UUID) -> int: ...
    def stale_commit_count(self, revision_id: UUID) -> int: ...
    def total_cost(self, revision_id: UUID) -> int: ...
