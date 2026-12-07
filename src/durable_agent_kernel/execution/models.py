from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, computed_field, model_validator

from durable_agent_kernel.domain import OutcomeKind, canonical_hash


class WorkItemState(StrEnum):
    PENDING = "pending"
    BLOCKED_DEPENDENCY = "blocked_dependency"
    LEASED = "leased"
    RETRY_WAIT = "retry_wait"
    SUCCEEDED = "succeeded"
    EVIDENCE_BLOCKED = "evidence_blocked"
    QUARANTINED = "quarantined"
    PERMANENT_FAILED = "permanent_failed"
    CANCELLED = "cancelled"
    SUPERSEDED = "superseded"


class AttemptState(StrEnum):
    ACTIVE = "active"
    SUCCEEDED = "succeeded"
    RETRYABLE_FAILED = "retryable_failed"
    EVIDENCE_BLOCKED = "evidence_blocked"
    PERMANENT_FAILED = "permanent_failed"
    CANCELLED = "cancelled"


class LaneMode(StrEnum):
    CANARY = "canary"
    SCALED = "scaled"
    PAUSED = "paused"


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class PublicationState(StrEnum):
    INTENT = "intent"
    WRITING = "writing"
    VERIFYING = "verifying"
    COMPLETED = "completed"
    FAILED = "failed"


class RunRevision(BaseModel):
    model_config = ConfigDict(frozen=True)

    revision_id: UUID
    run_id: UUID
    contract_hash: str = Field(min_length=1)
    source_snapshot_hash: str = Field(min_length=1)
    source_row_count: int = Field(ge=0)
    denominator_manifest_hash: str = Field(min_length=1)
    selected_entity_count: int = Field(ge=0)
    required_phases: tuple[str, ...] = Field(min_length=1)
    phase_expected_counts: dict[str, int]
    denominator_phases: tuple[str, ...] = ()
    code_revision: str = Field(min_length=1)
    operator_registry_version: str = Field(min_length=1)
    prompt_bundle_version: str = Field(min_length=1)
    schema_versions: dict[str, str]
    policy_versions: dict[str, str]
    provider_policy_hash: str = Field(min_length=1)
    retry_policy_hash: str = Field(min_length=1)
    concurrency_policy_hash: str = Field(min_length=1)
    budget_policy_hash: str = Field(min_length=1)
    created_at: datetime

    @model_validator(mode="after")
    def required_phases_are_unique(self) -> RunRevision:
        if any(not phase.strip() for phase in self.required_phases):
            raise ValueError("required phases cannot be blank")
        if len(set(self.required_phases)) != len(self.required_phases):
            raise ValueError("required phases must be unique")
        if set(self.phase_expected_counts) != set(self.required_phases):
            raise ValueError("phase expected counts must exactly match required phases")
        if any(count < 0 for count in self.phase_expected_counts.values()):
            raise ValueError("phase expected counts cannot be negative")
        for selected_phase in self.denominator_phases:
            if selected_phase not in self.phase_expected_counts:
                raise ValueError(
                    f"denominator phase {selected_phase} must appear in required_phases"
                )
            if self.phase_expected_counts[selected_phase] != self.selected_entity_count:
                raise ValueError(
                    f"{selected_phase} count must equal the selected entity denominator"
                )
        return self

    @computed_field  # type: ignore[prop-decorator]
    @property
    def revision_hash(self) -> str:
        values = self.model_dump(mode="json", exclude={"revision_hash"})
        return canonical_hash(values)


class WorkItem(BaseModel):
    model_config = ConfigDict(frozen=True)

    revision_id: UUID
    run_id: UUID
    phase: str = Field(min_length=1)
    entity_kind: str = Field(min_length=1)
    entity_id: str = Field(min_length=1)
    operation: str = Field(min_length=1)
    dependency_hash: str = Field(min_length=1)
    state: WorkItemState
    required: bool = True
    attempt_count: int = Field(default=0, ge=0)
    lease_owner: str | None = None
    fencing_token: int = Field(default=0, ge=0)
    lease_expires_at: datetime | None = None
    next_attempt_at: datetime | None = None
    terminal_reason: str | None = None
    result_id: UUID | None = None
    updated_at: datetime

    @computed_field  # type: ignore[prop-decorator]
    @property
    def work_key(self) -> str:
        return canonical_hash(
            {
                "revision_id": str(self.revision_id),
                "phase": self.phase,
                "entity_kind": self.entity_kind,
                "entity_id": self.entity_id,
                "operation": self.operation,
                "dependency_hash": self.dependency_hash,
            }
        )

    @model_validator(mode="after")
    def state_fields_are_consistent(self) -> WorkItem:
        if self.state is WorkItemState.SUCCEEDED and self.result_id is None:
            raise ValueError("succeeded work requires result_id")
        if self.state is WorkItemState.LEASED and (
            self.lease_owner is None or self.fencing_token < 1 or self.lease_expires_at is None
        ):
            raise ValueError("leased work requires owner, fencing token, and expiry")
        if self.state is not WorkItemState.LEASED and (
            self.lease_owner is not None or self.lease_expires_at is not None
        ):
            raise ValueError("only leased work may retain lease metadata")
        return self


class WorkAttempt(BaseModel):
    model_config = ConfigDict(frozen=True)

    attempt_id: UUID
    work_key: str = Field(min_length=1)
    revision_id: UUID
    fencing_token: int = Field(ge=1)
    operator_name: str = Field(min_length=1)
    operator_version: str = Field(min_length=1)
    prompt_version: str = Field(min_length=1)
    input_schema_version: str = Field(min_length=1)
    output_schema_version: str = Field(min_length=1)
    provider: str = Field(min_length=1)
    model: str = Field(min_length=1)
    reservation_id: UUID
    max_attempts: int = Field(default=1, ge=1)
    state: AttemptState
    started_at: datetime
    deadline_at: datetime
    completed_at: datetime | None = None
    outcome_kind: OutcomeKind | None = None
    reason_code: str | None = None
    input_hash: str = Field(min_length=1)
    evidence_hash: str | None = None
    output_hash: str | None = None
    error_hash: str | None = None
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    actual_cost_cents: int | None = Field(default=None, ge=0)
    next_attempt_at: datetime | None = None

    @model_validator(mode="after")
    def completion_fields_are_consistent(self) -> WorkAttempt:
        if self.deadline_at <= self.started_at:
            raise ValueError("deadline_at must be after started_at")
        completed = self.state is not AttemptState.ACTIVE
        if completed and self.completed_at is None:
            raise ValueError("completed attempts require completed_at")
        if completed and self.outcome_kind is None:
            raise ValueError("completed attempts require outcome_kind")
        if not completed and (self.completed_at is not None or self.outcome_kind is not None):
            raise ValueError("active attempts cannot have completion fields")
        return self


class WorkResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    result_id: UUID
    work_key: str = Field(min_length=1)
    revision_id: UUID
    attempt_id: UUID
    payload: dict[str, Any]
    evidence: dict[str, Any]
    created_at: datetime

    @computed_field  # type: ignore[prop-decorator]
    @property
    def payload_hash(self) -> str:
        return canonical_hash(self.payload)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def evidence_hash(self) -> str:
        return canonical_hash(self.evidence)


class PhaseContract(BaseModel):
    model_config = ConfigDict(frozen=True)

    contract_id: UUID
    revision_id: UUID
    revision_hash: str = Field(min_length=1)
    phase: str = Field(min_length=1)
    expected_count: int = Field(ge=0)
    denominator_manifest_hash: str = Field(min_length=1)
    required_result_fields: tuple[str, ...] = ()
    forbidden_result_values: tuple[str, ...] = ("unknown", "review")
    allowed_quarantine_reasons: dict[str, int] = Field(default_factory=dict)
    require_primary_success: bool = False
    created_at: datetime

    @computed_field  # type: ignore[prop-decorator]
    @property
    def contract_hash(self) -> str:
        values = self.model_dump(mode="json", exclude={"contract_hash"})
        return canonical_hash(values)


class PhaseGateReport(BaseModel):
    model_config = ConfigDict(frozen=True)

    report_id: UUID
    contract_id: UUID
    revision_id: UUID
    phase: str = Field(min_length=1)
    expected_count: int = Field(ge=0)
    selected_count: int = Field(ge=0)
    counts: dict[WorkItemState, int]
    blocker_codes: tuple[str, ...]
    passed: bool
    created_at: datetime

    @model_validator(mode="after")
    def counts_are_consistent(self) -> PhaseGateReport:
        if sum(self.counts.values()) != self.selected_count:
            raise ValueError("state counts must equal selected_count")
        if self.passed and self.blocker_codes:
            raise ValueError("passing report cannot contain blocker_codes")
        return self

    @computed_field  # type: ignore[prop-decorator]
    @property
    def report_hash(self) -> str:
        values = self.model_dump(mode="json", exclude={"report_hash"})
        return canonical_hash(values)


class LaneObservation(BaseModel):
    model_config = ConfigDict(frozen=True)

    succeeded: bool
    reason_code: str | None = None
    latency_ms: int = Field(ge=0)
    cost_cents: int = Field(ge=0)
    output_valid: bool = True
    created_at: datetime


class LaneControllerState(BaseModel):
    model_config = ConfigDict(frozen=True)

    revision_id: UUID
    phase: str = Field(min_length=1)
    operator_name: str = Field(min_length=1)
    mode: LaneMode
    circuit_state: CircuitState
    minimum_concurrency: int = Field(ge=0)
    current_concurrency: int = Field(ge=0)
    maximum_concurrency: int = Field(ge=1)
    canary_target: int = Field(ge=1)
    canary_completed: int = Field(default=0, ge=0)
    canary_reserved: int = Field(default=0, ge=0)
    rolling_observations: tuple[LaneObservation, ...] = ()
    version: int = Field(default=0, ge=0)
    updated_at: datetime

    @model_validator(mode="after")
    def concurrency_is_bounded(self) -> LaneControllerState:
        if self.minimum_concurrency > self.maximum_concurrency:
            raise ValueError("minimum concurrency exceeds maximum concurrency")
        if self.circuit_state is CircuitState.OPEN:
            if self.current_concurrency != 0:
                raise ValueError("open circuit requires zero concurrency")
        elif not self.minimum_concurrency <= self.current_concurrency <= self.maximum_concurrency:
            raise ValueError("current concurrency is outside approved concurrency bounds")
        if (
            self.mode is LaneMode.CANARY
            and self.canary_completed + self.canary_reserved > self.canary_target
        ):
            raise ValueError("canary completed and reserved slots exceed target")
        return self


class DeliveryCandidateManifest(BaseModel):
    model_config = ConfigDict(frozen=True)

    candidate_id: UUID
    run_id: UUID
    revision_id: UUID
    revision_hash: str = Field(min_length=1)
    ledger_watermark: str = Field(min_length=1)
    phase_report_hashes: dict[str, str]
    denominator_manifest_hash: str = Field(min_length=1)
    selected_entity_count: int = Field(ge=0)
    included_entity_count: int = Field(ge=0)
    included_secondary_count: int = Field(default=0, ge=0)
    artifact_hashes: dict[str, str]
    created_at: datetime

    @computed_field  # type: ignore[prop-decorator]
    @property
    def manifest_hash(self) -> str:
        values = self.model_dump(mode="json", exclude={"manifest_hash"})
        return canonical_hash(values)


class PublicationIntent(BaseModel):
    model_config = ConfigDict(frozen=True)

    intent_id: UUID
    run_id: UUID
    revision_id: UUID
    candidate_id: UUID
    idempotency_key_hash: str = Field(min_length=1)
    destination: str = Field(min_length=1)
    state: PublicationState
    writer_id: str | None = None
    fencing_token: int = Field(default=0, ge=0)
    lease_expires_at: datetime | None = None
    expected_manifest_hash: str = Field(min_length=1)
    readback_manifest_hash: str | None = None
    created_at: datetime
    updated_at: datetime

    @model_validator(mode="after")
    def completed_intent_has_readback(self) -> PublicationIntent:
        if self.state is PublicationState.WRITING and (
            self.writer_id is None or self.fencing_token < 1 or self.lease_expires_at is None
        ):
            raise ValueError("writing publication requires owner, fence, and lease")
        if self.state is not PublicationState.WRITING and (
            self.writer_id is not None or self.lease_expires_at is not None
        ):
            raise ValueError("only writing publication may retain owner and lease")
        if self.state is PublicationState.COMPLETED:
            if self.readback_manifest_hash is None:
                raise ValueError("completed publication requires readback_manifest_hash")
            if self.readback_manifest_hash != self.expected_manifest_hash:
                raise ValueError("readback_manifest_hash must equal expected_manifest_hash")
        return self


class RuntimeCounts(BaseModel):
    model_config = ConfigDict(frozen=True)

    active_attempts: int = Field(ge=0)
    active_leases: int = Field(ge=0)
    active_reservations: int = Field(ge=0)


class WorkCounts(BaseModel):
    model_config = ConfigDict(frozen=True)

    selected: int = Field(ge=0)
    by_state: dict[WorkItemState, int]

    @model_validator(mode="after")
    def state_counts_are_complete(self) -> WorkCounts:
        if sum(self.by_state.values()) != self.selected:
            raise ValueError("work state counts must equal selected")
        return self
