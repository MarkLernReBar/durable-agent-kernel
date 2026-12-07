from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from durable_agent_kernel.domain import OutcomeKind
from durable_agent_kernel.execution.models import RunRevision, WorkItem, WorkItemState
from durable_agent_kernel.execution.repository import AttemptCommit, AttemptSpec, ClaimedWork

NOW = datetime(2026, 7, 14, 12, 0, tzinfo=UTC)


def revision(
    *,
    revision_id: UUID | None = None,
    run_id: UUID | None = None,
    code_revision: str = "abc123",
    denominator_manifest_hash: str = "d" * 64,
    selected_entity_count: int = 2,
    required_phases: tuple[str, ...] = ("qualifying",),
    phase_expected_counts: dict[str, int] | None = None,
    denominator_phases: tuple[str, ...] = (),
    contract_hash: str = "c" * 64,
    source_snapshot_hash: str = "s" * 64,
    source_row_count: int = 4,
) -> RunRevision:
    return RunRevision(
        revision_id=revision_id or uuid4(),
        run_id=run_id or uuid4(),
        contract_hash=contract_hash,
        source_snapshot_hash=source_snapshot_hash,
        source_row_count=source_row_count,
        denominator_manifest_hash=denominator_manifest_hash,
        selected_entity_count=selected_entity_count,
        required_phases=required_phases,
        phase_expected_counts=phase_expected_counts
        or {phase: selected_entity_count for phase in required_phases},
        denominator_phases=denominator_phases,
        code_revision=code_revision,
        operator_registry_version="operators-v1",
        prompt_bundle_version="prompts-v1",
        schema_versions={"qualification": "1"},
        policy_versions={"scoring": "1"},
        provider_policy_hash="p" * 64,
        retry_policy_hash="r" * 64,
        concurrency_policy_hash="q" * 64,
        budget_policy_hash="b" * 64,
        created_at=NOW,
    )


def work_item(
    *,
    selected_revision: RunRevision | None = None,
    entity_id: str = "acct-1",
    dependency_hash: str = "a" * 64,
    state: WorkItemState = WorkItemState.PENDING,
) -> WorkItem:
    selected_revision = selected_revision or revision()
    return WorkItem(
        revision_id=selected_revision.revision_id,
        run_id=selected_revision.run_id,
        phase="qualifying",
        entity_kind="account",
        entity_id=entity_id,
        operation="qualify_account",
        dependency_hash=dependency_hash,
        state=state,
        updated_at=NOW,
    )


def attempt_spec() -> AttemptSpec:
    return AttemptSpec(
        operator_name="qualify_account",
        operator_version="1",
        prompt_version="1",
        input_schema_version="1",
        output_schema_version="1",
        provider="openrouter",
        model="fixture",
        input_hash="i" * 64,
        estimated_max_cost_cents=5,
        total_limit_cents=100,
        phase_limit_cents=80,
        provider_limit_cents=90,
        timeout_seconds=30,
        max_attempts=3,
    )


def success_commit(claim: ClaimedWork) -> AttemptCommit:
    return AttemptCommit(
        attempt_id=claim.attempt.attempt_id,
        work_key=claim.work_item.work_key,
        fencing_token=claim.work_item.fencing_token,
        outcome_kind=OutcomeKind.SUCCEEDED,
        reason_code=None,
        result_payload={"tier": "A"},
        evidence_payload={"source": "fixture"},
        actual_cost_cents=2,
    )
