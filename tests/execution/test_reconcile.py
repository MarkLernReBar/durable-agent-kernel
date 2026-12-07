from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from durable_agent_kernel.execution.models import PhaseContract, WorkItemState
from durable_agent_kernel.execution.reconcile import PhaseReconciler
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from tests.execution.factories import NOW, attempt_spec, revision, success_commit, work_item


def contract_for(selected_revision, expected_count: int) -> PhaseContract:
    return PhaseContract(
        contract_id=uuid4(),
        revision_id=selected_revision.revision_id,
        revision_hash=selected_revision.revision_hash,
        phase="qualifying",
        expected_count=expected_count,
        denominator_manifest_hash=selected_revision.denominator_manifest_hash,
        required_result_fields=("tier",),
        created_at=NOW,
    )


@pytest.mark.parametrize(
    "blocking_state",
    [
        WorkItemState.PENDING,
        WorkItemState.BLOCKED_DEPENDENCY,
        WorkItemState.LEASED,
        WorkItemState.RETRY_WAIT,
        WorkItemState.EVIDENCE_BLOCKED,
        WorkItemState.PERMANENT_FAILED,
    ],
)
def test_required_unresolved_work_blocks_phase(
    tmp_path: Path, blocking_state: WorkItemState
) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / f"{blocking_state.value}.db")
    selected_revision = repository.create_revision(revision(selected_entity_count=1))
    initial_state = (
        WorkItemState.PENDING if blocking_state is WorkItemState.LEASED else blocking_state
    )
    repository.materialize_work(
        (work_item(selected_revision=selected_revision, state=initial_state),)
    )
    if blocking_state is WorkItemState.LEASED:
        repository.claim_next(
            selected_revision.revision_id,
            phase="qualifying",
            owner="worker-a",
            now=NOW,
            lease_seconds=30,
            attempt_spec=attempt_spec(),
        )
    report = PhaseReconciler(repository).evaluate(
        selected_revision, contract_for(selected_revision, 1), NOW
    )
    assert not report.passed
    assert blocking_state.value in report.blocker_codes


def test_unknown_qualification_result_blocks_phase(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(selected_entity_count=1))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    claim = repository.claim_next(
        selected_revision.revision_id,
        phase="qualifying",
        owner="worker-a",
        now=NOW,
        lease_seconds=30,
        attempt_spec=attempt_spec(),
    )
    assert claim is not None
    commit = success_commit(claim)
    repository.commit_attempt(
        commit.__class__(**{**commit.__dict__, "result_payload": {"tier": "Unknown"}}),
        now=NOW,
    )

    report = PhaseReconciler(repository).evaluate(
        selected_revision, contract_for(selected_revision, 1), NOW
    )
    assert not report.passed
    assert "forbidden_result_value" in report.blocker_codes


def test_exact_success_passes_and_is_persisted(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(selected_entity_count=1))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    claim = repository.claim_next(
        selected_revision.revision_id,
        phase="qualifying",
        owner="worker-a",
        now=NOW,
        lease_seconds=30,
        attempt_spec=attempt_spec(),
    )
    assert claim is not None
    repository.commit_attempt(success_commit(claim), now=NOW)
    contract = contract_for(selected_revision, 1)

    report = PhaseReconciler(repository).evaluate(selected_revision, contract, NOW)

    assert report.passed
    assert report.counts == {WorkItemState.SUCCEEDED: 1}
    assert repository.latest_gate_report(selected_revision.revision_id, "qualifying") == report


def test_contract_revision_and_denominator_must_match(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(selected_entity_count=0))
    contract = contract_for(selected_revision, 0).model_copy(
        update={"denominator_manifest_hash": "wrong"}
    )
    report = PhaseReconciler(repository).evaluate(selected_revision, contract, NOW)
    assert not report.passed
    assert "denominator_mismatch" in report.blocker_codes


def test_primary_required_rejects_fallback_success(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(selected_entity_count=1))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    claim = repository.claim_next(
        selected_revision.revision_id,
        phase="qualifying",
        owner="worker-a",
        now=NOW,
        lease_seconds=30,
        attempt_spec=attempt_spec(),
    )
    assert claim is not None
    commit = success_commit(claim)
    repository.commit_attempt(
        commit.__class__(**{**commit.__dict__, "reason_code": "fallback_success"}), now=NOW
    )
    contract = contract_for(selected_revision, 1).model_copy(
        update={"require_primary_success": True}
    )
    report = PhaseReconciler(repository).evaluate(selected_revision, contract, NOW)
    assert not report.passed
    assert "degraded_fallback" in report.blocker_codes
