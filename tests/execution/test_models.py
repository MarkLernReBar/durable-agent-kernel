from __future__ import annotations

from datetime import timedelta
from uuid import uuid4

import pytest
from pydantic import ValidationError

from durable_agent_kernel.domain import OutcomeKind
from durable_agent_kernel.execution.models import (
    AttemptState,
    CircuitState,
    LaneControllerState,
    LaneMode,
    PhaseGateReport,
    PublicationIntent,
    PublicationState,
    WorkAttempt,
    WorkItemState,
)
from tests.execution.factories import NOW, revision, work_item


def test_work_key_changes_when_dependency_hash_changes() -> None:
    selected_revision = revision()
    first = work_item(selected_revision=selected_revision, dependency_hash="a" * 64)
    second = work_item(selected_revision=selected_revision, dependency_hash="b" * 64)

    assert first.work_key != second.work_key


def test_revision_hash_covers_denominator_and_code() -> None:
    run_id = uuid4()
    revision_id = uuid4()
    first = revision(revision_id=revision_id, run_id=run_id)
    second = revision(revision_id=revision_id, run_id=run_id, code_revision="def456")
    third = revision(
        revision_id=revision_id,
        run_id=run_id,
        denominator_manifest_hash="e" * 64,
    )

    assert len({first.revision_hash, second.revision_hash, third.revision_hash}) == 3


def test_revision_is_immutable() -> None:
    stored = revision()

    with pytest.raises(ValidationError):
        stored.code_revision = "changed"  # type: ignore[misc]


def test_selected_phase_counts_cannot_shrink_the_revision_denominator() -> None:
    with pytest.raises(ValidationError, match="selected entity denominator"):
        revision(
            selected_entity_count=100,
            required_phases=("enriching", "scoring"),
            phase_expected_counts={"enriching": 0, "scoring": 0},
            denominator_phases=("enriching", "scoring"),
        )


def test_unknown_is_not_a_work_item_state() -> None:
    assert "unknown" not in {state.value for state in WorkItemState}


def test_succeeded_work_requires_result_id() -> None:
    with pytest.raises(ValidationError, match="result_id"):
        work_item(state=WorkItemState.SUCCEEDED)


def test_completed_attempt_requires_completed_at() -> None:
    with pytest.raises(ValidationError, match="completed_at"):
        WorkAttempt(
            attempt_id=uuid4(),
            work_key="w" * 64,
            revision_id=uuid4(),
            fencing_token=1,
            operator_name="qualify",
            operator_version="1",
            prompt_version="1",
            input_schema_version="1",
            output_schema_version="1",
            provider="openrouter",
            model="fixture",
            reservation_id=uuid4(),
            state=AttemptState.SUCCEEDED,
            started_at=NOW,
            deadline_at=NOW + timedelta(seconds=30),
            outcome_kind=OutcomeKind.SUCCEEDED,
            input_hash="i" * 64,
            actual_cost_cents=1,
        )


def test_phase_report_counts_must_reconcile() -> None:
    with pytest.raises(ValidationError, match="selected_count"):
        PhaseGateReport(
            report_id=uuid4(),
            contract_id=uuid4(),
            revision_id=uuid4(),
            phase="qualifying",
            expected_count=2,
            selected_count=2,
            counts={WorkItemState.SUCCEEDED: 1},
            blocker_codes=(),
            passed=True,
            created_at=NOW,
        )


def test_lane_concurrency_must_stay_within_approved_bounds() -> None:
    with pytest.raises(ValidationError, match="concurrency"):
        LaneControllerState(
            revision_id=uuid4(),
            phase="qualifying",
            operator_name="qualify",
            mode=LaneMode.CANARY,
            circuit_state=CircuitState.CLOSED,
            minimum_concurrency=1,
            current_concurrency=5,
            maximum_concurrency=4,
            canary_target=2,
            updated_at=NOW,
        )


def test_completed_publication_requires_readback_hash() -> None:
    with pytest.raises(ValidationError, match="readback_manifest_hash"):
        PublicationIntent(
            intent_id=uuid4(),
            run_id=uuid4(),
            revision_id=uuid4(),
            candidate_id=uuid4(),
            idempotency_key_hash="k" * 64,
            destination="postgres://fixture",
            state=PublicationState.COMPLETED,
            expected_manifest_hash="m" * 64,
            created_at=NOW,
            updated_at=NOW,
        )
