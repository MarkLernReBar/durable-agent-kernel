from __future__ import annotations

from itertools import product
from uuid import uuid4

import pytest
from pydantic import ValidationError

from durable_agent_kernel.execution.models import PhaseGateReport, WorkItemState
from tests.execution.factories import NOW


def test_generated_count_vectors_reconcile_exactly() -> None:
    states = (
        WorkItemState.PENDING,
        WorkItemState.SUCCEEDED,
        WorkItemState.RETRY_WAIT,
        WorkItemState.EVIDENCE_BLOCKED,
    )
    for vector in product(range(3), repeat=len(states)):
        counts = {state: count for state, count in zip(states, vector, strict=True) if count}
        selected = sum(vector)
        report = PhaseGateReport(
            report_id=uuid4(),
            contract_id=uuid4(),
            revision_id=uuid4(),
            phase="qualifying",
            expected_count=selected,
            selected_count=selected,
            counts=counts,
            blocker_codes=() if not selected else ("fixture",),
            passed=not selected,
            created_at=NOW,
        )
        assert sum(report.counts.values()) == report.selected_count


def test_any_arithmetic_drift_is_rejected() -> None:
    with pytest.raises(ValidationError, match="selected_count"):
        PhaseGateReport(
            report_id=uuid4(),
            contract_id=uuid4(),
            revision_id=uuid4(),
            phase="qualifying",
            expected_count=3,
            selected_count=3,
            counts={WorkItemState.SUCCEEDED: 2},
            blocker_codes=("count_mismatch",),
            passed=False,
            created_at=NOW,
        )
