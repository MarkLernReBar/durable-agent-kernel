from __future__ import annotations

from collections import Counter
from datetime import datetime
from typing import Any
from uuid import uuid4

from durable_agent_kernel.execution.models import (
    AttemptState,
    PhaseContract,
    PhaseGateReport,
    RunRevision,
    WorkItem,
    WorkItemState,
)
from durable_agent_kernel.execution.repository import ExecutionRepository


class PhaseReconciler:
    """Build a phase verdict only from committed execution-ledger truth."""

    def __init__(self, repository: ExecutionRepository) -> None:
        self.repository = repository

    def evaluate(
        self,
        revision: RunRevision,
        contract: PhaseContract,
        now: datetime,
    ) -> PhaseGateReport:
        items = self.repository.list_work(revision.revision_id, phase=contract.phase)
        counts = Counter(item.state for item in items)
        blockers: set[str] = set()

        if (
            contract.revision_id != revision.revision_id
            or contract.revision_hash != revision.revision_hash
        ):
            blockers.add("revision_mismatch")
        if contract.denominator_manifest_hash != revision.denominator_manifest_hash:
            blockers.add("denominator_mismatch")
        if revision.phase_expected_counts.get(contract.phase) != contract.expected_count:
            blockers.add("expected_count_revision_mismatch")
        if len(items) != contract.expected_count:
            blockers.add("count_mismatch")

        blockers.update(_state_blockers(items, contract))
        blockers.update(_result_blockers(self.repository, items, contract))
        blockers.update(_attempt_blockers(self.repository, revision, contract))

        runtime = self.repository.active_runtime_counts(revision.revision_id, contract.phase)
        if runtime.active_attempts:
            blockers.add("active_attempts")
        if runtime.active_leases:
            blockers.add("active_leases")
        if runtime.active_reservations:
            blockers.add("active_reservations")

        report = PhaseGateReport(
            report_id=uuid4(),
            contract_id=contract.contract_id,
            revision_id=revision.revision_id,
            phase=contract.phase,
            expected_count=contract.expected_count,
            selected_count=len(items),
            counts=dict(counts),
            blocker_codes=tuple(sorted(blockers)),
            passed=not blockers,
            created_at=now,
        )
        return self.repository.store_gate_report(report)


def _state_blockers(items: tuple[WorkItem, ...], contract: PhaseContract) -> set[str]:
    blockers: set[str] = set()
    quarantines: Counter[str] = Counter()
    for item in items:
        if not item.required or item.state is WorkItemState.SUCCEEDED:
            continue
        if item.state is WorkItemState.QUARANTINED:
            reason = item.terminal_reason or "unspecified"
            quarantines[reason] += 1
            continue
        blockers.add(item.state.value)

    for reason, count in quarantines.items():
        allowed = contract.allowed_quarantine_reasons.get(reason)
        if allowed is None:
            blockers.add("quarantined")
            blockers.add(f"quarantine_reason:{reason}")
        elif count > allowed:
            blockers.add("quarantine_ceiling_exceeded")
            blockers.add(f"quarantine_reason:{reason}")
    return blockers


def _result_blockers(
    repository: ExecutionRepository,
    items: tuple[WorkItem, ...],
    contract: PhaseContract,
) -> set[str]:
    blockers: set[str] = set()
    forbidden = {value.casefold() for value in contract.forbidden_result_values}
    for item in items:
        if item.state is not WorkItemState.SUCCEEDED:
            continue
        if item.result_id is None:
            blockers.add("missing_result")
            continue
        result = repository.get_result(item.result_id)
        if result.revision_id != contract.revision_id or result.work_key != item.work_key:
            blockers.add("stale_result")
        for field in contract.required_result_fields:
            found, value = _read_field(result.payload, field)
            if not found or value is None or value == "":
                blockers.add("missing_result_field")
                blockers.add(f"missing_result_field:{field}")
        if any(
            isinstance(value, str) and value.strip().casefold() in forbidden
            for value in _walk_values(result.payload)
        ):
            blockers.add("forbidden_result_value")
    return blockers


def _attempt_blockers(
    repository: ExecutionRepository,
    revision: RunRevision,
    contract: PhaseContract,
) -> set[str]:
    if not contract.require_primary_success:
        return set()
    attempts = repository.list_attempts(revision.revision_id, phase=contract.phase)
    if any(
        attempt.state is AttemptState.SUCCEEDED
        and attempt.reason_code in {"fallback_success", "degraded_fallback"}
        for attempt in attempts
    ):
        return {"degraded_fallback"}
    return set()


def _read_field(payload: dict[str, Any], path: str) -> tuple[bool, Any]:
    current: Any = payload
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            return False, None
        current = current[part]
    return True, current


def _walk_values(value: Any) -> list[Any]:
    if isinstance(value, dict):
        return [nested for item in value.values() for nested in _walk_values(item)]
    if isinstance(value, list | tuple):
        return [nested for item in value for nested in _walk_values(item)]
    return [value]
