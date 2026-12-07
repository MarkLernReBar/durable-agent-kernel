from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest

from durable_agent_kernel.execution.kernel import ExecutionKernel, PhaseBlocked
from durable_agent_kernel.execution.models import PhaseContract
from durable_agent_kernel.execution.reconcile import PhaseReconciler
from durable_agent_kernel.execution.scheduler import ExecutionScheduler
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from durable_agent_kernel.execution.supervisor import ExecutionSupervisor
from tests.execution.factories import NOW, revision, work_item
from tests.execution.scheduler_fixtures import (
    MutableClock,
    lane,
    registry_with,
    scheduler_attempt_spec,
    successful_observation,
)


class OneItemPlanner:
    def __init__(self, repository: SqlExecutionRepository, *, entity_id: str = "acct-1") -> None:
        self.repository = repository
        self.entity_id = entity_id

    def materialize(self, selected_revision, _contract) -> None:
        self.repository.materialize_work(
            (
                work_item(
                    selected_revision=selected_revision,
                    entity_id=self.entity_id,
                ),
            )
        )


def phase_contract(selected_revision) -> PhaseContract:
    return PhaseContract(
        contract_id=uuid4(),
        revision_id=selected_revision.revision_id,
        revision_hash=selected_revision.revision_hash,
        phase="qualifying",
        expected_count=1,
        denominator_manifest_hash=selected_revision.denominator_manifest_hash,
        required_result_fields=("tier",),
        created_at=NOW,
    )


def build_kernel(tmp_path: Path, invoke):
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(
        revision(code_revision="approved", selected_entity_count=1)
    )
    repository.set_lane_state(lane(selected_revision), expected_version=-1)
    scheduler = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=MutableClock(),
    )
    kernel = ExecutionKernel(
        repository=repository,
        planner=OneItemPlanner(repository),
        scheduler=scheduler,
        supervisor=ExecutionSupervisor(repository),
        reconciler=PhaseReconciler(repository),
        clock=MutableClock(),
    )
    return repository, selected_revision, kernel


def test_kernel_advances_only_after_exact_gate_passes(tmp_path: Path) -> None:
    async def invoke(_request):
        return successful_observation()

    repository, selected_revision, kernel = build_kernel(tmp_path, invoke)
    report = asyncio.run(kernel.execute_phase(selected_revision, phase_contract(selected_revision)))
    assert report.passed
    assert repository.latest_gate_report(selected_revision.revision_id, "qualifying") == report


def test_failed_phase_gate_raises_with_durable_blockers(tmp_path: Path) -> None:
    async def invoke(_request):
        observation = successful_observation()
        return observation.model_copy(update={"payload": {"tier": "Unknown"}})

    _repository, selected_revision, kernel = build_kernel(tmp_path, invoke)
    with pytest.raises(PhaseBlocked, match="forbidden_result_value") as captured:
        asyncio.run(kernel.execute_phase(selected_revision, phase_contract(selected_revision)))
    assert not captured.value.report.passed
