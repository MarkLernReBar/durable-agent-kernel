from __future__ import annotations

from datetime import timedelta
from pathlib import Path

from durable_agent_kernel.execution.models import (
    AttemptState,
    CircuitState,
    LaneMode,
    WorkItemState,
)
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from durable_agent_kernel.execution.supervisor import ExecutionSupervisor
from tests.execution.factories import NOW, attempt_spec, revision, work_item
from tests.execution.scheduler_fixtures import lane


def test_supervisor_recovery_is_idempotent(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision())
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.claim_next(
        selected_revision.revision_id,
        phase="qualifying",
        owner="dead-worker",
        now=NOW,
        lease_seconds=5,
        attempt_spec=attempt_spec(),
    )
    supervisor = ExecutionSupervisor(repository)
    first = supervisor.reconcile(selected_revision.revision_id, now=NOW + timedelta(seconds=6))
    second = supervisor.reconcile(selected_revision.revision_id, now=NOW + timedelta(seconds=6))
    assert len(first.recovered_work_keys) == 1
    assert second.recovered_work_keys == ()
    assert repository.list_work(selected_revision.revision_id)[0].state is WorkItemState.RETRY_WAIT
    assert (
        repository.list_attempts(selected_revision.revision_id)[0].state
        is AttemptState.RETRYABLE_FAILED
    )
    assert (
        repository.active_runtime_counts(
            selected_revision.revision_id, "qualifying"
        ).active_reservations
        == 0
    )


def test_supervisor_reopens_circuit_as_bounded_half_open_canary(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision())
    opened = lane(selected_revision).model_copy(
        update={
            "mode": LaneMode.PAUSED,
            "circuit_state": CircuitState.OPEN,
            "current_concurrency": 0,
            "updated_at": NOW,
        }
    )
    repository.set_lane_state(opened, expected_version=-1)
    supervisor = ExecutionSupervisor(repository, circuit_recovery_seconds=30)
    early = supervisor.reconcile(selected_revision.revision_id, now=NOW + timedelta(seconds=29))
    assert early.reopened_lanes == ()
    recovered = supervisor.reconcile(selected_revision.revision_id, now=NOW + timedelta(seconds=30))
    assert recovered.reopened_lanes == ("qualifying",)
    lane_state = repository.get_lane_state(selected_revision.revision_id, "qualifying")
    assert lane_state.circuit_state is CircuitState.HALF_OPEN
    assert lane_state.mode is LaneMode.CANARY
    assert lane_state.current_concurrency == lane_state.minimum_concurrency
