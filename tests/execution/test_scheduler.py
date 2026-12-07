from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

from durable_agent_kernel.domain import OutcomeKind
from durable_agent_kernel.execution.models import CircuitState, LaneMode, WorkItemState
from durable_agent_kernel.execution.operators import ExecutionOperatorRegistry, OperatorObservation
from durable_agent_kernel.execution.scheduler import ExecutionScheduler, SchedulerStatus
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from durable_agent_kernel.execution.supervisor import ExecutionSupervisor
from tests.execution.factories import NOW, attempt_spec, revision, work_item
from tests.execution.scheduler_fixtures import (
    MutableClock,
    lane,
    registry_with,
    scheduler_attempt_spec,
    successful_observation,
)


def test_scheduler_blocks_runtime_revision_mismatch(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.set_lane_state(lane(selected_revision), expected_version=-1)

    async def invoke(_request):
        return successful_observation()

    scheduler = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="different",
        clock=MutableClock(),
    )
    result = asyncio.run(scheduler.run_once(selected_revision, "qualifying"))
    assert result.status is SchedulerStatus.BLOCKED
    assert result.reason_code == "revision_mismatch"
    assert repository.list_work(selected_revision.revision_id)[0].state is WorkItemState.PENDING


def test_restart_skips_committed_work(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.set_lane_state(lane(selected_revision), expected_version=-1)

    async def invoke(_request):
        return successful_observation()

    first = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=MutableClock(),
        worker_id="process-1",
    )
    assert asyncio.run(first.run_once(selected_revision, "qualifying")).progressed == 1
    restarted = ExecutionScheduler(
        repository=repository,
        registry=first.registry,
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=MutableClock(),
        worker_id="process-2",
    )
    assert (
        asyncio.run(restarted.run_once(selected_revision, "qualifying")).status
        is SchedulerStatus.IDLE
    )
    assert len(repository.list_attempts(selected_revision.revision_id)) == 1


def test_expired_uncommitted_work_is_reclaimed_after_restart(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    clock = MutableClock()
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.set_lane_state(lane(selected_revision), expected_version=-1)
    repository.claim_next(
        selected_revision.revision_id,
        phase="qualifying",
        owner="dead-process",
        now=NOW,
        lease_seconds=5,
        attempt_spec=attempt_spec(),
    )
    clock.current = NOW + timedelta(seconds=6)
    report = ExecutionSupervisor(repository).reconcile(
        selected_revision.revision_id, now=clock.current
    )
    assert len(report.recovered_work_keys) == 1

    async def invoke(_request):
        return successful_observation()

    scheduler = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=clock,
    )
    assert asyncio.run(scheduler.run_once(selected_revision, "qualifying")).progressed == 1
    assert repository.list_work(selected_revision.revision_id)[0].state is WorkItemState.SUCCEEDED
    assert len(repository.list_attempts(selected_revision.revision_id)) == 2


def test_retryable_failure_is_not_immediately_reclaimed(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.set_lane_state(lane(selected_revision), expected_version=-1)

    async def invoke(_request):
        return OperatorObservation.failed(
            OutcomeKind.RETRYABLE_FAILURE,
            "provider_502",
            retry_after_seconds=30,
        )

    scheduler = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=MutableClock(),
    )
    assert asyncio.run(scheduler.run_once(selected_revision, "qualifying")).progressed == 1
    assert (
        asyncio.run(scheduler.run_once(selected_revision, "qualifying")).status
        is SchedulerStatus.IDLE
    )
    item = repository.list_work(selected_revision.revision_id)[0]
    assert item.state is WorkItemState.RETRY_WAIT
    assert item.next_attempt_at == NOW + timedelta(seconds=30)


def test_retry_exhaustion_becomes_explicit_permanent_failure(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.set_lane_state(lane(selected_revision), expected_version=-1)

    async def invoke(_request):
        return OperatorObservation.failed(
            OutcomeKind.RETRYABLE_FAILURE,
            "provider_502",
            retry_after_seconds=0,
        )

    scheduler = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=replace(scheduler_attempt_spec(), max_attempts=2),
        runtime_code_revision="approved",
        clock=MutableClock(),
    )
    asyncio.run(scheduler.run_until_idle(selected_revision, "qualifying"))
    item = repository.list_work(selected_revision.revision_id)[0]
    assert item.state is WorkItemState.PERMANENT_FAILED
    assert item.terminal_reason == "retry_exhausted:provider_502"
    assert len(repository.list_attempts(selected_revision.revision_id)) == 2


def test_missing_registered_operator_blocks_without_claiming(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.set_lane_state(lane(selected_revision), expected_version=-1)
    scheduler = ExecutionScheduler(
        repository=repository,
        registry=ExecutionOperatorRegistry(available_tools=set()),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=MutableClock(),
    )
    result = asyncio.run(scheduler.run_once(selected_revision, "qualifying"))
    assert result.status is SchedulerStatus.BLOCKED
    assert result.reason_code == "operator_not_registered"
    assert repository.list_work(selected_revision.revision_id)[0].state is WorkItemState.PENDING


def test_canary_claims_only_remaining_sample_before_scaling(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work(
        tuple(
            work_item(selected_revision=selected_revision, entity_id=f"acct-{index}")
            for index in range(6)
        )
    )
    canary = lane(selected_revision, concurrency=6).model_copy(
        update={
            "mode": LaneMode.CANARY,
            "circuit_state": CircuitState.CLOSED,
            "canary_target": 2,
            "canary_completed": 0,
        }
    )
    repository.set_lane_state(canary, expected_version=-1)

    async def invoke(_request):
        return successful_observation()

    scheduler = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=MutableClock(),
    )
    result = asyncio.run(scheduler.run_once(selected_revision, "qualifying"))
    assert result.progressed == 2
    assert len(repository.list_attempts(selected_revision.revision_id)) == 2


def test_repeated_lease_expiry_stops_at_retry_ceiling(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    spec = replace(attempt_spec(), max_attempts=2)
    for attempt_number in range(2):
        claim = repository.claim_next(
            selected_revision.revision_id,
            phase="qualifying",
            owner=f"dead-{attempt_number}",
            now=NOW + timedelta(seconds=attempt_number * 10),
            lease_seconds=5,
            attempt_spec=spec,
        )
        assert claim is not None
        repository.recover_expired(
            selected_revision.revision_id,
            now=NOW + timedelta(seconds=attempt_number * 10 + 6),
        )
    item = repository.list_work(selected_revision.revision_id)[0]
    assert item.state is WorkItemState.PERMANENT_FAILED
    assert item.terminal_reason == "retry_exhausted:worker_lease_expired"
    assert repository.total_cost(selected_revision.revision_id) == 10


def test_scheduler_heartbeats_while_operator_is_running(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.set_lane_state(lane(selected_revision), expected_version=-1)
    heartbeat_calls = 0
    original_heartbeat = repository.heartbeat

    def counted_heartbeat(*args, **kwargs):
        nonlocal heartbeat_calls
        heartbeat_calls += 1
        return original_heartbeat(*args, **kwargs)

    repository.heartbeat = counted_heartbeat  # type: ignore[method-assign]

    async def invoke(_request):
        await asyncio.sleep(0.04)
        return successful_observation()

    scheduler = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=MutableClock(),
        heartbeat_interval_seconds=0.01,
    )
    assert asyncio.run(scheduler.run_once(selected_revision, "qualifying")).progressed == 1
    assert heartbeat_calls >= 2


def test_scheduler_blocks_unsafe_lease_deadline_configuration(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.set_lane_state(lane(selected_revision), expected_version=-1)

    async def invoke(_request):
        return successful_observation()

    scheduler = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=MutableClock(),
        lease_seconds=10,
    )
    result = asyncio.run(scheduler.run_once(selected_revision, "qualifying"))
    assert result.status is SchedulerStatus.BLOCKED
    assert result.reason_code == "lease_shorter_than_attempt_deadline"


def test_scheduler_commits_real_provider_cost_above_reservation(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(code_revision="approved"))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    repository.set_lane_state(lane(selected_revision), expected_version=-1)

    async def invoke(_request):
        return OperatorObservation.succeeded(
            payload={"tier": "A"},
            evidence={"source": "fixture"},
            model_calls=1,
            tool_calls=1,
            actual_cost_cents=9,
        )

    scheduler = ExecutionScheduler(
        repository=repository,
        registry=registry_with(invoke),
        attempt_spec=scheduler_attempt_spec(),
        runtime_code_revision="approved",
        clock=MutableClock(),
    )
    assert asyncio.run(scheduler.run_once(selected_revision, "qualifying")).progressed == 1
    item = repository.list_work(selected_revision.revision_id)[0]
    assert item.state is WorkItemState.PERMANENT_FAILED
    assert item.terminal_reason == "operator_cost_limit_exceeded"
    assert repository.total_cost(selected_revision.revision_id) == 9
