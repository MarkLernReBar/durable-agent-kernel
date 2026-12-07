from __future__ import annotations

from pathlib import Path
from uuid import uuid4

from durable_agent_kernel.execution.controller import LaneController, LaneControllerPolicy
from durable_agent_kernel.execution.models import (
    CircuitState,
    LaneControllerState,
    LaneMode,
    LaneObservation,
)
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from tests.execution.factories import NOW


def lane_state(**updates: object) -> LaneControllerState:
    values = {
        "revision_id": uuid4(),
        "phase": "qualifying",
        "operator_name": "qualify_account",
        "mode": LaneMode.CANARY,
        "circuit_state": CircuitState.CLOSED,
        "minimum_concurrency": 1,
        "current_concurrency": 1,
        "maximum_concurrency": 4,
        "canary_target": 2,
        "updated_at": NOW,
    }
    values.update(updates)
    return LaneControllerState(**values)


def observation(*, success: bool = True, reason_code: str | None = None) -> LaneObservation:
    return LaneObservation(
        succeeded=success,
        reason_code=reason_code,
        latency_ms=20,
        cost_cents=1,
        output_valid=success,
        created_at=NOW,
    )


def test_recursion_failure_opens_canary_circuit() -> None:
    changed = LaneController().record(
        lane_state(), observation(success=False, reason_code="recursion_limit")
    )
    assert changed.circuit_state is CircuitState.OPEN
    assert changed.current_concurrency == 0


def test_canary_scales_only_after_complete_healthy_sample() -> None:
    controller = LaneController(LaneControllerPolicy(window_size=2, failure_threshold=2))
    first = controller.record(lane_state(), observation())
    assert first.mode is LaneMode.CANARY
    assert first.current_concurrency == 1
    second = controller.record(first, observation())
    assert second.mode is LaneMode.SCALED
    assert second.current_concurrency == 2


def test_rate_limit_drops_concurrency_immediately() -> None:
    changed = LaneController().record(
        lane_state(mode=LaneMode.SCALED, current_concurrency=3),
        observation(success=False, reason_code="provider_429"),
    )
    assert changed.current_concurrency == 2
    assert changed.circuit_state is CircuitState.CLOSED


def test_lane_decision_can_be_persisted_before_next_decision(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    initial = lane_state()
    repository.set_lane_state(initial, expected_version=-1)
    changed = LaneController().record(initial, observation())
    repository.set_lane_state(changed, expected_version=0)
    reloaded = repository.get_lane_state(initial.revision_id, initial.phase)
    assert reloaded == changed
    assert reloaded.version == 1
