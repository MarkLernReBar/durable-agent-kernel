from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from durable_agent_kernel.execution.models import CircuitState, LaneMode
from durable_agent_kernel.execution.repository import (
    ExecutionRepository,
    LaneStateConflict,
)


@dataclass(frozen=True)
class SupervisorReport:
    revision_id: UUID
    recovered_work_keys: tuple[str, ...]
    reopened_lanes: tuple[str, ...]
    reconciled_at: datetime


class ExecutionSupervisor:
    def __init__(
        self,
        repository: ExecutionRepository,
        *,
        circuit_recovery_seconds: int = 30,
    ) -> None:
        if circuit_recovery_seconds < 1:
            raise ValueError("circuit_recovery_seconds must be positive")
        self.repository = repository
        self.circuit_recovery = timedelta(seconds=circuit_recovery_seconds)

    def reconcile(self, revision_id: UUID, *, now: datetime) -> SupervisorReport:
        recovered = self.repository.recover_expired(revision_id, now=now)
        reopened: list[str] = []
        for lane in self.repository.list_lane_states(revision_id):
            runtime = self.repository.active_runtime_counts(revision_id, lane.phase)
            desired_reserved = runtime.active_attempts if lane.mode is LaneMode.CANARY else 0
            if lane.canary_reserved != desired_reserved:
                changed = lane.model_copy(
                    update={
                        "canary_reserved": desired_reserved,
                        "version": lane.version + 1,
                        "updated_at": now,
                    }
                )
                try:
                    self.repository.set_lane_state(changed, expected_version=lane.version)
                except LaneStateConflict:
                    continue
                lane = changed
            if (
                lane.circuit_state is not CircuitState.OPEN
                or now - lane.updated_at < self.circuit_recovery
                or runtime.active_attempts > 0
            ):
                continue
            changed = lane.model_copy(
                update={
                    "mode": LaneMode.CANARY,
                    "circuit_state": CircuitState.HALF_OPEN,
                    "current_concurrency": lane.minimum_concurrency,
                    "canary_completed": 0,
                    "canary_reserved": 0,
                    "rolling_observations": (),
                    "version": lane.version + 1,
                    "updated_at": now,
                }
            )
            try:
                self.repository.set_lane_state(changed, expected_version=lane.version)
            except LaneStateConflict:
                continue
            reopened.append(lane.phase)
        return SupervisorReport(
            revision_id=revision_id,
            recovered_work_keys=recovered,
            reopened_lanes=tuple(reopened),
            reconciled_at=now,
        )
