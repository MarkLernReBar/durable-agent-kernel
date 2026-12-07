from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from uuid import uuid4

from pydantic import BaseModel

from durable_agent_kernel.domain import OutcomeKind
from durable_agent_kernel.execution.controller import LaneController
from durable_agent_kernel.execution.models import LaneMode, LaneObservation, RunRevision
from durable_agent_kernel.execution.operators import (
    BoundedOperatorExecutor,
    ExecutionOperatorRegistry,
    OperatorObservation,
    OperatorRegistrationError,
    RegisteredOperator,
)
from durable_agent_kernel.execution.repository import (
    AttemptCommit,
    AttemptSpec,
    ClaimedWork,
    ExecutionRepository,
    LaneStateConflict,
)
from durable_agent_kernel.resilience import BudgetExceeded


class SchedulerStatus(StrEnum):
    PROGRESSED = "progressed"
    IDLE = "idle"
    BLOCKED = "blocked"


@dataclass(frozen=True)
class SchedulerResult:
    status: SchedulerStatus
    progressed: int = 0
    reason_code: str | None = None

    @classmethod
    def idle(cls) -> SchedulerResult:
        return cls(SchedulerStatus.IDLE)

    @classmethod
    def blocked(cls, reason_code: str) -> SchedulerResult:
        return cls(SchedulerStatus.BLOCKED, reason_code=reason_code)


InputFactory = Callable[[ClaimedWork, type[BaseModel]], BaseModel]


class ExecutionScheduler:
    def __init__(
        self,
        *,
        repository: ExecutionRepository,
        registry: ExecutionOperatorRegistry,
        attempt_spec: AttemptSpec,
        runtime_code_revision: str,
        clock: Callable[[], datetime],
        worker_id: str | None = None,
        lease_seconds: int = 60,
        retry_delay_seconds: int = 5,
        heartbeat_interval_seconds: float | None = None,
        executor: BoundedOperatorExecutor | None = None,
        controller: LaneController | None = None,
        input_factory: InputFactory | None = None,
    ) -> None:
        if attempt_spec.max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        self.repository = repository
        self.registry = registry
        self.attempt_spec = attempt_spec
        self.runtime_code_revision = runtime_code_revision
        self.clock = clock
        self.worker_id = worker_id or f"scheduler-{uuid4()}"
        self.lease_seconds = lease_seconds
        self.retry_delay_seconds = retry_delay_seconds
        if heartbeat_interval_seconds is not None and heartbeat_interval_seconds <= 0:
            raise ValueError("heartbeat_interval_seconds must be positive")
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self.executor = executor or BoundedOperatorExecutor()
        self.controller = controller or LaneController()
        self.input_factory = input_factory or _default_input_factory
        self._lane_lock = asyncio.Lock()

    async def run_once(self, revision: RunRevision, phase: str) -> SchedulerResult:
        if revision.code_revision != self.runtime_code_revision:
            return SchedulerResult.blocked("revision_mismatch")
        lane = self.repository.get_lane_state(revision.revision_id, phase)
        if lane.current_concurrency == 0:
            return SchedulerResult.blocked("lane_paused")
        if (
            lane.operator_name != self.attempt_spec.operator_name
            or self.attempt_spec.operator_version == ""
        ):
            return SchedulerResult.blocked("operator_revision_mismatch")
        try:
            registered = self.registry.get(
                lane.operator_name,
                self.attempt_spec.operator_version,
            )
        except OperatorRegistrationError:
            return SchedulerResult.blocked("operator_not_registered")
        if self.attempt_spec.timeout_seconds < math.ceil(registered.spec.timeout_seconds):
            return SchedulerResult.blocked("attempt_deadline_shorter_than_operator_timeout")
        if self.lease_seconds <= self.attempt_spec.timeout_seconds:
            return SchedulerResult.blocked("lease_shorter_than_attempt_deadline")
        claim_limit = lane.current_concurrency
        if lane.mode is LaneMode.CANARY:
            claim_limit = self.repository.reserve_canary_slots(
                revision.revision_id,
                phase,
                requested=claim_limit,
                now=self.clock(),
            )
        if claim_limit == 0:
            return SchedulerResult.idle()
        try:
            claims = self.repository.claim_available(
                revision.revision_id,
                phase=phase,
                owner=self.worker_id,
                now=self.clock(),
                lease_seconds=self.lease_seconds,
                limit=claim_limit,
                attempt_spec=self.attempt_spec,
            )
        except BudgetExceeded:
            if lane.mode is LaneMode.CANARY:
                self.repository.release_canary_slots(
                    revision.revision_id,
                    phase,
                    count=claim_limit,
                    now=self.clock(),
                )
            return SchedulerResult.blocked("budget_exhausted")
        if lane.mode is LaneMode.CANARY and len(claims) < claim_limit:
            self.repository.release_canary_slots(
                revision.revision_id,
                phase,
                count=claim_limit - len(claims),
                now=self.clock(),
            )
        if not claims:
            return SchedulerResult.idle()
        await asyncio.gather(
            *(self._execute_claim(revision, phase, registered, claim) for claim in claims)
        )
        return SchedulerResult(SchedulerStatus.PROGRESSED, progressed=len(claims))

    async def run_until_idle(
        self,
        revision: RunRevision,
        phase: str,
        *,
        maximum_cycles: int = 10_000,
    ) -> SchedulerResult:
        progressed = 0
        for _ in range(maximum_cycles):
            result = await self.run_once(revision, phase)
            progressed += result.progressed
            if result.status is SchedulerStatus.BLOCKED:
                return SchedulerResult(
                    SchedulerStatus.BLOCKED,
                    progressed=progressed,
                    reason_code=result.reason_code,
                )
            if result.status is SchedulerStatus.IDLE:
                return SchedulerResult(SchedulerStatus.IDLE, progressed=progressed)
        return SchedulerResult(
            SchedulerStatus.BLOCKED,
            progressed=progressed,
            reason_code="scheduler_cycle_limit",
        )

    async def _execute_claim(
        self,
        revision: RunRevision,
        phase: str,
        registered: RegisteredOperator,
        claim: ClaimedWork,
    ) -> None:
        request = self.input_factory(claim, registered.spec.input_model)
        started = time.monotonic()
        stop_heartbeat = asyncio.Event()
        heartbeat_task = asyncio.create_task(self._heartbeat(claim, stop_heartbeat))
        try:
            observation = await self.executor.invoke(registered, request)
        finally:
            stop_heartbeat.set()
            await heartbeat_task
        if (
            observation.outcome_kind
            in {OutcomeKind.RETRYABLE_FAILURE, OutcomeKind.PROVIDER_UNAVAILABLE}
            and claim.work_item.attempt_count >= self.attempt_spec.max_attempts
        ):
            exhausted_reason = observation.reason_code or observation.outcome_kind.value
            observation = observation.model_copy(
                update={
                    "outcome_kind": OutcomeKind.PERMANENT_FAILURE,
                    "reason_code": f"retry_exhausted:{exhausted_reason}",
                    "retry_after_seconds": None,
                }
            )
        elapsed_ms = max(0, int((time.monotonic() - started) * 1000))
        now = self.clock()
        next_attempt_at = None
        if observation.outcome_kind in {
            OutcomeKind.RETRYABLE_FAILURE,
            OutcomeKind.PROVIDER_UNAVAILABLE,
        }:
            delay = (
                observation.retry_after_seconds
                if observation.retry_after_seconds is not None
                else self.retry_delay_seconds
            )
            next_attempt_at = now + timedelta(seconds=delay)
        reason_code = "fallback_success" if observation.degraded else observation.reason_code
        self.repository.commit_attempt(
            AttemptCommit(
                attempt_id=claim.attempt.attempt_id,
                work_key=claim.work_item.work_key,
                fencing_token=claim.work_item.fencing_token,
                outcome_kind=observation.outcome_kind,
                reason_code=reason_code,
                result_payload=observation.payload,
                evidence_payload=observation.evidence,
                actual_cost_cents=observation.actual_cost_cents,
                next_attempt_at=next_attempt_at,
            ),
            now=now,
        )
        await self._record_lane_observation(
            revision,
            phase,
            observation,
            elapsed_ms=elapsed_ms,
            now=now,
        )

    async def _heartbeat(self, claim: ClaimedWork, stop: asyncio.Event) -> None:
        interval = self.heartbeat_interval_seconds or max(0.1, self.lease_seconds / 3)
        while True:
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
                return
            except TimeoutError:
                self.repository.heartbeat(
                    claim.work_item.work_key,
                    self.worker_id,
                    claim.work_item.fencing_token,
                    now=self.clock(),
                    lease_seconds=self.lease_seconds,
                )

    async def _record_lane_observation(
        self,
        revision: RunRevision,
        phase: str,
        observation: OperatorObservation,
        *,
        elapsed_ms: int,
        now: datetime,
    ) -> None:
        lane_observation = LaneObservation(
            succeeded=observation.outcome_kind is OutcomeKind.SUCCEEDED,
            reason_code=observation.reason_code,
            latency_ms=elapsed_ms,
            cost_cents=observation.actual_cost_cents,
            output_valid=(
                observation.outcome_kind is OutcomeKind.SUCCEEDED
                and observation.payload is not None
            ),
            created_at=now,
        )
        async with self._lane_lock:
            for _conflict_retry in range(8):
                current = self.repository.get_lane_state(revision.revision_id, phase)
                changed = self.controller.record(current, lane_observation)
                try:
                    self.repository.set_lane_state(changed, expected_version=current.version)
                    return
                except LaneStateConflict:
                    continue
        raise LaneStateConflict("lane observation CAS did not converge")


def _default_input_factory(claim: ClaimedWork, model: type[BaseModel]) -> BaseModel:
    return model.model_validate(
        {
            "entity_id": claim.work_item.entity_id,
            "entity_kind": claim.work_item.entity_kind,
            "phase": claim.work_item.phase,
            "operation": claim.work_item.operation,
            "work_key": claim.work_item.work_key,
        }
    )
