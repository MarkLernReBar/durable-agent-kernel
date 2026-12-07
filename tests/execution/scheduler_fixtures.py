from __future__ import annotations

import asyncio
from datetime import datetime

from pydantic import BaseModel

from durable_agent_kernel.execution.models import (
    CircuitState,
    LaneControllerState,
    LaneMode,
    RunRevision,
)
from durable_agent_kernel.execution.operators import (
    ExecutionOperatorRegistry,
    ExecutionOperatorSpec,
    OperatorObservation,
)
from durable_agent_kernel.execution.repository import AttemptSpec
from tests.execution.factories import NOW


class QualifyRequest(BaseModel):
    entity_id: str


class QualifyResponse(BaseModel):
    tier: str


def registry_with(invoke) -> ExecutionOperatorRegistry:
    registry = ExecutionOperatorRegistry(available_tools={"search"})
    registry.register(
        ExecutionOperatorSpec(
            name="qualify_account",
            version="1",
            phase="qualifying",
            entity_kind="account",
            input_model=QualifyRequest,
            output_model=QualifyResponse,
            required_tools=("search",),
            timeout_seconds=5,
            max_model_calls=2,
            max_tool_calls=2,
            estimated_max_cost_cents=5,
        ),
        invoke,
    )
    return registry


def successful_observation() -> OperatorObservation:
    return OperatorObservation.succeeded(
        payload={"tier": "A"},
        evidence={"source": "fixture"},
        model_calls=1,
        tool_calls=1,
        actual_cost_cents=2,
    )


def lane(revision: RunRevision, *, concurrency: int = 1) -> LaneControllerState:
    return LaneControllerState(
        revision_id=revision.revision_id,
        phase="qualifying",
        operator_name="qualify_account",
        mode=LaneMode.SCALED,
        circuit_state=CircuitState.CLOSED,
        minimum_concurrency=1,
        current_concurrency=concurrency,
        maximum_concurrency=max(concurrency, 1),
        canary_target=1,
        updated_at=NOW,
    )


def scheduler_attempt_spec() -> AttemptSpec:
    return AttemptSpec(
        operator_name="qualify_account",
        operator_version="1",
        prompt_version="1",
        input_schema_version="1",
        output_schema_version="1",
        provider="openrouter",
        model="fixture",
        input_hash="scheduler-input-v1",
        estimated_max_cost_cents=5,
        total_limit_cents=10_000,
        phase_limit_cents=10_000,
        provider_limit_cents=10_000,
        timeout_seconds=10,
        max_attempts=3,
    )


class MutableClock:
    def __init__(self, current: datetime = NOW) -> None:
        self.current = current

    def __call__(self) -> datetime:
        return self.current

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)
