from __future__ import annotations

import asyncio

import pytest
from pydantic import BaseModel

from durable_agent_kernel.domain import OutcomeKind
from durable_agent_kernel.execution.operators import (
    BoundedOperatorExecutor,
    ExecutionOperatorRegistry,
    ExecutionOperatorSpec,
    OperatorCapabilityError,
    OperatorObservation,
)


class Request(BaseModel):
    entity_id: str


class Response(BaseModel):
    tier: str


def operator_spec(**updates: object) -> ExecutionOperatorSpec:
    values = {
        "name": "qualify_account",
        "version": "1",
        "phase": "qualifying",
        "entity_kind": "account",
        "input_model": Request,
        "output_model": Response,
        "required_tools": ("search",),
        "timeout_seconds": 1.0,
        "max_model_calls": 2,
        "max_tool_calls": 2,
        "estimated_max_cost_cents": 5,
    }
    values.update(updates)
    return ExecutionOperatorSpec(**values)


def test_registration_rejects_missing_tools() -> None:
    registry = ExecutionOperatorRegistry(available_tools={"search"})
    with pytest.raises(OperatorCapabilityError, match="scrape"):
        registry.register(
            operator_spec(required_tools=("search", "scrape")),
            lambda _request: asyncio.sleep(0),
        )


def test_timeout_is_a_retryable_observation() -> None:
    async def blocked(_request: BaseModel) -> OperatorObservation:
        await asyncio.sleep(0.05)
        raise AssertionError("unreachable")

    registry = ExecutionOperatorRegistry(available_tools={"search"})
    registered = registry.register(operator_spec(timeout_seconds=0.01), blocked)
    observation = asyncio.run(
        BoundedOperatorExecutor().invoke(registered, Request(entity_id="acct-1"))
    )
    assert observation.outcome_kind is OutcomeKind.RETRYABLE_FAILURE
    assert observation.reason_code == "operator_timeout"


def test_invalid_output_and_call_overrun_do_not_succeed() -> None:
    async def invalid(_request: BaseModel) -> OperatorObservation:
        return OperatorObservation.succeeded(
            payload={"wrong": "shape"},
            evidence={"source": "fixture"},
            model_calls=3,
            tool_calls=1,
            actual_cost_cents=1,
        )

    registry = ExecutionOperatorRegistry(available_tools={"search"})
    registered = registry.register(operator_spec(), invalid)
    observation = asyncio.run(
        BoundedOperatorExecutor().invoke(registered, Request(entity_id="acct-1"))
    )
    assert observation.outcome_kind is OutcomeKind.PERMANENT_FAILURE
    assert observation.reason_code == "model_call_limit_exceeded"


def test_fallback_success_remains_degraded() -> None:
    async def fallback(_request: BaseModel) -> OperatorObservation:
        return OperatorObservation.succeeded(
            payload={"tier": "A"},
            evidence={"source": "fixture"},
            model_calls=1,
            tool_calls=1,
            actual_cost_cents=1,
            degraded=True,
        )

    registry = ExecutionOperatorRegistry(available_tools={"search"})
    observation = asyncio.run(
        BoundedOperatorExecutor().invoke(
            registry.register(operator_spec(), fallback), Request(entity_id="acct-1")
        )
    )
    assert observation.outcome_kind is OutcomeKind.SUCCEEDED
    assert observation.degraded
    assert observation.reason_code == "fallback_success"


def test_over_reservation_cost_is_preserved_as_incurred_spend() -> None:
    async def overspent(_request: BaseModel) -> OperatorObservation:
        return OperatorObservation.succeeded(
            payload={"tier": "A"},
            evidence={"source": "fixture"},
            model_calls=1,
            tool_calls=1,
            actual_cost_cents=9,
        )

    registry = ExecutionOperatorRegistry(available_tools={"search"})
    observation = asyncio.run(
        BoundedOperatorExecutor().invoke(
            registry.register(operator_spec(estimated_max_cost_cents=5), overspent),
            Request(entity_id="acct-1"),
        )
    )
    assert observation.outcome_kind is OutcomeKind.BUDGET_BLOCKED
    assert observation.reason_code == "operator_cost_limit_exceeded"
    assert observation.actual_cost_cents == 9
