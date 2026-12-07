from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from durable_agent_kernel.domain import OutcomeKind


class OperatorCapabilityError(RuntimeError):
    pass


class OperatorRegistrationError(RuntimeError):
    pass


class ExecutionOperatorSpec(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    name: str = Field(min_length=1)
    version: str = Field(min_length=1)
    phase: str = Field(min_length=1)
    entity_kind: str = Field(min_length=1)
    input_model: type[BaseModel]
    output_model: type[BaseModel]
    required_tools: tuple[str, ...]
    timeout_seconds: float = Field(gt=0)
    max_model_calls: int = Field(gt=0)
    max_tool_calls: int = Field(ge=0)
    estimated_max_cost_cents: int = Field(ge=0)


class OperatorObservation(BaseModel):
    model_config = ConfigDict(frozen=True)

    outcome_kind: OutcomeKind
    reason_code: str | None = None
    payload: dict[str, Any] | None = None
    evidence: dict[str, Any] | None = None
    model_calls: int = Field(default=0, ge=0)
    tool_calls: int = Field(default=0, ge=0)
    actual_cost_cents: int = Field(default=0, ge=0)
    degraded: bool = False
    retry_after_seconds: float | None = Field(default=None, ge=0)

    @classmethod
    def succeeded(
        cls,
        *,
        payload: dict[str, Any],
        evidence: dict[str, Any],
        model_calls: int,
        tool_calls: int,
        actual_cost_cents: int,
        degraded: bool = False,
    ) -> OperatorObservation:
        return cls(
            outcome_kind=OutcomeKind.SUCCEEDED,
            reason_code="fallback_success" if degraded else None,
            payload=payload,
            evidence=evidence,
            model_calls=model_calls,
            tool_calls=tool_calls,
            actual_cost_cents=actual_cost_cents,
            degraded=degraded,
        )

    @classmethod
    def failed(
        cls,
        outcome_kind: OutcomeKind,
        reason_code: str,
        *,
        retry_after_seconds: float | None = None,
    ) -> OperatorObservation:
        return cls(
            outcome_kind=outcome_kind,
            reason_code=reason_code,
            retry_after_seconds=retry_after_seconds,
        )


OperatorCallable = Callable[[BaseModel], Awaitable[OperatorObservation]]


@dataclass(frozen=True)
class RegisteredOperator:
    spec: ExecutionOperatorSpec
    invoke: OperatorCallable


class ExecutionOperatorRegistry:
    def __init__(self, *, available_tools: set[str]) -> None:
        self.available_tools = frozenset(available_tools)
        self._operators: dict[tuple[str, str], RegisteredOperator] = {}

    def register(
        self,
        spec: ExecutionOperatorSpec,
        invoke: OperatorCallable,
    ) -> RegisteredOperator:
        missing = sorted(set(spec.required_tools) - self.available_tools)
        if missing:
            raise OperatorCapabilityError(
                f"operator {spec.name} is missing tools: {', '.join(missing)}"
            )
        key = (spec.name, spec.version)
        if key in self._operators:
            raise OperatorRegistrationError(
                f"operator already registered: {spec.name}@{spec.version}"
            )
        registered = RegisteredOperator(spec, invoke)
        self._operators[key] = registered
        return registered

    def get(self, name: str, version: str) -> RegisteredOperator:
        try:
            return self._operators[(name, version)]
        except KeyError as exc:
            raise OperatorRegistrationError(
                f"operator is not registered: {name}@{version}"
            ) from exc


class BoundedOperatorExecutor:
    async def invoke(
        self,
        registered: RegisteredOperator,
        request: BaseModel,
    ) -> OperatorObservation:
        spec = registered.spec
        if not isinstance(request, spec.input_model):
            return OperatorObservation.failed(
                OutcomeKind.PERMANENT_FAILURE, "input_schema_mismatch"
            )
        try:
            raw = await asyncio.wait_for(
                registered.invoke(request),
                timeout=spec.timeout_seconds,
            )
        except TimeoutError:
            return OperatorObservation.failed(OutcomeKind.RETRYABLE_FAILURE, "operator_timeout")
        except RecursionError:
            return OperatorObservation.failed(OutcomeKind.PERMANENT_FAILURE, "recursion_limit")
        except OperatorCapabilityError:
            return OperatorObservation.failed(
                OutcomeKind.PERMANENT_FAILURE, "operator_capability_error"
            )
        except Exception:
            return OperatorObservation.failed(OutcomeKind.RETRYABLE_FAILURE, "operator_exception")

        if raw.model_calls > spec.max_model_calls:
            return OperatorObservation.failed(
                OutcomeKind.PERMANENT_FAILURE, "model_call_limit_exceeded"
            )
        if raw.tool_calls > spec.max_tool_calls:
            return OperatorObservation.failed(
                OutcomeKind.PERMANENT_FAILURE, "tool_call_limit_exceeded"
            )
        if raw.actual_cost_cents > spec.estimated_max_cost_cents:
            return raw.model_copy(
                update={
                    "outcome_kind": OutcomeKind.BUDGET_BLOCKED,
                    "reason_code": "operator_cost_limit_exceeded",
                }
            )
        if raw.outcome_kind is not OutcomeKind.SUCCEEDED:
            return raw
        if raw.payload is None or raw.evidence is None:
            return OperatorObservation.failed(
                OutcomeKind.VALIDATION_FAILED, "missing_output_or_evidence"
            )
        try:
            validated = spec.output_model.model_validate(raw.payload)
        except ValidationError:
            return OperatorObservation.failed(
                OutcomeKind.VALIDATION_FAILED, "output_schema_mismatch"
            )
        return raw.model_copy(update={"payload": validated.model_dump(mode="json")})
