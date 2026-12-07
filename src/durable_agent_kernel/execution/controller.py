from __future__ import annotations

from dataclasses import dataclass

from durable_agent_kernel.execution.models import (
    CircuitState,
    LaneControllerState,
    LaneMode,
    LaneObservation,
)


@dataclass(frozen=True)
class LaneControllerPolicy:
    window_size: int = 5
    failure_threshold: int = 2
    fatal_reason_codes: frozenset[str] = frozenset(
        {"missing_tool", "operator_capability_error", "recursion_limit", "revision_mismatch"}
    )
    backpressure_reason_codes: frozenset[str] = frozenset(
        {"provider_429", "provider_5xx", "operator_timeout", "provider_timeout"}
    )

    def __post_init__(self) -> None:
        if self.window_size < 1 or self.failure_threshold < 1:
            raise ValueError("controller window and failure threshold must be positive")


class LaneController:
    def __init__(self, policy: LaneControllerPolicy | None = None) -> None:
        self.policy = policy or LaneControllerPolicy()

    def record(
        self,
        state: LaneControllerState,
        observation: LaneObservation,
    ) -> LaneControllerState:
        observations = (*state.rolling_observations, observation)[-self.policy.window_size :]
        updates: dict[str, object] = {
            "rolling_observations": observations,
            "canary_completed": state.canary_completed
            + (1 if state.mode is LaneMode.CANARY else 0),
            "canary_reserved": max(0, state.canary_reserved - 1),
            "version": state.version + 1,
            "updated_at": observation.created_at,
        }

        if observation.reason_code in self.policy.fatal_reason_codes:
            updates.update(
                circuit_state=CircuitState.OPEN,
                mode=LaneMode.PAUSED,
                current_concurrency=0,
            )
            return state.model_copy(update=updates)

        failures = sum(1 for item in observations if not item.succeeded or not item.output_valid)
        if failures >= self.policy.failure_threshold:
            updates.update(
                circuit_state=CircuitState.OPEN,
                mode=LaneMode.PAUSED,
                current_concurrency=0,
            )
            return state.model_copy(update=updates)

        if (
            observation.reason_code in self.policy.backpressure_reason_codes
            and state.current_concurrency > state.minimum_concurrency
        ):
            updates["current_concurrency"] = state.current_concurrency - 1
            return state.model_copy(update=updates)

        canary_complete = (
            state.mode is LaneMode.CANARY
            and state.canary_completed + 1 >= state.canary_target
            and len(observations) >= state.canary_target
        )
        if canary_complete and all(item.succeeded and item.output_valid for item in observations):
            updates.update(
                mode=LaneMode.SCALED,
                current_concurrency=min(state.maximum_concurrency, state.current_concurrency + 1),
                rolling_observations=(),
            )
            return state.model_copy(update=updates)

        healthy_window = (
            state.mode is LaneMode.SCALED
            and len(observations) == self.policy.window_size
            and all(item.succeeded and item.output_valid for item in observations)
        )
        if healthy_window:
            updates.update(
                current_concurrency=min(state.maximum_concurrency, state.current_concurrency + 1),
                rolling_observations=(),
            )
        return state.model_copy(update=updates)
