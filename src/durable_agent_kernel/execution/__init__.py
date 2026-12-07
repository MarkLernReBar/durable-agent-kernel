"""Deterministic durable execution kernel for batch AI agent pipelines."""

from durable_agent_kernel.execution.controller import LaneController, LaneControllerPolicy
from durable_agent_kernel.execution.kernel import ExecutionKernel, PhaseBlocked, WorkPlanner
from durable_agent_kernel.execution.lifecycle import DurableLifecycleError, DurableRunExecutor
from durable_agent_kernel.execution.models import (
    AttemptState,
    DeliveryCandidateManifest,
    LaneControllerState,
    LaneMode,
    PhaseContract,
    PhaseGateReport,
    PublicationIntent,
    PublicationState,
    RunRevision,
    WorkAttempt,
    WorkItem,
    WorkItemState,
    WorkResult,
)
from durable_agent_kernel.execution.operators import (
    BoundedOperatorExecutor,
    ExecutionOperatorRegistry,
    ExecutionOperatorSpec,
    OperatorObservation,
)
from durable_agent_kernel.execution.projection import ProjectionBuilder, ProjectionError
from durable_agent_kernel.execution.reconcile import PhaseReconciler
from durable_agent_kernel.execution.release import ManualReleaseGuard, ReleaseBlocked
from durable_agent_kernel.execution.repository import (
    AttemptCommit,
    AttemptSpec,
    ClaimedWork,
    ExecutionRepository,
)
from durable_agent_kernel.execution.scheduler import (
    ExecutionScheduler,
    SchedulerResult,
    SchedulerStatus,
)
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from durable_agent_kernel.execution.supervisor import ExecutionSupervisor, SupervisorReport

__all__ = [
    "AttemptCommit",
    "AttemptSpec",
    "AttemptState",
    "BoundedOperatorExecutor",
    "ClaimedWork",
    "DeliveryCandidateManifest",
    "DurableLifecycleError",
    "DurableRunExecutor",
    "ExecutionKernel",
    "ExecutionOperatorRegistry",
    "ExecutionOperatorSpec",
    "ExecutionRepository",
    "ExecutionScheduler",
    "ExecutionSupervisor",
    "LaneController",
    "LaneControllerPolicy",
    "LaneControllerState",
    "LaneMode",
    "ManualReleaseGuard",
    "OperatorObservation",
    "PhaseBlocked",
    "PhaseContract",
    "PhaseGateReport",
    "PhaseReconciler",
    "ProjectionBuilder",
    "ProjectionError",
    "PublicationIntent",
    "PublicationState",
    "ReleaseBlocked",
    "RunRevision",
    "SchedulerResult",
    "SchedulerStatus",
    "SqlExecutionRepository",
    "SupervisorReport",
    "WorkAttempt",
    "WorkItem",
    "WorkItemState",
    "WorkPlanner",
    "WorkResult",
]
