from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from durable_agent_kernel.execution.models import PhaseContract, PhaseGateReport, RunRevision
from durable_agent_kernel.execution.reconcile import PhaseReconciler
from durable_agent_kernel.execution.repository import ExecutionRepository
from durable_agent_kernel.execution.scheduler import ExecutionScheduler, SchedulerStatus
from durable_agent_kernel.execution.supervisor import ExecutionSupervisor


class WorkPlanner(Protocol):
    def materialize(self, revision: RunRevision, contract: PhaseContract) -> None: ...


class PhaseBlocked(RuntimeError):
    def __init__(self, report: PhaseGateReport, scheduler_reason: str | None = None) -> None:
        self.report = report
        self.scheduler_reason = scheduler_reason
        blockers = ", ".join(report.blocker_codes) or scheduler_reason or "unspecified"
        super().__init__(f"phase {report.phase} is blocked: {blockers}")


class ExecutionKernel:
    """Durably plan, execute, repair, and reconcile one approved phase."""

    def __init__(
        self,
        *,
        repository: ExecutionRepository,
        planner: WorkPlanner,
        scheduler: ExecutionScheduler,
        supervisor: ExecutionSupervisor,
        reconciler: PhaseReconciler,
        clock: Callable[[], datetime],
    ) -> None:
        self.repository = repository
        self.planner = planner
        self.scheduler = scheduler
        self.supervisor = supervisor
        self.reconciler = reconciler
        self.clock = clock

    async def execute_phase(
        self,
        revision: RunRevision,
        contract: PhaseContract,
    ) -> PhaseGateReport:
        self.repository.store_phase_contract(contract)
        self.planner.materialize(revision, contract)
        scheduler_result = await self.scheduler.run_until_idle(revision, contract.phase)
        now = self.clock()
        self.supervisor.reconcile(revision.revision_id, now=now)
        report = self.reconciler.evaluate(revision, contract, now)
        if scheduler_result.status is SchedulerStatus.BLOCKED or not report.passed:
            raise PhaseBlocked(report, scheduler_result.reason_code)
        return report
