from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Protocol
from uuid import UUID

from durable_agent_kernel.domain import RunState, canonical_hash
from durable_agent_kernel.execution.models import (
    DeliveryCandidateManifest,
    PhaseContract,
    PhaseGateReport,
    RunRevision,
)
from durable_agent_kernel.execution.projection import ProjectionBuilder, ProjectionError
from durable_agent_kernel.execution.reconcile import PhaseReconciler
from durable_agent_kernel.execution.repository import ExecutionRepository
from durable_agent_kernel.repositories import RunRecord


class DurableLifecycleError(RuntimeError):
    pass


class PhaseKernel(Protocol):
    async def execute_phase(
        self,
        revision: RunRevision,
        contract: PhaseContract,
    ) -> PhaseGateReport: ...


class DurableRunExecutor:
    """The only production bridge from lifecycle states to durable execution.

    It owns one immutable revision, an exact required-phase registry, and the
    projection gate. A callback cannot declare a phase complete or stage a run.
    """

    def __init__(
        self,
        *,
        repository: ExecutionRepository,
        revision: RunRevision,
        contracts: Mapping[RunState, PhaseContract],
        kernels: Mapping[RunState, PhaseKernel],
        projection: ProjectionBuilder,
        clock: Callable[[], datetime],
    ) -> None:
        if set(contracts) != set(kernels):
            raise DurableLifecycleError("phase contracts and kernels must have identical states")
        self.repository = repository
        self.approved_revision = revision
        self.contracts = dict(contracts)
        self.kernels = dict(kernels)
        self.projection = projection
        self.clock = clock
        self._revision: RunRevision | None = None

    def prepare(self, approved_run: RunRecord) -> RunRevision:
        revision = self.approved_revision
        run_id = approved_run.run_id
        if revision.run_id != run_id:
            raise DurableLifecycleError("revision run mismatch")
        if revision.contract_hash != approved_run.contract_hash:
            raise DurableLifecycleError("revision is not bound to the approved contract")
        source_row_count = sum(len(bucket.records) for bucket in approved_run.contract.buckets)
        if revision.source_row_count != source_row_count:
            raise DurableLifecycleError("revision source count differs from approved contract")
        if revision.source_snapshot_hash != canonical_hash(approved_run.contract.buckets):
            raise DurableLifecycleError("revision source snapshot differs from approved contract")
        phase_names = tuple(state.value for state in self.contracts)
        if set(phase_names) != set(revision.required_phases):
            raise DurableLifecycleError("revision required phases do not match execution registry")
        if len(phase_names) != len(revision.required_phases):
            raise DurableLifecycleError("execution registry contains duplicate required phases")
        for state, contract in self.contracts.items():
            if (
                contract.revision_id != revision.revision_id
                or contract.revision_hash != revision.revision_hash
                or contract.phase != state.value
                or contract.expected_count != revision.phase_expected_counts.get(state.value)
            ):
                raise DurableLifecycleError(f"invalid durable contract for {state.value}")
        self._revision = self.repository.create_revision(revision)
        return self._revision

    def execute(self, run_id: UUID, state: RunState) -> PhaseGateReport:
        revision = self._require_revision(run_id)
        try:
            contract = self.contracts[state]
            kernel = self.kernels[state]
        except KeyError as exc:
            raise DurableLifecycleError(
                f"state {state.value} is not in the approved revision"
            ) from exc
        report = asyncio.run(kernel.execute_phase(revision, contract))
        if (
            not isinstance(report, PhaseGateReport)
            or not report.passed
            or report.contract_id != contract.contract_id
            or report.revision_id != revision.revision_id
            or report.phase != state.value
        ):
            raise DurableLifecycleError(f"phase {state.value} did not produce its passing gate")
        durable = self.repository.latest_gate_report(revision.revision_id, state.value)
        if durable is None or durable.report_hash != report.report_hash:
            raise DurableLifecycleError(f"phase {state.value} gate was not durably committed")
        return report

    def stage_candidate(self, run_id: UUID) -> DeliveryCandidateManifest:
        revision = self._require_revision(run_id)
        stored_contracts = self.repository.list_phase_contracts(revision.revision_id)
        contracts_by_phase = {contract.phase: contract for contract in stored_contracts}
        if set(contracts_by_phase) != set(revision.required_phases):
            raise DurableLifecycleError("durable required phase registry is incomplete")
        reports: list[PhaseGateReport] = []
        reconciler = PhaseReconciler(self.repository)
        for phase in revision.required_phases:
            report = reconciler.evaluate(revision, contracts_by_phase[phase], self.clock())
            if not report.passed:
                blockers = ", ".join(report.blocker_codes)
                raise DurableLifecycleError(f"phase {phase} is unresolved: {blockers}")
            reports.append(report)
        try:
            manifest = self.projection.build(revision, tuple(reports))
        except ProjectionError as exc:
            raise DurableLifecycleError("release-ready projection failed") from exc
        if (
            set(manifest.phase_report_hashes) != set(revision.required_phases)
            or not self.projection.verify(manifest)
            or self.repository.ledger_watermark(revision.revision_id) != manifest.ledger_watermark
        ):
            raise DurableLifecycleError("release-ready projection did not pass durable readback")
        return manifest

    def _require_revision(self, run_id: UUID) -> RunRevision:
        if self._revision is None:
            raise DurableLifecycleError("approved revision has not been prepared")
        if self._revision.run_id != run_id:
            raise DurableLifecycleError("executor is bound to a different run")
        durable = self.repository.get_revision(self._revision.revision_id)
        if durable != self._revision:
            raise DurableLifecycleError("durable revision no longer matches executor")
        return durable
