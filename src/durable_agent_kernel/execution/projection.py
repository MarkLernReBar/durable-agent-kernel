from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol
from uuid import NAMESPACE_URL, uuid5

from durable_agent_kernel.domain import canonical_hash
from durable_agent_kernel.execution.models import (
    DeliveryCandidateManifest,
    PhaseGateReport,
    RunRevision,
    WorkItemState,
    WorkResult,
)
from durable_agent_kernel.execution.repository import ExecutionRepository


class ProjectionError(RuntimeError):
    pass


class ProjectionRenderer(Protocol):
    def render(
        self,
        results: tuple[WorkResult, ...],
        output_dir: Path,
    ) -> dict[str, Path]: ...


class ProjectionBuilder:
    def __init__(
        self,
        repository: ExecutionRepository,
        root: str | Path,
        renderer: ProjectionRenderer,
        *,
        clock: Callable[[], datetime] | None = None,
        coverage_phase: str | None = None,
        secondary_entity_kind: str | None = None,
    ) -> None:
        self.repository = repository
        self.root = Path(root)
        self.renderer = renderer
        self.clock = clock or (lambda: datetime.now(UTC))
        self.coverage_phase = coverage_phase
        self.secondary_entity_kind = secondary_entity_kind

    def build(
        self,
        revision: RunRevision,
        phase_reports: tuple[PhaseGateReport, ...],
    ) -> DeliveryCandidateManifest:
        required_phases = set(revision.required_phases)
        report_phases = {report.phase for report in phase_reports}
        stored_contracts = self.repository.list_phase_contracts(revision.revision_id)
        contract_phases = {contract.phase for contract in stored_contracts}
        if report_phases != required_phases or contract_phases != required_phases:
            raise ProjectionError("required phase set is incomplete or mismatched")
        if any(not report.passed for report in phase_reports):
            raise ProjectionError("all required phase reports must pass")
        if revision.selected_entity_count == 0:
            raise ProjectionError("release-ready candidate cannot have an empty denominator")
        if any(report.revision_id != revision.revision_id for report in phase_reports):
            raise ProjectionError("phase report revision mismatch")
        report_hashes = {report.phase: report.report_hash for report in phase_reports}
        if len(report_hashes) != len(phase_reports):
            raise ProjectionError("duplicate phase reports")
        contracts_by_phase = {contract.phase: contract for contract in stored_contracts}
        if any(
            report.contract_id != contracts_by_phase[report.phase].contract_id
            for report in phase_reports
        ):
            raise ProjectionError("phase report does not belong to stored contract")
        for report in phase_reports:
            durable = self.repository.latest_gate_report(revision.revision_id, report.phase)
            if durable is None or durable.report_hash != report.report_hash:
                raise ProjectionError("phase report is not the latest durable gate")
        watermark = self.repository.ledger_watermark(revision.revision_id)
        candidate_id = uuid5(
            NAMESPACE_URL,
            canonical_hash(
                {
                    "revision_hash": revision.revision_hash,
                    "ledger_watermark": watermark,
                    "phase_reports": report_hashes,
                }
            ),
        )
        latest = self.repository.latest_candidate(revision.revision_id)
        if latest is not None and latest.candidate_id == candidate_id:
            if not self.verify(latest):
                raise ProjectionError("stored candidate artifacts no longer match manifest")
            return latest

        committed_results = self.repository.list_results(revision.revision_id)
        work = self.repository.list_work(revision.revision_id)
        succeeded = [item for item in work if item.state is WorkItemState.SUCCEEDED]
        result_ids = {result.result_id for result in committed_results}
        if any(item.result_id not in result_ids for item in succeeded):
            raise ProjectionError("work/result ledger mismatch")
        coverage_phase = (
            self.coverage_phase
            if self.coverage_phase is not None and self.coverage_phase in required_phases
            else None
        )
        included_entities = {
            item.entity_id
            for item in succeeded
            if (
                self.secondary_entity_kind is None
                or item.entity_kind != self.secondary_entity_kind
            )
            and (coverage_phase is None or item.phase == coverage_phase)
        }
        if len(included_entities) != revision.selected_entity_count:
            raise ProjectionError("selected entity coverage does not match denominator")
        included_secondary = (
            {
                item.entity_id
                for item in succeeded
                if item.entity_kind == self.secondary_entity_kind
            }
            if self.secondary_entity_kind is not None
            else set()
        )

        self.root.mkdir(parents=True, exist_ok=True)
        temporary = Path(tempfile.mkdtemp(prefix=".candidate-", dir=self.root))
        try:
            rendered = self.renderer.render(committed_results, temporary)
            artifact_hashes = _validate_and_hash(rendered, temporary)
            manifest = DeliveryCandidateManifest(
                candidate_id=candidate_id,
                run_id=revision.run_id,
                revision_id=revision.revision_id,
                revision_hash=revision.revision_hash,
                ledger_watermark=watermark,
                phase_report_hashes=report_hashes,
                denominator_manifest_hash=revision.denominator_manifest_hash,
                selected_entity_count=revision.selected_entity_count,
                included_entity_count=len(included_entities),
                included_secondary_count=len(included_secondary),
                artifact_hashes=artifact_hashes,
                created_at=self.clock(),
            )
            (temporary / "candidate-manifest.json").write_text(
                manifest.model_dump_json(indent=2), encoding="utf-8"
            )
            target = self.candidate_directory(manifest)
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                shutil.rmtree(temporary)
            else:
                os.replace(temporary, target)
            stored = self.repository.store_candidate(manifest)
            if not self.verify(stored):
                raise ProjectionError("promoted candidate failed hash verification")
            return stored
        finally:
            if temporary.exists():
                shutil.rmtree(temporary)

    def candidate_directory(self, manifest: DeliveryCandidateManifest) -> Path:
        return self.root / str(manifest.revision_id) / str(manifest.candidate_id)

    def verify(self, manifest: DeliveryCandidateManifest) -> bool:
        directory = self.candidate_directory(manifest)
        if not directory.is_dir():
            return False
        return all(
            (directory / name).is_file() and _file_hash(directory / name) == expected_hash
            for name, expected_hash in manifest.artifact_hashes.items()
        )


def _validate_and_hash(rendered: dict[str, Path], root: Path) -> dict[str, str]:
    if not rendered:
        raise ProjectionError("renderer produced no artifacts")
    hashes: dict[str, str] = {}
    resolved_root = root.resolve()
    for name, path in sorted(rendered.items()):
        resolved = path.resolve()
        if not resolved.is_relative_to(resolved_root) or not resolved.is_file():
            raise ProjectionError(f"renderer artifact is outside the candidate directory: {name}")
        if Path(name).is_absolute() or ".." in Path(name).parts:
            raise ProjectionError(f"invalid artifact name: {name}")
        hashes[name] = _file_hash(resolved)
    return hashes


def _file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
