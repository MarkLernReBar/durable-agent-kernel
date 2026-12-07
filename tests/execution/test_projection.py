from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

from durable_agent_kernel.execution.models import PhaseContract
from durable_agent_kernel.execution.projection import ProjectionBuilder
from durable_agent_kernel.execution.reconcile import PhaseReconciler
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from tests.execution.factories import NOW, attempt_spec, revision, success_commit, work_item


class JsonRenderer:
    def render(self, results, output_dir: Path) -> dict[str, Path]:
        path = output_dir / "research.json"
        path.write_text(
            json.dumps(
                [result.payload for result in results],
                sort_keys=True,
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
        return {"research.json": path}


def seeded_repository(tmp_path: Path):
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(selected_entity_count=1))
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    claim = repository.claim_next(
        selected_revision.revision_id,
        phase="qualifying",
        owner="worker-a",
        now=NOW,
        lease_seconds=30,
        attempt_spec=attempt_spec(),
    )
    assert claim is not None
    repository.commit_attempt(success_commit(claim), now=NOW)
    contract = PhaseContract(
        contract_id=uuid4(),
        revision_id=selected_revision.revision_id,
        revision_hash=selected_revision.revision_hash,
        phase="qualifying",
        expected_count=1,
        denominator_manifest_hash=selected_revision.denominator_manifest_hash,
        required_result_fields=("tier",),
        created_at=NOW,
    )
    repository.store_phase_contract(contract)
    report = PhaseReconciler(repository).evaluate(selected_revision, contract, NOW)
    assert report.passed
    return repository, selected_revision, contract, report


def test_projection_reads_only_committed_ledger_and_is_deterministic(tmp_path: Path) -> None:
    repository, selected_revision, _contract, report = seeded_repository(tmp_path)
    worker_csv = tmp_path / "worker-local.csv"
    worker_csv.write_text("stale,batch,data\n", encoding="utf-8")
    builder = ProjectionBuilder(repository, tmp_path / "candidates", JsonRenderer())
    first = builder.build(selected_revision, (report,))
    worker_csv.write_text("mutated,uncommitted,data\n", encoding="utf-8")
    second = builder.build(selected_revision, (report,))
    assert first == second
    assert first.included_entity_count == 1
    assert builder.verify(first)


def test_projection_ignores_preexisting_output_files(tmp_path: Path) -> None:
    repository, selected_revision, _contract, report = seeded_repository(tmp_path)
    root = tmp_path / "candidates"
    root.mkdir()
    (root / "research.json").write_text("stale", encoding="utf-8")
    builder = ProjectionBuilder(repository, root, JsonRenderer())
    manifest = builder.build(selected_revision, (report,))
    assert builder.verify(manifest)
    assert manifest.artifact_hashes["research.json"] != "stale"


def test_projection_rejects_missing_required_phase(tmp_path: Path) -> None:
    repository, selected_revision, _contract, report = seeded_repository(tmp_path)
    incomplete_revision = selected_revision.model_copy(
        update={"required_phases": ("qualifying", "enriching")}
    )
    builder = ProjectionBuilder(repository, tmp_path / "candidates", JsonRenderer())
    import pytest

    from durable_agent_kernel.execution.projection import ProjectionError

    with pytest.raises(ProjectionError, match="required phase"):
        builder.build(incomplete_revision, (report,))
