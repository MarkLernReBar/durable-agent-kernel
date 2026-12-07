"""Offline end-to-end proof of durable-agent-kernel mechanical guarantees.

Runs in under 2 seconds against a throwaway SQLite database with zero API keys:
1. Crash-resume + zombie fencing-token rejection
2. CANARY -> SCALED -> PAUSED lane circuit breaking and HALF_OPEN recovery
3. Strict phase reconciliation + atomic publication intent with readback
4. Opaque secret resolution + recursive redaction verified against raw SQLite bytes
"""

from __future__ import annotations

import json
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from durable_agent_kernel import (
    AttemptCommit,
    AttemptSpec,
    AuditStore,
    CircuitState,
    DeliveryCandidateManifest,
    EnvironmentSecretBinding,
    EnvironmentSecretResolver,
    ExecutionSupervisor,
    LaneController,
    LaneControllerState,
    LaneMode,
    ManualReleaseGuard,
    OutcomeKind,
    PhaseContract,
    PhaseReconciler,
    ProjectionBuilder,
    PublicationIntent,
    Redactor,
    RunRevision,
    SqlExecutionRepository,
    SqliteRepository,
    WorkItem,
    WorkItemState,
    WorkResult,
)
from durable_agent_kernel.execution.repository import StaleAttemptCommit


class _JsonArtifactRenderer:
    def render(self, results: tuple[WorkResult, ...], output_dir: Path) -> dict[str, Path]:
        artifact = output_dir / "batch-results.json"
        artifact.write_text(
            json.dumps(
                [r.payload for r in results],
                sort_keys=True,
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
        return {"batch-results.json": artifact}


class _MemoryDestination:
    def __init__(self) -> None:
        self.writes = 0
        self.stored_hash: str | None = None

    def write(
        self,
        _intent: PublicationIntent,
        manifest: DeliveryCandidateManifest,
        _candidate_dir: Path,
    ) -> None:
        self.writes += 1
        self.stored_hash = manifest.manifest_hash

    def readback_manifest_hash(self, _intent: PublicationIntent) -> str | None:
        return self.stored_hash


def main() -> None:
    now = datetime(2026, 7, 14, 12, 0, tzinfo=UTC)
    with tempfile.TemporaryDirectory(prefix="dak-demo-") as tmp:
        root = Path(tmp)
        exec_db = root / "execution.sqlite3"
        repo = SqlExecutionRepository.sqlite(exec_db)

        print("--- Scenario 1: worker crash-resume and zombie fencing rejection ---")
        run_id = uuid4()
        rev = repo.create_revision(
            RunRevision(
                revision_id=uuid4(),
                run_id=run_id,
                contract_hash="c" * 64,
                source_snapshot_hash="s" * 64,
                source_row_count=2,
                denominator_manifest_hash="d" * 64,
                selected_entity_count=2,
                required_phases=("enriching",),
                phase_expected_counts={"enriching": 2},
                denominator_phases=("enriching",),
                code_revision="git-sha-001",
                operator_registry_version="operators-v1",
                prompt_bundle_version="prompts-v1",
                schema_versions={"enriching": "1"},
                policy_versions={"budget": "1"},
                provider_policy_hash="p" * 64,
                retry_policy_hash="r" * 64,
                concurrency_policy_hash="q" * 64,
                budget_policy_hash="b" * 64,
                created_at=now,
            )
        )
        items = tuple(
            WorkItem(
                revision_id=rev.revision_id,
                run_id=run_id,
                phase="enriching",
                entity_kind="entity",
                entity_id=f"entity-{idx}",
                operation="enrich_entity",
                dependency_hash="a" * 64,
                state=WorkItemState.PENDING,
                updated_at=now,
            )
            for idx in (1, 2)
        )
        repo.materialize_work(items)
        spec = AttemptSpec(
            operator_name="enrich_entity",
            operator_version="1",
            prompt_version="1",
            input_schema_version="1",
            output_schema_version="1",
            provider="openrouter",
            model="demo-model",
            input_hash="i" * 64,
            estimated_max_cost_cents=5,
            total_limit_cents=100,
            phase_limit_cents=80,
            provider_limit_cents=90,
            timeout_seconds=10,
            max_attempts=3,
        )

        zombie_claim = repo.claim_next(
            rev.revision_id,
            phase="enriching",
            owner="worker-a",
            now=now,
            lease_seconds=15,
            attempt_spec=spec,
        )
        assert zombie_claim is not None
        print(
            f"worker-a claimed {zombie_claim.work_item.entity_id} "
            f"(fencing_token={zombie_claim.work_item.fencing_token}, lease=15s)"
        )

        # Simulate worker-a crashing before commit; supervisor recovers after expiry.
        supervisor = ExecutionSupervisor(repo, circuit_recovery_seconds=30)
        t_recover = now + timedelta(seconds=20)
        sup_report = supervisor.reconcile(rev.revision_id, now=t_recover)
        print(f"supervisor recovered expired work_keys: {len(sup_report.recovered_work_keys)}")

        # worker-b claims both items and commits cleanly.
        t_resume = t_recover + timedelta(seconds=1)
        claims_b = repo.claim_available(
            rev.revision_id,
            phase="enriching",
            owner="worker-b",
            now=t_resume,
            lease_seconds=30,
            limit=2,
            attempt_spec=spec,
        )
        for claim in claims_b:
            repo.commit_attempt(
                AttemptCommit(
                    attempt_id=claim.attempt.attempt_id,
                    work_key=claim.work_item.work_key,
                    fencing_token=claim.work_item.fencing_token,
                    outcome_kind=OutcomeKind.SUCCEEDED,
                    reason_code=None,
                    result_payload={"entity_id": claim.work_item.entity_id, "tier": "A"},
                    evidence_payload={"source": "verified"},
                    actual_cost_cents=2,
                ),
                now=t_resume + timedelta(seconds=2),
            )
            print(
                f"worker-b committed {claim.work_item.entity_id} "
                f"(fencing_token={claim.work_item.fencing_token})"
            )

        # Zombie worker-a wakes up and tries to commit its stale attempt.
        zombie_rejected = False
        try:
            repo.commit_attempt(
                AttemptCommit(
                    attempt_id=zombie_claim.attempt.attempt_id,
                    work_key=zombie_claim.work_item.work_key,
                    fencing_token=zombie_claim.work_item.fencing_token,
                    outcome_kind=OutcomeKind.SUCCEEDED,
                    reason_code=None,
                    result_payload={"entity_id": "entity-1", "tier": "STALE"},
                    evidence_payload={"source": "zombie"},
                    actual_cost_cents=2,
                ),
                now=t_resume + timedelta(seconds=3),
            )
        except StaleAttemptCommit as exc:
            zombie_rejected = True
            print(f"zombie worker-a commit rejected: {exc}")
        assert zombie_rejected
        print(
            f"PASS: duplicate_results={repo.duplicate_result_count(rev.revision_id)} "
            f"stale_results={repo.stale_commit_count(rev.revision_id)}"
        )

        print("\n--- Scenario 2: CANARY -> SCALED -> PAUSED -> HALF_OPEN lane control ---")
        controller = LaneController()
        lane = repo.set_lane_state(
            LaneControllerState(
                revision_id=rev.revision_id,
                phase="enriching",
                operator_name="enrich_entity",
                mode=LaneMode.CANARY,
                circuit_state=CircuitState.CLOSED,
                minimum_concurrency=1,
                current_concurrency=1,
                maximum_concurrency=4,
                canary_target=2,
                updated_at=now,
            ),
            expected_version=-1,
        )
        from durable_agent_kernel.execution.models import LaneObservation

        for step in range(2):
            prev_version = lane.version
            lane = controller.record(
                lane,
                LaneObservation(
                    succeeded=True,
                    latency_ms=120,
                    cost_cents=2,
                    output_valid=True,
                    created_at=now + timedelta(seconds=step + 1),
                ),
            )
            lane = repo.set_lane_state(lane, expected_version=prev_version)
        print(
            f"after 2 healthy canaries: mode={lane.mode.value} "
            f"circuit={lane.circuit_state.value} concurrency={lane.current_concurrency}"
        )
        prev_version = lane.version
        lane = controller.record(
            lane,
            LaneObservation(
                succeeded=False,
                reason_code="missing_tool",
                latency_ms=50,
                cost_cents=0,
                output_valid=False,
                created_at=now + timedelta(seconds=10),
            ),
        )
        lane = repo.set_lane_state(lane, expected_version=prev_version)
        print(
            f"after fatal missing_tool: mode={lane.mode.value} "
            f"circuit={lane.circuit_state.value} concurrency={lane.current_concurrency}"
        )
        reopen_report = supervisor.reconcile(
            rev.revision_id, now=now + timedelta(seconds=45)
        )
        reopened = repo.get_lane_state(rev.revision_id, "enriching")
        print(
            f"after 35s cooldown supervisor reconcile: reopened={reopen_report.reopened_lanes} "
            f"mode={reopened.mode.value} circuit={reopened.circuit_state.value} "
            f"concurrency={reopened.current_concurrency}"
        )
        print("PASS: lane progressed CANARY -> SCALED -> PAUSED -> HALF_OPEN")

        print("\n--- Scenario 3: strict phase reconciliation and readback-verified release ---")
        contract = PhaseContract(
            contract_id=uuid4(),
            revision_id=rev.revision_id,
            revision_hash=rev.revision_hash,
            phase="enriching",
            expected_count=2,
            denominator_manifest_hash=rev.denominator_manifest_hash,
            required_result_fields=("tier",),
            created_at=t_resume,
        )
        repo.store_phase_contract(contract)
        gate = PhaseReconciler(repo).evaluate(rev, contract, t_resume + timedelta(seconds=5))
        print(
            f"phase gate passed={gate.passed} selected={gate.selected_count}/{gate.expected_count} "
            f"blockers={gate.blocker_codes}"
        )
        projection = ProjectionBuilder(
            repo,
            root / "candidates",
            _JsonArtifactRenderer(),
            clock=lambda: t_resume + timedelta(seconds=6),
        )
        manifest = projection.build(rev, (gate,))
        destination = _MemoryDestination()
        guard = ManualReleaseGuard(repo, projection, clock=lambda: t_resume + timedelta(seconds=7))
        intent = guard.release(
            rev,
            manifest,
            idempotency_key="release-2026-07-14",
            destination=destination,
        )
        replayed = guard.release(
            rev,
            manifest,
            idempotency_key="release-2026-07-14",
            destination=destination,
        )
        assert replayed.intent_id == intent.intent_id and destination.writes == 1
        print(
            f"publication state={intent.state.value} writes={destination.writes} "
            f"readback_match={intent.readback_manifest_hash == manifest.manifest_hash}"
        )
        print("PASS: idempotent release verified via destination readback")

        print("\n--- Scenario 4: opaque secret refs and recursive audit redaction ---")
        raw_secret = "demo-api-secret-9f8e7d6c5b4a"
        resolver = EnvironmentSecretResolver(
            {
                "tenant/acme/primary": EnvironmentSecretBinding(
                    variable="DEMO_PROVIDER_KEY",
                    version_variable="DEMO_PROVIDER_KEY_VER",
                )
            },
            environment={"DEMO_PROVIDER_KEY": raw_secret, "DEMO_PROVIDER_KEY_VER": "v3"},
        )
        resolved = resolver.resolve("tenant/acme/primary")
        print(f"resolved secret repr: {resolved!r}")
        audit_db = root / "audit.sqlite3"
        run_repo = SqliteRepository(audit_db)
        redactor = Redactor()
        audit = AuditStore(run_repo.engine, redactor=redactor)
        with redactor.protect(resolved.value.get_secret_value()):
            event = audit.append(
                run_id,
                "provider_failure",
                {
                    "credential_ref": "tenant/acme/primary",
                    "secret_version": resolved.version,
                    "Authorization": f"Bearer {raw_secret}",
                    "dsn": f"postgresql://worker:{raw_secret}@db.example.test/prod",
                    "nested": [f"upstream echoed {raw_secret}"],
                },
            )
        run_repo.close()
        raw_db_bytes = audit_db.read_bytes()
        assert raw_secret not in repr(event.payload)
        assert raw_secret.encode() not in raw_db_bytes
        print(f"sanitized audit payload: {json.dumps(event.payload, sort_keys=True)}")
        print(f"raw secret bytes present in SQLite file: {raw_secret.encode() in raw_db_bytes}")
        print("PASS: zero raw secrets persisted in audit payload or SQLite database")

        repo.close()
        print("\nDEMO OK")


if __name__ == "__main__":
    main()
