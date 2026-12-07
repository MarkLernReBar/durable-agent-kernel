from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from threading import Event, Thread
from typing import Protocol
from uuid import NAMESPACE_URL, uuid4, uuid5

from durable_agent_kernel.domain import canonical_hash
from durable_agent_kernel.execution.models import (
    DeliveryCandidateManifest,
    PublicationIntent,
    PublicationState,
    RunRevision,
)
from durable_agent_kernel.execution.projection import ProjectionBuilder
from durable_agent_kernel.execution.reconcile import PhaseReconciler
from durable_agent_kernel.execution.repository import (
    ExecutionRepository,
    WorkMaterializationConflict,
)


class ReleaseBlocked(RuntimeError):
    pass


class PublicationDestination(Protocol):
    def write(
        self,
        intent: PublicationIntent,
        manifest: DeliveryCandidateManifest,
        candidate_dir: Path,
    ) -> None: ...

    def readback_manifest_hash(self, intent: PublicationIntent) -> str | None: ...


class ManualReleaseGuard:
    def __init__(
        self,
        repository: ExecutionRepository,
        projection: ProjectionBuilder,
        *,
        clock: Callable[[], datetime],
        write_lease_seconds: float = 30,
        write_heartbeat_seconds: float | None = None,
    ) -> None:
        if write_lease_seconds < 1:
            raise ValueError("write_lease_seconds must be positive")
        self.repository = repository
        self.projection = projection
        self.clock = clock
        self.write_lease = timedelta(seconds=write_lease_seconds)
        heartbeat = write_heartbeat_seconds or write_lease_seconds / 3
        if heartbeat <= 0 or heartbeat >= write_lease_seconds:
            raise ValueError("write heartbeat must be positive and shorter than lease")
        self.write_lease_seconds = write_lease_seconds
        self.write_heartbeat_seconds = heartbeat
        self.reconciler = PhaseReconciler(repository)

    def release(
        self,
        revision: RunRevision,
        manifest: DeliveryCandidateManifest,
        *,
        idempotency_key: str,
        destination: PublicationDestination,
    ) -> PublicationIntent:
        if not idempotency_key:
            raise ReleaseBlocked("idempotency key is required")
        if (
            manifest.revision_id != revision.revision_id
            or manifest.revision_hash != revision.revision_hash
        ):
            raise ReleaseBlocked("candidate revision mismatch")
        if manifest.denominator_manifest_hash != revision.denominator_manifest_hash:
            raise ReleaseBlocked("candidate denominator mismatch")

        required_phases = set(revision.required_phases)
        stored_contracts = self.repository.list_phase_contracts(revision.revision_id)
        stored_by_phase = {contract.phase: contract for contract in stored_contracts}
        if set(stored_by_phase) != required_phases:
            raise ReleaseBlocked("required phase set is incomplete or mismatched")
        if len(stored_by_phase) != len(stored_contracts):
            raise ReleaseBlocked("durable required phase contracts contain duplicates")
        if set(manifest.phase_report_hashes) != required_phases:
            raise ReleaseBlocked("candidate required phase set is incomplete")

        now = self.clock()
        for contract in stored_contracts:
            report = self.reconciler.evaluate(revision, contract, now)
            if not report.passed:
                raise ReleaseBlocked(
                    f"phase {contract.phase} is unresolved: {', '.join(report.blocker_codes)}"
                )

        key_hash = canonical_hash({"idempotency_key": idempotency_key})
        existing = self.repository.get_publication_intent(key_hash)
        if existing is not None and existing.candidate_id != manifest.candidate_id:
            raise ReleaseBlocked("idempotency key belongs to another candidate")
        if not self.projection.verify(manifest):
            raise ReleaseBlocked("candidate artifact hash verification failed")
        if self.repository.ledger_watermark(revision.revision_id) != manifest.ledger_watermark:
            raise ReleaseBlocked("candidate ledger watermark is stale")

        intent = existing or PublicationIntent(
            intent_id=uuid5(NAMESPACE_URL, f"release:{revision.revision_id}:{key_hash}"),
            run_id=revision.run_id,
            revision_id=revision.revision_id,
            candidate_id=manifest.candidate_id,
            idempotency_key_hash=key_hash,
            destination=destination.__class__.__qualname__,
            state=PublicationState.INTENT,
            expected_manifest_hash=manifest.manifest_hash,
            created_at=now,
            updated_at=now,
        )
        if existing is None:
            try:
                intent = self.repository.create_publication_intent(intent)
            except WorkMaterializationConflict:
                raced = self.repository.get_publication_intent(key_hash)
                if raced is None:
                    raise ReleaseBlocked(
                        "publication intent disappeared during creation race"
                    ) from None
                intent = raced
        if intent.expected_manifest_hash != manifest.manifest_hash:
            raise ReleaseBlocked("idempotency intent manifest conflict")

        writer_id = str(uuid4())
        for _race_attempt in range(8):
            if intent.state is PublicationState.COMPLETED:
                if destination.readback_manifest_hash(intent) != manifest.manifest_hash:
                    raise ReleaseBlocked("completed publication failed destination readback")
                return intent
            try:
                if intent.state is PublicationState.INTENT:
                    changed = intent.model_copy(
                        update={
                            "state": PublicationState.WRITING,
                            "writer_id": writer_id,
                            "fencing_token": intent.fencing_token + 1,
                            "lease_expires_at": now + self.write_lease,
                            "updated_at": now,
                        }
                    )
                    intent = self.repository.update_publication_intent(
                        changed,
                        expected_state=PublicationState.INTENT,
                        expected_fencing_token=intent.fencing_token,
                    )
                    continue
                if intent.state is PublicationState.WRITING:
                    current_time = self.clock()
                    if intent.writer_id != writer_id:
                        readback_hash = destination.readback_manifest_hash(intent)
                        if readback_hash == manifest.manifest_hash:
                            changed = intent.model_copy(
                                update={
                                    "state": PublicationState.VERIFYING,
                                    "writer_id": None,
                                    "lease_expires_at": None,
                                    "updated_at": current_time,
                                }
                            )
                            intent = self.repository.update_publication_intent(
                                changed,
                                expected_state=PublicationState.WRITING,
                                expected_fencing_token=intent.fencing_token,
                            )
                            continue
                        if readback_hash is not None:
                            raise ReleaseBlocked("destination readback manifest mismatch")
                        if (
                            intent.lease_expires_at is not None
                            and intent.lease_expires_at > current_time
                        ):
                            raise ReleaseBlocked("publication write is owned by another worker")
                        changed = intent.model_copy(
                            update={
                                "writer_id": writer_id,
                                "fencing_token": intent.fencing_token + 1,
                                "lease_expires_at": current_time + self.write_lease,
                                "updated_at": current_time,
                            }
                        )
                        intent = self.repository.update_publication_intent(
                            changed,
                            expected_state=PublicationState.WRITING,
                            expected_fencing_token=intent.fencing_token,
                        )
                        continue
                    self._write_with_heartbeat(intent, manifest, destination)
                    changed = intent.model_copy(
                        update={
                            "state": PublicationState.VERIFYING,
                            "writer_id": None,
                            "lease_expires_at": None,
                            "updated_at": self.clock(),
                        }
                    )
                    intent = self.repository.update_publication_intent(
                        changed,
                        expected_state=PublicationState.WRITING,
                        expected_fencing_token=intent.fencing_token,
                    )
                    continue
                if intent.state is PublicationState.VERIFYING:
                    readback_hash = destination.readback_manifest_hash(intent)
                    if readback_hash is None:
                        raise ReleaseBlocked("destination readback is not yet available")
                    if readback_hash != manifest.manifest_hash:
                        raise ReleaseBlocked("destination readback manifest mismatch")
                    changed = intent.model_copy(
                        update={
                            "state": PublicationState.COMPLETED,
                            "readback_manifest_hash": readback_hash,
                            "updated_at": self.clock(),
                        }
                    )
                    intent = self.repository.update_publication_intent(
                        changed,
                        expected_state=PublicationState.VERIFYING,
                        expected_fencing_token=intent.fencing_token,
                    )
                    continue
                raise ReleaseBlocked(f"publication intent is {intent.state.value}")
            except WorkMaterializationConflict:
                refreshed = self.repository.get_publication_intent(key_hash)
                if refreshed is None:
                    raise ReleaseBlocked("publication intent disappeared during recovery") from None
                intent = refreshed
        raise ReleaseBlocked("publication race did not converge")

    def _write_with_heartbeat(
        self,
        intent: PublicationIntent,
        manifest: DeliveryCandidateManifest,
        destination: PublicationDestination,
    ) -> None:
        assert intent.writer_id is not None
        stop = Event()
        failures: list[BaseException] = []

        def renew() -> None:
            while not stop.wait(self.write_heartbeat_seconds):
                try:
                    self.repository.renew_publication_lease(
                        intent.intent_id,
                        writer_id=intent.writer_id or "",
                        fencing_token=intent.fencing_token,
                        now=self.clock(),
                        lease_seconds=self.write_lease_seconds,
                    )
                except BaseException as exc:
                    failures.append(exc)
                    return

        heartbeat = Thread(target=renew, name=f"publication-{intent.intent_id}", daemon=True)
        heartbeat.start()
        try:
            destination.write(
                intent,
                manifest,
                self.projection.candidate_directory(manifest),
            )
        finally:
            stop.set()
            heartbeat.join(timeout=self.write_heartbeat_seconds + 1)
        if failures:
            raise ReleaseBlocked("publication write lease renewal failed") from failures[0]
