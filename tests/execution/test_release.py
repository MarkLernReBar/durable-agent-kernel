from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from threading import Event
from time import sleep

import pytest

from durable_agent_kernel.execution.projection import ProjectionBuilder
from durable_agent_kernel.execution.release import ManualReleaseGuard, ReleaseBlocked
from tests.execution.factories import NOW, revision, work_item
from tests.execution.test_projection import JsonRenderer, seeded_repository


class MemoryDestination:
    def __init__(self, *, fail_after_write_once: bool = False, delay_readback_once: bool = False):
        self.manifest_hash: str | None = None
        self.fail_after_write_once = fail_after_write_once
        self.delay_readback_once = delay_readback_once
        self.writes = 0
        self.reads = 0

    def write(self, _intent, manifest, _candidate_dir: Path) -> None:
        self.writes += 1
        self.manifest_hash = manifest.manifest_hash
        if self.fail_after_write_once:
            self.fail_after_write_once = False
            raise OSError("injected destination disconnect")

    def readback_manifest_hash(self, _intent) -> str | None:
        self.reads += 1
        if self.delay_readback_once and self.reads == 1:
            return None
        return self.manifest_hash


def release_fixture(tmp_path: Path):
    repository, selected_revision, contract, report = seeded_repository(tmp_path)
    builder = ProjectionBuilder(repository, tmp_path / "candidates", JsonRenderer())
    manifest = builder.build(selected_revision, (report,))
    guard = ManualReleaseGuard(repository, builder, clock=lambda: NOW)
    return repository, selected_revision, contract, manifest, guard, builder


def test_release_rejects_mutated_promoted_artifact(tmp_path: Path) -> None:
    _repository, selected_revision, _contract, manifest, guard, builder = release_fixture(tmp_path)
    (builder.candidate_directory(manifest) / "research.json").write_text(
        "tampered", encoding="utf-8"
    )
    with pytest.raises(ReleaseBlocked, match="artifact"):
        guard.release(
            selected_revision,
            manifest,
            idempotency_key="release-1",
            destination=MemoryDestination(),
        )


def test_fresh_reconciliation_rejects_new_unresolved_work(tmp_path: Path) -> None:
    repository, selected_revision, _contract, manifest, guard, _builder = release_fixture(tmp_path)
    repository.materialize_work(
        (
            work_item(
                selected_revision=selected_revision,
                entity_id="acct-new",
            ),
        )
    )
    with pytest.raises(ReleaseBlocked, match=r"count_mismatch|pending"):
        guard.release(
            selected_revision,
            manifest,
            idempotency_key="release-1",
            destination=MemoryDestination(),
        )


def test_partial_destination_write_recovers_with_same_idempotency_key(tmp_path: Path) -> None:
    _repository, selected_revision, _contract, manifest, guard, _builder = release_fixture(tmp_path)
    destination = MemoryDestination(fail_after_write_once=True)
    with pytest.raises(OSError, match="disconnect"):
        guard.release(
            selected_revision,
            manifest,
            idempotency_key="release-1",
            destination=destination,
        )
    completed = guard.release(
        selected_revision,
        manifest,
        idempotency_key="release-1",
        destination=destination,
    )
    assert completed.state.value == "completed"
    assert completed.readback_manifest_hash == manifest.manifest_hash


def test_missing_readback_never_counts_as_release_success(tmp_path: Path) -> None:
    _repository, selected_revision, _contract, manifest, guard, _builder = release_fixture(tmp_path)
    destination = MemoryDestination(delay_readback_once=True)
    with pytest.raises(ReleaseBlocked, match="readback"):
        guard.release(
            selected_revision,
            manifest,
            idempotency_key="release-1",
            destination=destination,
        )
    completed = guard.release(
        selected_revision,
        manifest,
        idempotency_key="release-1",
        destination=destination,
    )
    assert completed.state.value == "completed"


def test_idempotency_key_cannot_release_another_candidate(tmp_path: Path) -> None:
    _repository, selected_revision, _contract, manifest, guard, _builder = release_fixture(tmp_path)
    destination = MemoryDestination()
    guard.release(
        selected_revision,
        manifest,
        idempotency_key="release-1",
        destination=destination,
    )
    changed = manifest.model_copy(update={"candidate_id": __import__("uuid").uuid4()})
    with pytest.raises(ReleaseBlocked, match="idempotency"):
        guard.release(
            selected_revision,
            changed,
            idempotency_key="release-1",
            destination=destination,
        )


def test_release_rejects_incomplete_durable_contract_registry(tmp_path: Path) -> None:
    repository, selected_revision, _contract, manifest, guard, _builder = release_fixture(tmp_path)
    incomplete_revision = repository.create_revision(
        revision(
            run_id=selected_revision.run_id,
            required_phases=("qualifying", "researching_accounts"),
        )
    )
    mismatched_manifest = manifest.model_copy(
        update={
            "revision_id": incomplete_revision.revision_id,
            "revision_hash": incomplete_revision.revision_hash,
            "denominator_manifest_hash": incomplete_revision.denominator_manifest_hash,
        }
    )
    with pytest.raises(ReleaseBlocked, match="required phase"):
        guard.release(
            incomplete_revision,
            mismatched_manifest,
            idempotency_key="release-incomplete",
            destination=MemoryDestination(),
        )


def test_concurrent_releaser_cannot_execute_second_destination_write(tmp_path: Path) -> None:
    _repository, selected_revision, _contract, manifest, guard, _builder = release_fixture(tmp_path)
    write_started = Event()
    allow_write = Event()

    class BlockingDestination(MemoryDestination):
        def write(self, intent, selected_manifest, candidate_dir: Path) -> None:
            self.writes += 1
            write_started.set()
            assert allow_write.wait(timeout=2)
            self.manifest_hash = selected_manifest.manifest_hash

    destination = BlockingDestination()
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(
            guard.release,
            selected_revision,
            manifest,
            idempotency_key="release-concurrent",
            destination=destination,
        )
        assert write_started.wait(timeout=2)
        with pytest.raises(ReleaseBlocked, match="owned by another worker"):
            guard.release(
                selected_revision,
                manifest,
                idempotency_key="release-concurrent",
                destination=destination,
            )
        allow_write.set()
        assert first.result().state.value == "completed"
    assert destination.writes == 1


def test_long_destination_write_renews_fence_before_expiry(tmp_path: Path) -> None:
    repository, selected_revision, _contract, manifest, _guard, builder = release_fixture(tmp_path)

    class MutableReleaseClock:
        current = NOW

        def __call__(self):
            return self.current

    clock = MutableReleaseClock()
    guard = ManualReleaseGuard(
        repository,
        builder,
        clock=clock,
        write_lease_seconds=1,
        write_heartbeat_seconds=0.01,
    )
    write_started = Event()
    allow_write = Event()

    class SlowDestination(MemoryDestination):
        def write(self, intent, selected_manifest, candidate_dir: Path) -> None:
            self.writes += 1
            write_started.set()
            assert allow_write.wait(timeout=2)
            self.manifest_hash = selected_manifest.manifest_hash

    destination = SlowDestination()
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(
            guard.release,
            selected_revision,
            manifest,
            idempotency_key="release-long-write",
            destination=destination,
        )
        assert write_started.wait(timeout=2)
        clock.current += timedelta(seconds=0.5)
        sleep(0.03)
        clock.current += timedelta(seconds=0.5)
        sleep(0.03)
        with pytest.raises(ReleaseBlocked, match="owned by another worker"):
            guard.release(
                selected_revision,
                manifest,
                idempotency_key="release-long-write",
                destination=destination,
            )
        allow_write.set()
        assert first.result().state.value == "completed"
    assert destination.writes == 1
