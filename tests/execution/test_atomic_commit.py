from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest

from durable_agent_kernel.execution.models import AttemptState, WorkItemState
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from tests.execution.factories import NOW, attempt_spec, revision, success_commit, work_item


class InjectedFailure(RuntimeError):
    pass


def test_attempt_commit_is_one_atomic_transaction(tmp_path: Path) -> None:
    fail = True

    def transaction_hook(stage: str) -> None:
        if fail and stage == "after_result_insert":
            raise InjectedFailure

    repository = SqlExecutionRepository.sqlite(
        tmp_path / "execution.db", transaction_hook=transaction_hook
    )
    selected_revision = repository.create_revision(revision())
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

    with pytest.raises(InjectedFailure):
        repository.commit_attempt(success_commit(claim), now=NOW + timedelta(seconds=1))

    item_after_failure = repository.list_work(selected_revision.revision_id)[0]
    attempt_after_failure = repository.list_attempts(selected_revision.revision_id)[0]
    counts_after_failure = repository.active_runtime_counts(
        selected_revision.revision_id, "qualifying"
    )
    assert item_after_failure.state is WorkItemState.LEASED
    assert attempt_after_failure.state is AttemptState.ACTIVE
    assert counts_after_failure.active_reservations == 1

    fail = False
    committed = repository.commit_attempt(success_commit(claim), now=NOW + timedelta(seconds=1))
    counts_after_commit = repository.active_runtime_counts(
        selected_revision.revision_id, "qualifying"
    )
    assert committed.state is WorkItemState.SUCCEEDED
    assert (
        repository.list_attempts(selected_revision.revision_id)[0].state is AttemptState.SUCCEEDED
    )
    assert counts_after_commit.active_attempts == 0
    assert counts_after_commit.active_leases == 0
    assert counts_after_commit.active_reservations == 0


def test_expired_claim_is_recovered_and_stale_commit_is_rejected(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision())
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    claim = repository.claim_next(
        selected_revision.revision_id,
        phase="qualifying",
        owner="worker-a",
        now=NOW,
        lease_seconds=5,
        attempt_spec=attempt_spec(),
    )
    assert claim is not None
    recovered = repository.recover_expired(
        selected_revision.revision_id, now=NOW + timedelta(seconds=6)
    )
    assert recovered == (claim.work_item.work_key,)

    from durable_agent_kernel.execution.repository import StaleAttemptCommit

    with pytest.raises(StaleAttemptCommit):
        repository.commit_attempt(success_commit(claim), now=NOW + timedelta(seconds=7))


def test_expired_worker_cannot_commit_before_supervisor_runs(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision())
    repository.materialize_work((work_item(selected_revision=selected_revision),))
    claim = repository.claim_next(
        selected_revision.revision_id,
        phase="qualifying",
        owner="stale-worker",
        now=NOW,
        lease_seconds=5,
        attempt_spec=attempt_spec(),
    )
    assert claim is not None
    from durable_agent_kernel.execution.repository import StaleAttemptCommit

    with pytest.raises(StaleAttemptCommit, match="expired"):
        repository.commit_attempt(success_commit(claim), now=NOW + timedelta(seconds=6))
    assert len(repository.list_results(selected_revision.revision_id)) == 0
