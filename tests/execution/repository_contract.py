from __future__ import annotations

from datetime import timedelta

import pytest

from durable_agent_kernel.execution.models import WorkItemState
from durable_agent_kernel.execution.repository import (
    ExecutionRepository,
    RevisionConflict,
    WorkClaimConflict,
)
from tests.execution.factories import NOW, attempt_spec, revision, success_commit, work_item


def assert_execution_repository_contract(repository: ExecutionRepository) -> None:
    selected_revision = revision()
    stored = repository.create_revision(selected_revision)
    assert repository.create_revision(stored) == stored
    with pytest.raises(RevisionConflict):
        repository.create_revision(stored.model_copy(update={"code_revision": "changed"}))

    item = work_item(selected_revision=stored)
    assert repository.materialize_work((item,)) == (item,)
    assert repository.materialize_work((item,)) == (item,)

    claim = repository.claim_next(
        stored.revision_id,
        phase="qualifying",
        owner="worker-a",
        now=NOW,
        lease_seconds=30,
        attempt_spec=attempt_spec(),
    )
    assert claim is not None
    assert claim.work_item.state is WorkItemState.LEASED
    with pytest.raises(WorkClaimConflict):
        repository.claim_work(
            claim.work_item.work_key,
            owner="worker-b",
            now=NOW,
            lease_seconds=30,
            attempt_spec=attempt_spec(),
        )

    renewed = repository.heartbeat(
        claim.work_item.work_key,
        "worker-a",
        claim.work_item.fencing_token,
        now=NOW + timedelta(seconds=1),
        lease_seconds=30,
    )
    assert renewed.lease_expires_at is not None
    assert renewed.lease_expires_at > claim.work_item.lease_expires_at  # type: ignore[operator]

    commit = success_commit(claim)
    committed = repository.commit_attempt(commit, now=NOW + timedelta(seconds=2))
    repeated = repository.commit_attempt(commit, now=NOW + timedelta(seconds=2))
    assert repeated == committed
    assert committed.state is WorkItemState.SUCCEEDED
    assert committed.result_id is not None
    assert repository.get_result(committed.result_id).payload == {"tier": "A"}
    assert repository.duplicate_result_count(stored.revision_id) == 0
    assert repository.stale_commit_count(stored.revision_id) == 0
    assert repository.total_cost(stored.revision_id) == 2
