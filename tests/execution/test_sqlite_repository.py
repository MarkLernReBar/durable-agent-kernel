from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from threading import Barrier

from durable_agent_kernel.execution.models import LaneMode, WorkItemState
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from durable_agent_kernel.resilience import BudgetExceeded
from tests.execution.factories import NOW, attempt_spec, revision, work_item
from tests.execution.repository_contract import assert_execution_repository_contract
from tests.execution.scheduler_fixtures import lane


def test_sqlite_execution_repository_contract(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    try:
        assert_execution_repository_contract(repository)
    finally:
        repository.close()


def test_future_retry_does_not_starve_due_work_at_claim_limit(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(selected_entity_count=2))
    items = sorted(
        (
            work_item(selected_revision=selected_revision, entity_id="acct-a"),
            work_item(selected_revision=selected_revision, entity_id="acct-b"),
        ),
        key=lambda item: item.work_key,
    )
    future = items[0].model_copy(
        update={
            "state": WorkItemState.RETRY_WAIT,
            "next_attempt_at": NOW + timedelta(hours=1),
        }
    )
    repository.materialize_work((future, items[1]))
    claims = repository.claim_available(
        selected_revision.revision_id,
        phase="qualifying",
        owner="worker-a",
        now=NOW,
        lease_seconds=30,
        limit=1,
        attempt_spec=attempt_spec(),
    )
    assert len(claims) == 1
    assert claims[0].work_item.entity_id == items[1].entity_id


def test_concurrent_claims_share_one_atomic_budget_headroom(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision(selected_entity_count=2))
    items = tuple(
        work_item(selected_revision=selected_revision, entity_id=f"acct-{index}")
        for index in range(2)
    )
    repository.materialize_work(items)
    barrier = Barrier(2)
    constrained = replace(
        attempt_spec(),
        total_limit_cents=5,
        phase_limit_cents=5,
        provider_limit_cents=5,
    )

    def claim(item, owner):
        barrier.wait()
        try:
            repository.claim_work(
                item.work_key,
                owner=owner,
                now=NOW,
                lease_seconds=30,
                attempt_spec=constrained,
            )
            return "claimed"
        except BudgetExceeded:
            return "budget_blocked"

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = tuple(
            pool.map(
                lambda args: claim(*args),
                zip(items, ("worker-a", "worker-b"), strict=True),
            )
        )
    assert sorted(outcomes) == ["budget_blocked", "claimed"]
    counts = repository.active_runtime_counts(selected_revision.revision_id, "qualifying")
    assert counts.active_reservations == 1


def test_concurrent_schedulers_cannot_double_reserve_canary_sample(tmp_path: Path) -> None:
    repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
    selected_revision = repository.create_revision(revision())
    canary = lane(selected_revision, concurrency=10).model_copy(
        update={"mode": LaneMode.CANARY, "canary_target": 3}
    )
    repository.set_lane_state(canary, expected_version=-1)
    barrier = Barrier(2)

    def reserve(_worker: str) -> int:
        barrier.wait()
        return repository.reserve_canary_slots(
            selected_revision.revision_id,
            "qualifying",
            requested=10,
            now=NOW,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        reservations = tuple(pool.map(reserve, ("worker-a", "worker-b")))
    assert sum(reservations) == 3
    assert sorted(reservations) == [0, 3]
    assert (
        repository.get_lane_state(selected_revision.revision_id, "qualifying").canary_reserved == 3
    )
