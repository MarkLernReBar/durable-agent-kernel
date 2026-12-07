from __future__ import annotations

import pytest

from durable_agent_kernel.storage import LeaseConflict, SqliteRepository, StaleFencingToken
from tests.conftest import FakeClock


def test_active_lease_cannot_be_stolen(repo: SqliteRepository, clock: FakeClock) -> None:
    repo.acquire_lease("work-1", "worker-a", ttl_seconds=30, now=clock.now())
    with pytest.raises(LeaseConflict):
        repo.acquire_lease("work-1", "worker-b", ttl_seconds=30, now=clock.now())


def test_expired_lease_can_be_reclaimed(repo: SqliteRepository, clock: FakeClock) -> None:
    first = repo.acquire_lease("work-1", "worker-a", ttl_seconds=30, now=clock.now())
    clock.advance(31)
    second = repo.acquire_lease("work-1", "worker-b", ttl_seconds=30, now=clock.now())
    assert second.fencing_token > first.fencing_token


def test_stale_fencing_token_cannot_commit(repo: SqliteRepository, clock: FakeClock) -> None:
    first = repo.acquire_lease("work-1", "worker-a", ttl_seconds=10, now=clock.now())
    clock.advance(11)
    repo.acquire_lease("work-1", "worker-b", ttl_seconds=10, now=clock.now())
    with pytest.raises(StaleFencingToken):
        repo.commit_work("work-1", first.fencing_token, {"status": "complete"})


def test_heartbeat_extends_matching_lease(repo: SqliteRepository, clock: FakeClock) -> None:
    lease = repo.acquire_lease("work-1", "worker-a", ttl_seconds=10, now=clock.now())
    clock.advance(5)
    renewed = repo.heartbeat_lease(
        "work-1", "worker-a", lease.fencing_token, ttl_seconds=10, now=clock.now()
    )
    assert renewed.expires_at > lease.expires_at
