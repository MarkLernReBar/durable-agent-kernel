from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from durable_agent_kernel.contracts import RunContract


def contract_payload(*, mode: str = "local") -> dict[str, Any]:
    is_local = mode == "local"
    return {
        "run_id": str(uuid4()),
        "tenant_id": "acme-org",
        "workspace_id": "fixture-workspace",
        "mode": mode,
        "persistence": (
            {"kind": "local_sqlite", "database_alias": "local-default"}
            if is_local
            else {
                "kind": "remote_postgres",
                "project_alias": "fixture-workspace",
                "cluster_ref": "abcdefghijklmnopqrst",
                "database_credential_ref": "tenant/fixture/postgres/database",
                "schema_version": 1,
            }
        ),
        "provider_policy": {
            "primary": "openrouter",
            "credential_ref": "platform/openrouter/default",
            "allowed_models": ["openai/gpt-5-mini"],
            "primary_model": "openai/gpt-5-mini",
            "allow_openrouter_fallback": False,
            "fallback_credential_ref": None,
            "fallback_model": None,
            "require_primary_recovery": False,
        },
        "buckets": [
            {
                "name": "Priority Batch",
                "position": 0,
                "records": [
                    {
                        "record_id": "r1",
                        "position": 0,
                        "values": {"Entity": "Acme Foods", "Domain": "acme.test"},
                    }
                ],
            }
        ],
        "budgets": {
            "total_usd": "100",
            "phase_usd": {"enriching": "70"},
            "provider_usd": {"primary": "80"},
        },
        "retry_policy": {
            "max_attempts": 3,
            "base_delay_seconds": 0,
            "max_delay_seconds": 0,
            "fallback_provider": None,
        },
        "delivery": (
            {
                "kind": "bundle",
                "artifact_schema_version": "1.0",
                "template_version": "00.2",
                "release_label": "July 2026",
                "sections": ["summary", "audit", "scores"],
            }
            if is_local
            else {"kind": "destination", "destination": "postgres://published"}
        ),
    }


@pytest.fixture
def contract() -> RunContract:
    return RunContract.model_validate(contract_payload())


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "kernel.sqlite3"


class FakeClock:
    def __init__(self) -> None:
        self.current = datetime(2026, 7, 13, 12, 0, tzinfo=UTC)

    def now(self) -> datetime:
        return self.current

    def advance(self, seconds: int) -> None:
        self.current += timedelta(seconds=seconds)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def repo(db_path: Path) -> Iterator[object]:
    from durable_agent_kernel.storage import SqliteRepository

    repository = SqliteRepository(db_path)
    try:
        yield repository
    finally:
        repository.close()
