from __future__ import annotations

from copy import deepcopy
from uuid import uuid4

import pytest
from pydantic import ValidationError

from durable_agent_kernel.contracts import RunContract
from durable_agent_kernel.domain import ExecutionMode, canonical_hash


def base_contract(*, mode: str = "local", delivery_kind: str = "bundle") -> dict[str, object]:
    return {
        "run_id": str(uuid4()),
        "tenant_id": "acme-org",
        "workspace_id": "acme",
        "mode": mode,
        "persistence": (
            {"kind": "local_sqlite", "database_alias": "local-default"}
            if mode == "local"
            else {
                "kind": "remote_postgres",
                "project_alias": "acme",
                "cluster_ref": "abcdefghijklmnopqrst",
                "database_credential_ref": "tenant/acme/postgres/database",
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
                        "record_id": "row-1",
                        "position": 0,
                        "values": {"Entity": "Acme Foods", "Domain": "acme.test"},
                    }
                ],
            }
        ],
        "budgets": {
            "total_usd": "100.00",
            "phase_usd": {"enriching": "60.00"},
            "provider_usd": {"primary": "80.00"},
        },
        "retry_policy": {
            "max_attempts": 3,
            "base_delay_seconds": 1,
            "max_delay_seconds": 8,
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
            if delivery_kind == "bundle"
            else {"kind": "destination", "destination": "postgres://published_entities"}
        ),
    }


def test_local_contract_requires_bundle_delivery() -> None:
    with pytest.raises(ValidationError, match="Local mode requires artifact bundle delivery"):
        RunContract.model_validate(base_contract(mode="local", delivery_kind="destination"))


def test_managed_mode_rejects_bundle_delivery() -> None:
    with pytest.raises(ValidationError, match="Managed mode requires destination delivery"):
        RunContract.model_validate(base_contract(mode="managed", delivery_kind="bundle"))


def test_bundle_delivery_requires_release_label() -> None:
    payload = deepcopy(base_contract())
    del payload["delivery"]["release_label"]  # type: ignore[index]
    with pytest.raises(ValidationError, match="release_label"):
        RunContract.model_validate(payload)


def test_contract_models_are_frozen() -> None:
    contract = RunContract.model_validate(base_contract())
    with pytest.raises(ValidationError):
        contract.mode = ExecutionMode.MANAGED


def test_contract_hash_is_stable_across_mapping_order() -> None:
    assert canonical_hash({"b": 2, "a": 1}) == canonical_hash({"a": 1, "b": 2})


def test_input_values_are_copied_and_frozen() -> None:
    payload = base_contract()
    contract = RunContract.model_validate(payload)
    payload["buckets"][0]["records"][0]["values"]["Entity"] = "Changed"  # type: ignore[index]
    assert contract.buckets[0].records[0].values["Entity"] == "Acme Foods"


def test_local_mode_rejects_remote_postgres_persistence() -> None:
    payload = base_contract()
    payload["persistence"] = {
        "kind": "remote_postgres",
        "project_alias": "acme",
        "cluster_ref": "abcdefghijklmnopqrst",
        "database_credential_ref": "tenant/acme/postgres/database",
        "schema_version": 1,
    }
    with pytest.raises(ValidationError, match="Local mode requires local SQLite"):
        RunContract.model_validate(payload)


def test_managed_mode_rejects_local_sqlite_persistence() -> None:
    payload = base_contract(mode="managed", delivery_kind="destination")
    payload["persistence"] = {"kind": "local_sqlite", "database_alias": "managed"}
    with pytest.raises(ValidationError, match="Managed mode requires remote Postgres"):
        RunContract.model_validate(payload)


def test_provider_model_must_be_approved() -> None:
    payload = base_contract()
    payload["provider_policy"]["primary_model"] = "unapproved/model"  # type: ignore[index]
    with pytest.raises(ValidationError, match="primary model must be in allowed_models"):
        RunContract.model_validate(payload)


def test_provider_policy_rejects_unknown_provider() -> None:
    payload = base_contract()
    payload["provider_policy"]["primary"] = "unknown"  # type: ignore[index]
    with pytest.raises(ValidationError, match=r"provider_policy\.primary"):
        RunContract.model_validate(payload)


def test_provider_and_retry_fallback_must_agree() -> None:
    payload = base_contract(mode="managed", delivery_kind="destination")
    payload["provider_policy"] = {
        "primary": "anthropic",
        "credential_ref": "tenant/acme/anthropic",
        "allowed_models": ["claude-sonnet-4-5"],
        "primary_model": "claude-sonnet-4-5",
        "allow_openrouter_fallback": True,
        "fallback_credential_ref": "platform/openrouter/default",
        "fallback_model": "openai/gpt-5-mini",
        "require_primary_recovery": False,
    }
    with pytest.raises(ValidationError, match="requires retry fallback_provider"):
        RunContract.model_validate(payload)
    payload["retry_policy"]["fallback_provider"] = "openrouter"  # type: ignore[index]
    assert RunContract.model_validate(payload).provider_policy.allow_openrouter_fallback
