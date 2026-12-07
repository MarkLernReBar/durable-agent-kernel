from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any

from pydantic import SecretStr

from durable_agent_kernel.audit import AuditStore
from durable_agent_kernel.contracts import ProviderName, RetryPolicy, RunContract
from durable_agent_kernel.domain import OutcomeKind
from durable_agent_kernel.provider_runtime import ProviderRuntime
from durable_agent_kernel.providers.base import ProviderInvocation, ProviderUsage
from durable_agent_kernel.redaction import Redactor
from durable_agent_kernel.resilience import BudgetLedger, RetryExecutor
from durable_agent_kernel.secrets import ResolvedSecret, SecretResolutionError
from durable_agent_kernel.storage import SqliteRepository
from tests.conftest import contract_payload


class FakeSecrets:
    def __init__(self, unavailable: set[str] | None = None) -> None:
        self.unavailable = unavailable or set()

    def resolve(self, reference: str) -> ResolvedSecret:
        if reference in self.unavailable:
            raise SecretResolutionError(f"unavailable: {reference}")
        return ResolvedSecret(SecretStr(f"secret-for-{reference}"), "v1")


class FakeAdapter:
    def __init__(self, provider: ProviderName) -> None:
        self.provider = provider

    def build_model(self, *, model: str, secret: ResolvedSecret) -> Any:
        return {"provider": self.provider, "model": model}


class FakeProviders:
    def get(self, provider: ProviderName) -> FakeAdapter:
        return FakeAdapter(provider)


def invocation(provider: ProviderName, model: str, cost: str = "0.25") -> ProviderInvocation:
    return ProviderInvocation(
        structured_response={"ok": True},
        usage=ProviderUsage(10, 5, 15, Decimal(cost)),
        provider=provider,
        model=model,
    )


def ledger(repository: SqliteRepository, contract: RunContract) -> BudgetLedger:
    return BudgetLedger(
        repository,
        run_id=str(contract.run_id),
        total_usd=contract.budgets.total_usd,
        phase_usd=contract.budgets.phase_usd,
        provider_usd={"openrouter": Decimal("80"), "anthropic": Decimal("80")},
    )


def runtime(
    repository: SqliteRepository,
    audit: AuditStore,
    *,
    unavailable: set[str] | None = None,
    attempts: int = 1,
) -> ProviderRuntime:
    return ProviderRuntime(
        secrets=FakeSecrets(unavailable),
        providers=FakeProviders(),
        redactor=audit.redactor,
        retry=RetryExecutor(
            RetryPolicy(
                max_attempts=attempts,
                base_delay_seconds=0,
                max_delay_seconds=0,
                fallback_provider="openrouter",
            )
        ),
        audit=audit,
        runs=repository,
    )


def test_openrouter_primary_is_not_degraded(tmp_path: Path) -> None:
    repository = SqliteRepository(tmp_path / "runtime.sqlite3")
    audit = AuditStore(repository.engine)
    contract = RunContract.model_validate(contract_payload())
    repository.create_run(contract)
    result = runtime(repository, audit).execute(
        run_id=contract.run_id,
        work_item_id="entity-1",
        phase="enriching",
        policy=contract.provider_policy,
        budget=ledger(repository, contract),
        estimated_cost_usd=Decimal("0.50"),
        operation=lambda _model: invocation(
            ProviderName.OPENROUTER, contract.provider_policy.primary_model
        ),
    )
    assert result.outcome.kind is OutcomeKind.SUCCEEDED
    assert not result.degraded
    assert not repository.get_run(contract.run_id).degraded


def test_tenant_provider_outage_falls_back_and_stays_degraded(tmp_path: Path) -> None:
    repository = SqliteRepository(tmp_path / "runtime.sqlite3")
    redactor = Redactor()
    audit = AuditStore(repository.engine, redactor=redactor)
    payload = contract_payload(mode="managed")
    payload["provider_policy"] = {
        "primary": "anthropic",
        "credential_ref": "tenant/acme/anthropic",
        "allowed_models": ["claude-sonnet-4-5"],
        "primary_model": "claude-sonnet-4-5",
        "allow_openrouter_fallback": True,
        "fallback_credential_ref": "platform/openrouter/default",
        "fallback_model": "openai/gpt-5-mini",
        "require_primary_recovery": False,
        "circuit_breaker": {"failure_threshold": 1, "recovery_timeout_seconds": 60},
    }
    payload["retry_policy"]["fallback_provider"] = "openrouter"
    contract = RunContract.model_validate(payload)
    repository.create_run(contract)
    selected_runtime = runtime(repository, audit, unavailable={"tenant/acme/anthropic"}, attempts=1)
    result = selected_runtime.execute(
        run_id=contract.run_id,
        work_item_id="entity-1",
        phase="enriching",
        policy=contract.provider_policy,
        budget=ledger(repository, contract),
        estimated_cost_usd=Decimal("0.50"),
        operation=lambda _model: invocation(ProviderName.OPENROUTER, "openai/gpt-5-mini"),
    )
    assert result.outcome.kind is OutcomeKind.SUCCEEDED
    assert result.degraded
    assert repository.get_run(contract.run_id).degraded
    assert any(event.event_type == "provider_fallback" for event in audit.list(contract.run_id))
    second = selected_runtime.execute(
        run_id=contract.run_id,
        work_item_id="entity-2",
        phase="enriching",
        policy=contract.provider_policy,
        budget=ledger(repository, contract),
        estimated_cost_usd=Decimal("0.50"),
        operation=lambda _model: invocation(ProviderName.OPENROUTER, "openai/gpt-5-mini"),
    )
    assert second.degraded
    assert any(
        event.payload.get("reason_code") == "provider_circuit_open"
        for event in audit.list(contract.run_id)
    )


def test_validation_failure_never_falls_back(tmp_path: Path) -> None:
    repository = SqliteRepository(tmp_path / "runtime.sqlite3")
    audit = AuditStore(repository.engine)
    payload = contract_payload(mode="managed")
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
    payload["retry_policy"]["fallback_provider"] = "openrouter"
    contract = RunContract.model_validate(payload)
    repository.create_run(contract)

    class BadRequest(RuntimeError):
        status_code = 400

    calls = 0

    def fail(_model: Any) -> ProviderInvocation:
        nonlocal calls
        calls += 1
        raise BadRequest("invalid request")

    result = runtime(repository, audit).execute(
        run_id=contract.run_id,
        work_item_id="entity-1",
        phase="enriching",
        policy=contract.provider_policy,
        budget=ledger(repository, contract),
        estimated_cost_usd=Decimal("0.50"),
        operation=fail,
    )
    assert result.outcome.kind is OutcomeKind.VALIDATION_FAILED
    assert calls == 1
    assert not result.degraded


def test_provider_exception_is_sanitized_after_secret_scope_exits(tmp_path: Path) -> None:
    repository = SqliteRepository(tmp_path / "runtime.sqlite3")
    audit = AuditStore(repository.engine)
    contract = RunContract.model_validate(contract_payload())
    repository.create_run(contract)
    leaked = "secret-for-platform/openrouter/default"

    class LeakyAdapter(FakeAdapter):
        def build_model(self, *, model: str, secret: ResolvedSecret) -> Any:
            raise RuntimeError(f"Authorization: Bearer {secret.value.get_secret_value()}")

    class LeakyProviders:
        def get(self, provider: ProviderName) -> LeakyAdapter:
            return LeakyAdapter(provider)

    provider_runtime = ProviderRuntime(
        secrets=FakeSecrets(),
        providers=LeakyProviders(),
        redactor=audit.redactor,
        retry=RetryExecutor(
            RetryPolicy(
                max_attempts=1,
                base_delay_seconds=0,
                max_delay_seconds=0,
                fallback_provider=None,
            )
        ),
        audit=audit,
        runs=repository,
    )
    result = provider_runtime.execute(
        run_id=contract.run_id,
        work_item_id="entity-1",
        phase="enriching",
        policy=contract.provider_policy,
        budget=ledger(repository, contract),
        estimated_cost_usd=Decimal("0.50"),
        operation=lambda _model: invocation(ProviderName.OPENROUTER, "unused"),
    )
    assert leaked not in (result.outcome.message or "")
    events = audit.list(contract.run_id)
    assert leaked not in repr(events)
    assert events[-1].payload["credential_ref"] == "platform/openrouter/default"


def test_budget_block_prevents_provider_call_and_fallback(tmp_path: Path) -> None:
    repository = SqliteRepository(tmp_path / "runtime.sqlite3")
    audit = AuditStore(repository.engine)
    contract = RunContract.model_validate(contract_payload())
    repository.create_run(contract)
    calls = 0

    def must_not_call(_model: Any) -> ProviderInvocation:
        nonlocal calls
        calls += 1
        return invocation(ProviderName.OPENROUTER, contract.provider_policy.primary_model)

    result = runtime(repository, audit).execute(
        run_id=contract.run_id,
        work_item_id="entity-1",
        phase="enriching",
        policy=contract.provider_policy,
        budget=ledger(repository, contract),
        estimated_cost_usd=Decimal("101.00"),
        operation=must_not_call,
    )
    assert result.outcome.kind is OutcomeKind.BUDGET_BLOCKED
    assert calls == 0
    assert not result.degraded


def test_provider_metadata_must_match_approved_policy(tmp_path: Path) -> None:
    repository = SqliteRepository(tmp_path / "runtime.sqlite3")
    audit = AuditStore(repository.engine)
    contract = RunContract.model_validate(contract_payload())
    repository.create_run(contract)
    result = runtime(repository, audit).execute(
        run_id=contract.run_id,
        work_item_id="entity-1",
        phase="enriching",
        policy=contract.provider_policy,
        budget=ledger(repository, contract),
        estimated_cost_usd=Decimal("0.50"),
        operation=lambda _model: invocation(ProviderName.OPENAI, "unapproved-model"),
    )
    assert result.outcome.kind is OutcomeKind.VALIDATION_FAILED
    assert result.outcome.reason_code == "provider_invalid_response"
