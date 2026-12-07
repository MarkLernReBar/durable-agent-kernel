from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from decimal import Decimal
from typing import Any, Protocol
from uuid import UUID

from durable_agent_kernel.contracts import CircuitBreakerPolicy, ProviderName, ProviderPolicy
from durable_agent_kernel.domain import Outcome, OutcomeKind
from durable_agent_kernel.providers.base import ProviderAdapter, ProviderInvocation
from durable_agent_kernel.providers.errors import ProviderFailureKind, classify_provider_exception
from durable_agent_kernel.redaction import Redactor
from durable_agent_kernel.repositories import AuditRepository, RunRepository
from durable_agent_kernel.resilience import (
    BudgetExceeded,
    BudgetLedger,
    CircuitBreaker,
    CircuitOpen,
    ExecutionResult,
    RetryExecutor,
)
from durable_agent_kernel.secrets import SecretResolutionError, SecretResolver


class ProviderRegistry(Protocol):
    def get(self, provider: ProviderName) -> ProviderAdapter: ...


ProviderOperation = Callable[[Any], ProviderInvocation]


class ProviderRuntime:
    def __init__(
        self,
        *,
        secrets: SecretResolver,
        providers: ProviderRegistry,
        redactor: Redactor,
        retry: RetryExecutor,
        audit: AuditRepository | None = None,
        runs: RunRepository | None = None,
    ) -> None:
        self.secrets = secrets
        self.providers = providers
        self.redactor = redactor
        self.retry = retry
        self.audit = audit
        self.runs = runs
        self._circuits: dict[tuple[ProviderName, str, str], CircuitBreaker] = {}

    def execute(
        self,
        *,
        run_id: UUID,
        work_item_id: str,
        phase: str,
        policy: ProviderPolicy,
        budget: BudgetLedger,
        estimated_cost_usd: Decimal,
        operation: ProviderOperation,
    ) -> ExecutionResult:
        def primary() -> Outcome:
            return self._attempt(
                run_id=run_id,
                work_item_id=work_item_id,
                phase=phase,
                provider=policy.primary,
                credential_ref=policy.credential_ref,
                model=policy.primary_model,
                budget=budget,
                estimated_cost_usd=estimated_cost_usd,
                operation=operation,
                circuit=self._breaker(
                    policy.primary,
                    policy.credential_ref,
                    policy.primary_model,
                    policy.circuit_breaker,
                ),
            )

        fallback = None
        if policy.allow_openrouter_fallback:
            assert policy.fallback_credential_ref is not None
            assert policy.fallback_model is not None

            def execute_fallback() -> Outcome:
                return self._attempt(
                    run_id=run_id,
                    work_item_id=work_item_id,
                    phase=phase,
                    provider=ProviderName.OPENROUTER,
                    credential_ref=policy.fallback_credential_ref or "",
                    model=policy.fallback_model or "",
                    budget=budget,
                    estimated_cost_usd=estimated_cost_usd,
                    operation=operation,
                    circuit=self._breaker(
                        ProviderName.OPENROUTER,
                        policy.fallback_credential_ref or "",
                        policy.fallback_model or "",
                        policy.circuit_breaker,
                    ),
                )

            fallback = execute_fallback

        result = self.retry.execute(policy.primary.value, primary, fallback=fallback)
        if result.degraded:
            reason = {
                "work_item_id": work_item_id,
                "failed_primary": policy.primary.value,
                "active_provider": result.provider,
                "reason_code": (
                    result.primary_outcome.reason_code if result.primary_outcome else None
                ),
            }
            if self.runs is not None:
                self.runs.mark_degraded(run_id, reason)
            if self.audit is not None:
                self.audit.append(run_id, "provider_fallback", reason)
        return result

    def _attempt(
        self,
        *,
        run_id: UUID,
        work_item_id: str,
        phase: str,
        provider: ProviderName,
        credential_ref: str,
        model: str,
        budget: BudgetLedger,
        estimated_cost_usd: Decimal,
        operation: ProviderOperation,
        circuit: CircuitBreaker,
    ) -> Outcome:
        try:
            circuit.before_call()
        except CircuitOpen as error:
            self._audit_attempt(
                run_id,
                work_item_id,
                provider,
                model,
                credential_ref,
                None,
                "provider_circuit_open",
            )
            return Outcome(
                kind=OutcomeKind.PROVIDER_UNAVAILABLE,
                reason_code="provider_circuit_open",
                message=str(error),
            )
        try:
            reservation = budget.reserve(phase, provider.value, estimated_cost_usd)
        except BudgetExceeded as error:
            self._audit_attempt(
                run_id,
                work_item_id,
                provider,
                model,
                credential_ref,
                None,
                "provider_budget_blocked",
            )
            return Outcome(
                kind=OutcomeKind.BUDGET_BLOCKED,
                reason_code="provider_budget_blocked",
                message=str(error),
            )
        secret_version: str | None = None
        resolved_value: str | None = None
        try:
            secret = self.secrets.resolve(credential_ref)
            secret_version = secret.version
            resolved_value = secret.value.get_secret_value()
            with self.redactor.protect(resolved_value):
                chat_model = self.providers.get(provider).build_model(model=model, secret=secret)
                invocation = operation(chat_model)
            if invocation.provider is not provider or invocation.model != model:
                raise ValueError("Provider invocation metadata does not match approved policy")
            actual = invocation.usage.cost_usd
            reservation.settle(actual if actual is not None else estimated_cost_usd)
            circuit.record_success()
            self._audit_attempt(
                run_id,
                work_item_id,
                provider,
                model,
                credential_ref,
                secret_version,
                "succeeded",
                cost_estimated=actual is None,
            )
            return Outcome(kind=OutcomeKind.SUCCEEDED, value=invocation)
        except SecretResolutionError as error:
            reservation.settle(Decimal("0"))
            circuit.record_failure()
            self._audit_attempt(
                run_id,
                work_item_id,
                provider,
                model,
                credential_ref,
                None,
                "provider_secret_unavailable",
            )
            return Outcome(
                kind=OutcomeKind.PROVIDER_UNAVAILABLE,
                reason_code="provider_secret_unavailable",
                message=self.redactor.sanitize_text(str(error)),
            )
        except BudgetExceeded as error:
            reservation.settle(reservation.amount_usd)
            self._audit_attempt(
                run_id,
                work_item_id,
                provider,
                model,
                credential_ref,
                secret_version,
                "provider_budget_blocked",
            )
            return Outcome(
                kind=OutcomeKind.BUDGET_BLOCKED,
                reason_code="provider_budget_blocked",
                message=str(error),
            )
        except Exception as error:
            reservation.settle(estimated_cost_usd)
            failure = classify_provider_exception(error)
            if failure.retryable or failure.fallback_eligible:
                circuit.record_failure()
            self._audit_attempt(
                run_id,
                work_item_id,
                provider,
                model,
                credential_ref,
                secret_version,
                failure.reason_code,
            )
            if failure.kind is ProviderFailureKind.POLICY_REFUSAL:
                kind = OutcomeKind.POLICY_BLOCKED
            elif failure.kind in {
                ProviderFailureKind.INVALID_REQUEST,
                ProviderFailureKind.INVALID_RESPONSE,
            }:
                kind = OutcomeKind.VALIDATION_FAILED
            elif failure.retryable:
                kind = OutcomeKind.RETRYABLE_FAILURE
            elif failure.fallback_eligible:
                kind = OutcomeKind.PROVIDER_UNAVAILABLE
            else:
                kind = OutcomeKind.PERMANENT_FAILURE
            if resolved_value is None:
                safe_message = self.redactor.sanitize_text(str(error))
            else:
                with self.redactor.protect(resolved_value):
                    safe_message = self.redactor.sanitize_text(str(error))
            return Outcome(
                kind=kind,
                reason_code=failure.reason_code,
                message=safe_message,
            )

    def _breaker(
        self,
        provider: ProviderName,
        credential_ref: str,
        model: str,
        policy: CircuitBreakerPolicy,
    ) -> CircuitBreaker:
        key = (provider, credential_ref, model)
        breaker = self._circuits.get(key)
        if breaker is None:
            breaker = CircuitBreaker(
                failure_threshold=policy.failure_threshold,
                recovery_timeout=timedelta(seconds=policy.recovery_timeout_seconds),
            )
            self._circuits[key] = breaker
        return breaker

    def _audit_attempt(
        self,
        run_id: UUID,
        work_item_id: str,
        provider: ProviderName,
        model: str,
        credential_ref: str,
        secret_version: str | None,
        reason_code: str,
        *,
        cost_estimated: bool = False,
    ) -> None:
        if self.audit is None:
            return
        self.audit.append(
            run_id,
            "provider_attempt",
            {
                "work_item_id": work_item_id,
                "provider": provider.value,
                "model": model,
                "credential_ref": credential_ref,
                "secret_version": secret_version,
                "reason_code": reason_code,
                "cost_estimated": cost_estimated,
            },
        )
