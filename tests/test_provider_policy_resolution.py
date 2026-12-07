from __future__ import annotations

from durable_agent_kernel.contracts import (
    ProviderDefaults,
    ProviderName,
    ProviderOverride,
    TenantProviderConfiguration,
    resolve_provider_policy,
)
from durable_agent_kernel.domain import ExecutionMode


def defaults() -> ProviderDefaults:
    return ProviderDefaults(
        openrouter_credential_ref="platform/openrouter/default",
        openrouter_model="openai/gpt-5-mini",
    )


def test_local_mode_defaults_to_openrouter() -> None:
    policy = resolve_provider_policy(
        mode=ExecutionMode.LOCAL,
        requested=None,
        tenant=TenantProviderConfiguration(),
        defaults=defaults(),
    )
    assert policy.primary is ProviderName.OPENROUTER
    assert policy.credential_ref == "platform/openrouter/default"
    assert not policy.allow_openrouter_fallback


def test_local_mode_approved_override_wins() -> None:
    requested = ProviderOverride(
        provider=ProviderName.OPENAI,
        credential_ref="local/openai/approved",
        model="gpt-5-mini",
    )
    policy = resolve_provider_policy(
        mode=ExecutionMode.LOCAL,
        requested=requested,
        tenant=TenantProviderConfiguration(),
        defaults=defaults(),
    )
    assert policy.primary is ProviderName.OPENAI
    assert policy.primary_model == "gpt-5-mini"


def test_managed_mode_prefers_configured_tenant_provider() -> None:
    policy = resolve_provider_policy(
        mode=ExecutionMode.MANAGED,
        requested=None,
        tenant=TenantProviderConfiguration(
            provider=ProviderName.ANTHROPIC,
            credential_ref="tenant/acme/anthropic/primary",
            model="claude-sonnet-4-5",
        ),
        defaults=defaults(),
    )
    assert policy.primary is ProviderName.ANTHROPIC
    assert policy.allow_openrouter_fallback
    assert policy.fallback_credential_ref == "platform/openrouter/default"


def test_managed_mode_without_tenant_key_uses_openrouter_as_primary_not_fallback() -> None:
    policy = resolve_provider_policy(
        mode=ExecutionMode.MANAGED,
        requested=None,
        tenant=TenantProviderConfiguration(),
        defaults=defaults(),
    )
    assert policy.primary is ProviderName.OPENROUTER
    assert not policy.allow_openrouter_fallback
    assert policy.fallback_model is None
