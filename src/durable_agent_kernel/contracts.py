from __future__ import annotations

from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from durable_agent_kernel.domain import ExecutionMode, canonical_hash


class InputRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    record_id: str = Field(min_length=1)
    position: int = Field(ge=0)
    values: dict[str, Any]


class InputBucket(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str = Field(min_length=1, max_length=100)
    position: int = Field(ge=0)
    records: tuple[InputRecord, ...]

    @model_validator(mode="after")
    def positions_are_unique(self) -> InputBucket:
        positions = [record.position for record in self.records]
        if len(positions) != len(set(positions)):
            raise ValueError("Input record positions must be unique within a bucket")
        return self


class BudgetContract(BaseModel):
    model_config = ConfigDict(frozen=True)

    total_usd: Decimal = Field(gt=0)
    phase_usd: dict[str, Decimal] = Field(default_factory=dict)
    provider_usd: dict[str, Decimal] = Field(default_factory=dict)

    @model_validator(mode="after")
    def child_budgets_do_not_exceed_total(self) -> BudgetContract:
        if any(value <= 0 or value > self.total_usd for value in self.phase_usd.values()):
            raise ValueError("Phase budgets must be positive and no greater than the total budget")
        if any(value <= 0 or value > self.total_usd for value in self.provider_usd.values()):
            raise ValueError(
                "Provider budgets must be positive and no greater than the total budget"
            )
        return self


class RetryPolicy(BaseModel):
    model_config = ConfigDict(frozen=True)

    max_attempts: int = Field(ge=1, le=10)
    base_delay_seconds: float = Field(ge=0, le=300)
    max_delay_seconds: float = Field(ge=0, le=3600)
    fallback_provider: str | None = None

    @model_validator(mode="after")
    def delay_bounds_are_ordered(self) -> RetryPolicy:
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValueError("Maximum delay must be at least the base delay")
        return self


class ArtifactBundleDelivery(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: Literal["bundle"] = "bundle"
    artifact_schema_version: str = Field(min_length=1)
    template_version: str = Field(min_length=1)
    release_label: str = Field(pattern=r"^[A-Z][a-z]+ \d{4}$")
    sections: tuple[str, ...] = ()


class DestinationDelivery(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: Literal["destination"] = "destination"
    destination: str = Field(min_length=1)


DeliveryContract = Annotated[
    ArtifactBundleDelivery | DestinationDelivery,
    Field(discriminator="kind"),
]


class ProviderName(StrEnum):
    OPENROUTER = "openrouter"
    ANTHROPIC = "anthropic"
    OPENAI = "openai"


class LocalSqliteProfile(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: Literal["local_sqlite"] = "local_sqlite"
    database_alias: str = Field(pattern=r"^[a-z0-9][a-z0-9_-]{1,63}$")


class RemotePostgresProfile(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: Literal["remote_postgres"] = "remote_postgres"
    project_alias: str = Field(pattern=r"^[a-z0-9][a-z0-9_-]{1,63}$")
    cluster_ref: str = Field(pattern=r"^[a-z0-9]{20}$")
    database_credential_ref: str = Field(min_length=3, max_length=255)
    schema_version: int = Field(ge=1)


PersistenceProfile = Annotated[
    LocalSqliteProfile | RemotePostgresProfile,
    Field(discriminator="kind"),
]


class CircuitBreakerPolicy(BaseModel):
    model_config = ConfigDict(frozen=True)

    failure_threshold: int = Field(default=3, ge=1, le=20)
    recovery_timeout_seconds: int = Field(default=60, ge=1, le=3600)


class ProviderPolicy(BaseModel):
    model_config = ConfigDict(frozen=True)

    primary: ProviderName
    credential_ref: str = Field(min_length=3, max_length=255)
    allowed_models: tuple[str, ...] = Field(min_length=1)
    primary_model: str = Field(min_length=1)
    allow_openrouter_fallback: bool = False
    fallback_credential_ref: str | None = Field(default=None, min_length=3, max_length=255)
    fallback_model: str | None = Field(default=None, min_length=1)
    require_primary_recovery: bool = False
    circuit_breaker: CircuitBreakerPolicy = Field(default_factory=CircuitBreakerPolicy)

    @model_validator(mode="after")
    def validate_models_and_fallback(self) -> ProviderPolicy:
        if self.primary_model not in self.allowed_models:
            raise ValueError("primary model must be in allowed_models")
        if self.allow_openrouter_fallback:
            if self.primary is ProviderName.OPENROUTER:
                raise ValueError("OpenRouter primary cannot fall back to itself")
            if self.fallback_credential_ref is None or self.fallback_model is None:
                raise ValueError("OpenRouter fallback requires credential and model references")
        elif self.fallback_credential_ref is not None or self.fallback_model is not None:
            raise ValueError("Fallback fields require allow_openrouter_fallback")
        return self


class ProviderOverride(BaseModel):
    model_config = ConfigDict(frozen=True)

    provider: ProviderName
    credential_ref: str = Field(min_length=3, max_length=255)
    model: str = Field(min_length=1)


class TenantProviderConfiguration(BaseModel):
    model_config = ConfigDict(frozen=True)

    provider: Literal[ProviderName.ANTHROPIC, ProviderName.OPENAI] | None = None
    credential_ref: str | None = Field(default=None, min_length=3, max_length=255)
    model: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def configuration_is_complete(self) -> TenantProviderConfiguration:
        configured = (self.provider, self.credential_ref, self.model)
        if any(value is not None for value in configured) and not all(
            value is not None for value in configured
        ):
            raise ValueError("Tenant provider configuration must be complete")
        return self


class ProviderDefaults(BaseModel):
    model_config = ConfigDict(frozen=True)

    openrouter_credential_ref: str = Field(min_length=3, max_length=255)
    openrouter_model: str = Field(min_length=1)


def resolve_provider_policy(
    *,
    mode: ExecutionMode,
    requested: ProviderOverride | None,
    tenant: TenantProviderConfiguration,
    defaults: ProviderDefaults,
) -> ProviderPolicy:
    if mode is ExecutionMode.LOCAL and requested is not None:
        return ProviderPolicy(
            primary=requested.provider,
            credential_ref=requested.credential_ref,
            allowed_models=(requested.model,),
            primary_model=requested.model,
        )
    if mode is ExecutionMode.MANAGED and tenant.provider is not None:
        assert tenant.credential_ref is not None
        assert tenant.model is not None
        return ProviderPolicy(
            primary=tenant.provider,
            credential_ref=tenant.credential_ref,
            allowed_models=(tenant.model,),
            primary_model=tenant.model,
            allow_openrouter_fallback=True,
            fallback_credential_ref=defaults.openrouter_credential_ref,
            fallback_model=defaults.openrouter_model,
        )
    return ProviderPolicy(
        primary=ProviderName.OPENROUTER,
        credential_ref=defaults.openrouter_credential_ref,
        allowed_models=(defaults.openrouter_model,),
        primary_model=defaults.openrouter_model,
    )


class RunContract(BaseModel):
    model_config = ConfigDict(frozen=True)

    run_id: UUID
    tenant_id: str = Field(min_length=1)
    workspace_id: str = Field(min_length=1)
    mode: ExecutionMode
    persistence: PersistenceProfile
    provider_policy: ProviderPolicy
    buckets: tuple[InputBucket, ...]
    budgets: BudgetContract
    retry_policy: RetryPolicy
    delivery: DeliveryContract

    @model_validator(mode="after")
    def validate_mode_delivery_and_persistence(self) -> RunContract:
        if self.mode is ExecutionMode.LOCAL and not isinstance(
            self.delivery, ArtifactBundleDelivery
        ):
            raise ValueError("Local mode requires artifact bundle delivery")
        if self.mode is ExecutionMode.MANAGED and not isinstance(
            self.delivery, DestinationDelivery
        ):
            raise ValueError("Managed mode requires destination delivery")
        if self.mode is ExecutionMode.LOCAL and not isinstance(
            self.persistence, LocalSqliteProfile
        ):
            raise ValueError("Local mode requires local SQLite persistence")
        if self.mode is ExecutionMode.MANAGED and not isinstance(
            self.persistence, RemotePostgresProfile
        ):
            raise ValueError("Managed mode requires remote Postgres persistence")
        if self.provider_policy.allow_openrouter_fallback:
            if self.retry_policy.fallback_provider != ProviderName.OPENROUTER.value:
                raise ValueError("OpenRouter fallback policy requires retry fallback_provider")
        elif self.retry_policy.fallback_provider is not None:
            raise ValueError("Retry fallback_provider requires approved provider fallback")
        positions = [bucket.position for bucket in self.buckets]
        if len(positions) != len(set(positions)):
            raise ValueError("Input bucket positions must be unique")
        return self


def canonical_contract_hash(contract: RunContract) -> str:
    return canonical_hash(contract)
