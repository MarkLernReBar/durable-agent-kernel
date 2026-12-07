from __future__ import annotations

import pytest

from durable_agent_kernel.secrets import (
    EnvironmentSecretBinding,
    EnvironmentSecretResolver,
    SecretResolutionError,
)


def test_environment_resolver_uses_only_approved_reference_mapping() -> None:
    resolver = EnvironmentSecretResolver(
        {
            "client/acme/openai": EnvironmentSecretBinding(
                "ACME_OPENAI_KEY", "ACME_OPENAI_KEY_VERSION"
            )
        },
        environment={
            "ACME_OPENAI_KEY": "sk-secret-must-never-persist",
            "ACME_OPENAI_KEY_VERSION": "v2",
            "attacker-controlled": "wrong",
        },
    )
    secret = resolver.resolve("client/acme/openai")
    assert secret.value.get_secret_value() == "sk-secret-must-never-persist"
    assert secret.version == "v2"
    assert "sk-secret" not in repr(secret)
    with pytest.raises(SecretResolutionError, match="Unapproved"):
        resolver.resolve("attacker-controlled")


def test_missing_secret_names_only_the_safe_reference() -> None:
    resolver = EnvironmentSecretResolver(
        {"safe/ref": EnvironmentSecretBinding("MISSING")}, environment={}
    )
    with pytest.raises(SecretResolutionError, match="safe/ref") as error:
        resolver.resolve("safe/ref")
    assert "MISSING" not in str(error.value)
