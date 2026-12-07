from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

from pydantic import SecretStr


class SecretResolutionError(RuntimeError):
    pass


@dataclass(frozen=True, repr=False)
class ResolvedSecret:
    value: SecretStr
    version: str

    def __repr__(self) -> str:
        return f"ResolvedSecret(value=**********, version={self.version!r})"

    __str__ = __repr__


class SecretResolver(Protocol):
    def resolve(self, reference: str) -> ResolvedSecret: ...


@dataclass(frozen=True)
class EnvironmentSecretBinding:
    variable: str
    version_variable: str | None = None


class EnvironmentSecretResolver:
    def __init__(
        self,
        bindings: Mapping[str, EnvironmentSecretBinding],
        *,
        environment: Mapping[str, str] | None = None,
    ) -> None:
        self._bindings = dict(bindings)
        self._environment = environment if environment is not None else os.environ

    def resolve(self, reference: str) -> ResolvedSecret:
        binding = self._bindings.get(reference)
        if binding is None:
            raise SecretResolutionError(f"Unapproved credential reference: {reference}")
        value = self._environment.get(binding.variable)
        if not value:
            raise SecretResolutionError(f"Credential is unavailable for reference: {reference}")
        version = (
            self._environment.get(binding.version_variable, "unversioned")
            if binding.version_variable is not None
            else "unversioned"
        )
        return ResolvedSecret(SecretStr(value), version)
