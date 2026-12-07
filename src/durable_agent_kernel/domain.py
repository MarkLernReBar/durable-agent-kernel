from __future__ import annotations

import hashlib
import json
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class ExecutionMode(StrEnum):
    LOCAL = "local"
    MANAGED = "managed"


class RunState(StrEnum):
    DRAFT = "draft"
    AWAITING_APPROVAL = "awaiting_approval"
    APPROVED = "approved"
    INGESTING = "ingesting"
    QUALIFYING = "qualifying"
    ENRICHING = "enriching"
    SCORING = "scoring"
    VALIDATING = "validating"
    COMPILING = "compiling"
    STAGED = "staged"
    PUBLISHED = "published"
    CANCELLED = "cancelled"
    BUDGET_EXHAUSTED = "budget_exhausted"
    POLICY_BLOCKED = "policy_blocked"
    EVIDENCE_BLOCKED = "evidence_blocked"
    FAILED = "failed"


class OutcomeKind(StrEnum):
    SUCCEEDED = "succeeded"
    RETRYABLE_FAILURE = "retryable_failure"
    PROVIDER_UNAVAILABLE = "provider_unavailable"
    POLICY_BLOCKED = "policy_blocked"
    BUDGET_BLOCKED = "budget_blocked"
    EVIDENCE_INSUFFICIENT = "evidence_insufficient"
    VALIDATION_FAILED = "validation_failed"
    PERMANENT_FAILURE = "permanent_failure"


class Outcome(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: OutcomeKind
    value: Any | None = None
    reason_code: str | None = None
    message: str | None = None
    retry_after_seconds: float | None = Field(default=None, ge=0)


def canonical_hash(value: Any) -> str:
    """Return a stable SHA-256 hash for JSON-compatible domain values."""
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    payload = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    ).encode()
    return hashlib.sha256(payload).hexdigest()
