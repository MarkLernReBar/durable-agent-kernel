from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class ProviderFailureKind(StrEnum):
    CONFIGURATION = "configuration"
    AUTHENTICATION = "authentication"
    RATE_LIMIT = "rate_limit"
    TIMEOUT = "timeout"
    UNAVAILABLE = "unavailable"
    POLICY_REFUSAL = "policy_refusal"
    INVALID_REQUEST = "invalid_request"
    INVALID_RESPONSE = "invalid_response"


@dataclass(frozen=True)
class ClassifiedProviderFailure:
    kind: ProviderFailureKind
    reason_code: str
    retryable: bool
    fallback_eligible: bool


def classify_provider_exception(error: Exception) -> ClassifiedProviderFailure:
    status = getattr(error, "status_code", None)
    name = type(error).__name__.lower()
    if status == 401 or "authentication" in name:
        return ClassifiedProviderFailure(
            ProviderFailureKind.AUTHENTICATION, "provider_authentication_failed", False, True
        )
    if status == 429 or "ratelimit" in name or "rate_limit" in name:
        return ClassifiedProviderFailure(
            ProviderFailureKind.RATE_LIMIT, "provider_rate_limited", True, True
        )
    if status == 408 or "timeout" in name:
        return ClassifiedProviderFailure(
            ProviderFailureKind.TIMEOUT, "provider_timeout", True, True
        )
    if status in {500, 502, 503, 504} or "unavailable" in name or "connection" in name:
        return ClassifiedProviderFailure(
            ProviderFailureKind.UNAVAILABLE, "provider_unavailable", True, True
        )
    if status == 403 or "permission" in name or "policy" in name:
        return ClassifiedProviderFailure(
            ProviderFailureKind.POLICY_REFUSAL, "provider_policy_refusal", False, False
        )
    if status == 400 or "badrequest" in name or "invalidrequest" in name:
        return ClassifiedProviderFailure(
            ProviderFailureKind.INVALID_REQUEST, "provider_invalid_request", False, False
        )
    return ClassifiedProviderFailure(
        ProviderFailureKind.INVALID_RESPONSE, "provider_invalid_response", False, False
    )
