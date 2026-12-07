from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Protocol

from durable_agent_kernel.contracts import ProviderName
from durable_agent_kernel.secrets import ResolvedSecret


@dataclass(frozen=True)
class ProviderUsage:
    input_tokens: int
    output_tokens: int
    total_tokens: int
    cost_usd: Decimal | None = None


@dataclass(frozen=True)
class ProviderInvocation:
    structured_response: object | None
    usage: ProviderUsage
    provider: ProviderName
    model: str


class ProviderAdapter(Protocol):
    @property
    def provider(self) -> ProviderName: ...

    def build_model(self, *, model: str, secret: ResolvedSecret) -> Any: ...


def usage_from_agent_response(response: object) -> ProviderUsage:
    if not isinstance(response, dict):
        return ProviderUsage(0, 0, 0, None)
    usage: dict[str, Any] = {}
    explicit = response.get("usage")
    if isinstance(explicit, dict):
        usage = explicit
    messages = response.get("messages")
    if isinstance(messages, list):
        for message in reversed(messages):
            metadata = getattr(message, "usage_metadata", None)
            if isinstance(metadata, dict):
                usage = metadata | usage
                break
    input_tokens = int(usage.get("input_tokens", usage.get("prompt_tokens", 0)) or 0)
    output_tokens = int(usage.get("output_tokens", usage.get("completion_tokens", 0)) or 0)
    total_tokens = int(usage.get("total_tokens", input_tokens + output_tokens) or 0)
    raw_cost = usage.get("cost_usd", usage.get("cost"))
    cost = Decimal(str(raw_cost)) if raw_cost is not None else None
    if min(input_tokens, output_tokens, total_tokens) < 0 or (cost is not None and cost < 0):
        raise ValueError("Provider usage and cost cannot be negative")
    return ProviderUsage(input_tokens, output_tokens, total_tokens, cost)
