from __future__ import annotations

import re
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from threading import RLock
from typing import Any

REDACTED = "[REDACTED]"
_SENSITIVE_KEY = re.compile(
    r"(?:authorization|api[-_]?key|token|secret|password|credential|database[-_]?url)", re.I
)
_BEARER = re.compile(r"(?i)(bearer\s+)[^\s,;]+")
_URL_CREDENTIALS = re.compile(r"(?P<scheme>[a-z][a-z0-9+.-]*://)[^/@\s]+@", re.I)


class Redactor:
    def __init__(self) -> None:
        self._values: set[str] = set()
        self._lock = RLock()

    @contextmanager
    def protect(self, *values: str) -> Iterator[None]:
        clean = {value for value in values if value}
        with self._lock:
            self._values.update(clean)
        try:
            yield
        finally:
            with self._lock:
                self._values.difference_update(clean)

    def sanitize(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.sanitize_text(value)
        if isinstance(value, Mapping):
            return {
                str(key): (REDACTED if _is_sensitive_key(str(key)) else self.sanitize(item))
                for key, item in value.items()
            }
        if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
            return [self.sanitize(item) for item in value]
        return value

    def sanitize_text(self, value: str) -> str:
        sanitized = _BEARER.sub(r"\1" + REDACTED, value)
        sanitized = _URL_CREDENTIALS.sub(r"\g<scheme>" + REDACTED + "@", sanitized)
        with self._lock:
            protected = tuple(sorted(self._values, key=len, reverse=True))
        for secret in protected:
            sanitized = sanitized.replace(secret, REDACTED)
        return sanitized


def _is_sensitive_key(key: str) -> bool:
    normalized = key.lower().replace("-", "_")
    if normalized.endswith("_ref") or normalized.endswith("_version"):
        return False
    return _SENSITIVE_KEY.search(key) is not None
