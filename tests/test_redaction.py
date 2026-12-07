from __future__ import annotations

from pathlib import Path
from uuid import uuid4

from durable_agent_kernel.audit import AuditStore
from durable_agent_kernel.redaction import REDACTED, Redactor
from durable_agent_kernel.storage import SqliteRepository


def test_recursive_redaction_covers_headers_keys_urls_and_registered_values() -> None:
    secret = "sk-secret-must-never-persist"
    redactor = Redactor()
    with redactor.protect(secret):
        safe = redactor.sanitize(
            {
                "Authorization": f"Bearer {secret}",
                "credential_ref": "client/acme/openai/primary",
                "nested": [f"failure included {secret}"],
                "url": f"postgresql://worker:{secret}@db.example.test/postgres",
            }
        )
    rendered = repr(safe)
    assert secret not in rendered
    assert REDACTED in rendered
    assert safe["credential_ref"] == "client/acme/openai/primary"


def test_audit_store_never_writes_registered_secret(tmp_path: Path) -> None:
    secret = "sk-secret-must-never-persist"
    database = tmp_path / "audit.sqlite3"
    repository = SqliteRepository(database)
    redactor = Redactor()
    audit = AuditStore(repository.engine, redactor=redactor)
    run_id = uuid4()
    with redactor.protect(secret):
        event = audit.append(run_id, "provider_failure", {"message": f"failed: {secret}"})
    repository.close()
    assert secret not in repr(event.payload)
    assert secret.encode() not in database.read_bytes()
