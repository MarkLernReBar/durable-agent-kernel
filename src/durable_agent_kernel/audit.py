from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    Column,
    DateTime,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    insert,
    select,
)
from sqlalchemy.engine import Engine

from durable_agent_kernel.redaction import Redactor
from durable_agent_kernel.repositories import AuditEvent

audit_metadata = MetaData()

audit_events = Table(
    "audit_events",
    audit_metadata,
    Column("event_id", String(36), primary_key=True),
    Column("run_id", String(36), nullable=False, index=True),
    Column("sequence", Integer, nullable=False),
    Column("event_type", String(100), nullable=False),
    Column("payload_json", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint("run_id", "sequence"),
)

command_receipts = Table(
    "command_receipts",
    audit_metadata,
    Column("receipt_key", String(500), primary_key=True),
    Column("run_id", String(36), nullable=False),
    Column("command", String(100), nullable=False),
    Column("response_json", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)


class AuditStore:
    def __init__(self, engine: Engine, *, redactor: Redactor | None = None) -> None:
        self.engine = engine
        self.redactor = redactor or Redactor()
        audit_metadata.create_all(engine)

    def append(self, run_id: UUID, event_type: str, payload: dict[str, Any]) -> AuditEvent:
        safe_payload = self.redactor.sanitize(payload)
        assert isinstance(safe_payload, dict)
        with self.engine.begin() as connection:
            latest = connection.execute(
                select(audit_events.c.sequence)
                .where(audit_events.c.run_id == str(run_id))
                .order_by(audit_events.c.sequence.desc())
                .limit(1)
            ).scalar_one_or_none()
            event = AuditEvent(
                event_id=uuid4(),
                run_id=run_id,
                sequence=(latest or 0) + 1,
                event_type=event_type,
                payload=safe_payload,
                created_at=datetime.now(UTC),
            )
            connection.execute(
                insert(audit_events).values(
                    event_id=str(event.event_id),
                    run_id=str(run_id),
                    sequence=event.sequence,
                    event_type=event_type,
                    payload_json=_json(safe_payload),
                    created_at=event.created_at,
                )
            )
        return event

    def list(self, run_id: UUID) -> tuple[AuditEvent, ...]:
        with self.engine.connect() as connection:
            rows = (
                connection.execute(
                    select(audit_events)
                    .where(audit_events.c.run_id == str(run_id))
                    .order_by(audit_events.c.sequence)
                )
                .mappings()
                .all()
            )
        return tuple(
            AuditEvent(
                event_id=UUID(row["event_id"]),
                run_id=UUID(row["run_id"]),
                sequence=row["sequence"],
                event_type=row["event_type"],
                payload=json.loads(row["payload_json"]),
                created_at=row["created_at"].replace(tzinfo=UTC),
            )
            for row in rows
        )

    def receipt(self, run_id: UUID, command: str, key: str) -> dict[str, Any] | None:
        receipt_key = _receipt_key(run_id, command, key)
        with self.engine.connect() as connection:
            value = connection.execute(
                select(command_receipts.c.response_json).where(
                    command_receipts.c.receipt_key == receipt_key
                )
            ).scalar_one_or_none()
        return None if value is None else json.loads(value)

    def store_receipt(self, run_id: UUID, command: str, key: str, response: dict[str, Any]) -> None:
        with self.engine.begin() as connection:
            connection.execute(
                insert(command_receipts).values(
                    receipt_key=_receipt_key(run_id, command, key),
                    run_id=str(run_id),
                    command=command,
                    response_json=_json(response),
                    created_at=datetime.now(UTC),
                )
            )


def _receipt_key(run_id: UUID, command: str, key: str) -> str:
    return f"{run_id}:{command}:{key}"


def _json(value: dict[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
