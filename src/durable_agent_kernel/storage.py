from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    Column,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    create_engine,
    delete,
    insert,
    select,
    update,
)
from sqlalchemy.engine import Connection, Engine

from durable_agent_kernel.contracts import RunContract, canonical_contract_hash
from durable_agent_kernel.domain import RunState, canonical_hash
from durable_agent_kernel.repositories import (
    BudgetReservationRecord,
    BudgetReservationRequest,
    Checkpoint,
    ConcurrencyConflict,
    Lease,
    LeaseConflict,
    RunNotFound,
    RunRecord,
    StaleFencingToken,
)
from durable_agent_kernel.resilience import BudgetExceeded, ReservationState

metadata = MetaData()

runs_table = Table(
    "runs",
    metadata,
    Column("run_id", String(36), primary_key=True),
    Column("contract_json", Text, nullable=False),
    Column("contract_hash", String(64), nullable=False),
    Column("state", String(40), nullable=False),
    Column("version", Integer, nullable=False),
    Column("degraded", Integer, nullable=False, server_default="0"),
)

leases_table = Table(
    "leases",
    metadata,
    Column("work_key", String(255), primary_key=True),
    Column("owner", String(255), nullable=False),
    Column("fencing_token", Integer, nullable=False),
    Column("expires_at", Float, nullable=False),
    Column("result_json", Text),
)

checkpoints_table = Table(
    "checkpoints",
    metadata,
    Column("checkpoint_id", String(36), primary_key=True),
    Column("journal_key", String(255), nullable=False, index=True),
    Column("generation", Integer, nullable=False),
    Column("content_hash", String(64), nullable=False),
    Column("payload_json", Text, nullable=False),
    UniqueConstraint("journal_key", "generation"),
)

budget_reservations_table = Table(
    "budget_reservations",
    metadata,
    Column("reservation_id", String(36), primary_key=True),
    Column("run_id", String(255), nullable=False, index=True),
    Column("phase", String(100), nullable=False),
    Column("provider", String(100), nullable=False),
    Column("reserved_cents", Integer, nullable=False),
    Column("actual_cents", Integer),
    Column("status", String(20), nullable=False),
)


class SqliteRepository:
    def __init__(self, path: str | Path) -> None:
        self.engine: Engine = create_engine(
            f"sqlite+pysqlite:///{Path(path)}",
            connect_args={"check_same_thread": False},
        )
        metadata.create_all(self.engine)
        self._migrate_legacy_sqlite()

    def close(self) -> None:
        self.engine.dispose()

    def create_run(self, contract: RunContract) -> RunRecord:
        record = RunRecord(
            run_id=contract.run_id,
            contract=contract,
            contract_hash=canonical_contract_hash(contract),
            state=RunState.DRAFT,
            version=0,
        )
        with self.engine.begin() as connection:
            connection.execute(
                insert(runs_table).values(
                    run_id=str(record.run_id),
                    contract_json=contract.model_dump_json(),
                    contract_hash=record.contract_hash,
                    state=record.state.value,
                    version=record.version,
                    degraded=0,
                )
            )
        return record

    def get_run(self, run_id: UUID) -> RunRecord:
        with self.engine.connect() as connection:
            row = (
                connection.execute(select(runs_table).where(runs_table.c.run_id == str(run_id)))
                .mappings()
                .one_or_none()
            )
        if row is None:
            raise RunNotFound(str(run_id))
        return RunRecord(
            run_id=UUID(row["run_id"]),
            contract=RunContract.model_validate_json(row["contract_json"]),
            contract_hash=row["contract_hash"],
            state=RunState(row["state"]),
            version=row["version"],
            degraded=bool(row["degraded"]),
        )

    def transition_run(
        self,
        run_id: UUID,
        *,
        from_state: RunState,
        to_state: RunState,
        expected_version: int,
    ) -> RunRecord:
        with self.engine.begin() as connection:
            result = connection.execute(
                update(runs_table)
                .where(
                    runs_table.c.run_id == str(run_id),
                    runs_table.c.state == from_state.value,
                    runs_table.c.version == expected_version,
                )
                .values(state=to_state.value, version=expected_version + 1)
            )
            if result.rowcount != 1:
                raise ConcurrencyConflict(
                    f"Run state or version changed; expected {from_state.value} "
                    f"version {expected_version}"
                )
        return self.get_run(run_id)

    def acquire_lease(
        self,
        work_key: str,
        owner: str,
        *,
        ttl_seconds: int,
        now: datetime,
    ) -> Lease:
        now_epoch = now.timestamp()
        expires_epoch = now_epoch + ttl_seconds
        with self._immediate_connection() as connection:
            row = (
                connection.execute(select(leases_table).where(leases_table.c.work_key == work_key))
                .mappings()
                .one_or_none()
            )
            if row is None:
                token = 1
                connection.execute(
                    insert(leases_table).values(
                        work_key=work_key,
                        owner=owner,
                        fencing_token=token,
                        expires_at=expires_epoch,
                    )
                )
            elif row["expires_at"] > now_epoch and row["owner"] != owner:
                raise LeaseConflict(f"Work item {work_key} is leased by {row['owner']}")
            else:
                token = row["fencing_token"] + (1 if row["owner"] != owner else 0)
                if row["expires_at"] <= now_epoch:
                    token = row["fencing_token"] + 1
                connection.execute(
                    update(leases_table)
                    .where(leases_table.c.work_key == work_key)
                    .values(owner=owner, fencing_token=token, expires_at=expires_epoch)
                )
        return Lease(work_key, owner, token, _from_epoch(expires_epoch))

    def heartbeat_lease(
        self,
        work_key: str,
        owner: str,
        fencing_token: int,
        *,
        ttl_seconds: int,
        now: datetime,
    ) -> Lease:
        expires_epoch = now.timestamp() + ttl_seconds
        with self.engine.begin() as connection:
            result = connection.execute(
                update(leases_table)
                .where(
                    leases_table.c.work_key == work_key,
                    leases_table.c.owner == owner,
                    leases_table.c.fencing_token == fencing_token,
                    leases_table.c.expires_at > now.timestamp(),
                )
                .values(expires_at=expires_epoch)
            )
            if result.rowcount != 1:
                raise StaleFencingToken(work_key)
        return Lease(work_key, owner, fencing_token, _from_epoch(expires_epoch))

    def commit_work(
        self, work_key: str, fencing_token: int, result_payload: dict[str, Any]
    ) -> None:
        with self.engine.begin() as connection:
            result = connection.execute(
                update(leases_table)
                .where(
                    leases_table.c.work_key == work_key,
                    leases_table.c.fencing_token == fencing_token,
                )
                .values(result_json=_json(result_payload))
            )
            if result.rowcount != 1:
                raise StaleFencingToken(work_key)

    def put_checkpoint(self, journal_key: str, payload: dict[str, Any]) -> Checkpoint:
        content_hash = canonical_hash(payload)
        with self._immediate_connection() as connection:
            latest = self._latest_checkpoint(connection, journal_key)
            if latest is not None and latest.content_hash == content_hash:
                return latest
            generation = 1 if latest is None else latest.generation + 1
            checkpoint = Checkpoint(
                checkpoint_id=uuid4(),
                journal_key=journal_key,
                generation=generation,
                content_hash=content_hash,
                payload=payload,
            )
            connection.execute(
                insert(checkpoints_table).values(
                    checkpoint_id=str(checkpoint.checkpoint_id),
                    journal_key=journal_key,
                    generation=generation,
                    content_hash=content_hash,
                    payload_json=_json(payload),
                )
            )
        return checkpoint

    def get_latest_checkpoint(self, journal_key: str) -> Checkpoint | None:
        with self.engine.connect() as connection:
            return self._latest_checkpoint(connection, journal_key)

    def delete_run(self, run_id: UUID) -> None:
        with self.engine.begin() as connection:
            connection.execute(delete(runs_table).where(runs_table.c.run_id == str(run_id)))

    def mark_degraded(self, run_id: UUID, reason: dict[str, Any]) -> RunRecord:
        del reason  # reasons are append-only audit data; this flag is the run projection
        with self.engine.begin() as connection:
            result = connection.execute(
                update(runs_table).where(runs_table.c.run_id == str(run_id)).values(degraded=1)
            )
            if result.rowcount != 1:
                raise RunNotFound(str(run_id))
        return self.get_run(run_id)

    def reserve_budget(self, request: BudgetReservationRequest) -> BudgetReservationRecord:
        with self._immediate_connection() as connection:
            rows = (
                connection.execute(
                    select(budget_reservations_table).where(
                        budget_reservations_table.c.run_id == request.run_id
                    )
                )
                .mappings()
                .all()
            )
            total_used = _used_cents(rows)
            if total_used + request.amount_cents > request.total_limit_cents:
                raise BudgetExceeded("total budget would be exceeded")
            phase_used = _used_cents(row for row in rows if row["phase"] == request.phase)
            if (
                request.phase_limit_cents is not None
                and phase_used + request.amount_cents > request.phase_limit_cents
            ):
                raise BudgetExceeded(f"phase budget would be exceeded: {request.phase}")
            provider_used = _used_cents(row for row in rows if row["provider"] == request.provider)
            if (
                request.provider_limit_cents is not None
                and provider_used + request.amount_cents > request.provider_limit_cents
            ):
                raise BudgetExceeded(f"provider budget would be exceeded: {request.provider}")
            connection.execute(
                insert(budget_reservations_table).values(
                    reservation_id=str(request.reservation_id),
                    run_id=request.run_id,
                    phase=request.phase,
                    provider=request.provider,
                    reserved_cents=request.amount_cents,
                    actual_cents=None,
                    status=ReservationState.ACTIVE.value,
                )
            )
        return BudgetReservationRecord(
            request.reservation_id,
            request.run_id,
            request.phase,
            request.provider,
            request.amount_cents,
            None,
            ReservationState.ACTIVE.value,
        )

    def settle_budget(self, reservation_id: UUID, actual_cents: int) -> None:
        with self._immediate_connection() as connection:
            row = (
                connection.execute(
                    select(budget_reservations_table).where(
                        budget_reservations_table.c.reservation_id == str(reservation_id)
                    )
                )
                .mappings()
                .one_or_none()
            )
            if row is None or row["status"] != ReservationState.ACTIVE.value:
                raise BudgetExceeded("reservation is missing or already settled")
            if actual_cents > row["reserved_cents"]:
                raise BudgetExceeded("actual cost exceeds the reservation")
            connection.execute(
                update(budget_reservations_table)
                .where(budget_reservations_table.c.reservation_id == str(reservation_id))
                .values(actual_cents=actual_cents, status=ReservationState.SETTLED.value)
            )

    def budget_usage(self, run_id: str) -> tuple[BudgetReservationRecord, ...]:
        with self.engine.connect() as connection:
            rows = (
                connection.execute(
                    select(budget_reservations_table).where(
                        budget_reservations_table.c.run_id == run_id
                    )
                )
                .mappings()
                .all()
            )
        return tuple(
            BudgetReservationRecord(
                reservation_id=UUID(row["reservation_id"]),
                run_id=row["run_id"],
                phase=row["phase"],
                provider=row["provider"],
                reserved_cents=row["reserved_cents"],
                actual_cents=row["actual_cents"],
                status=row["status"],
            )
            for row in rows
        )

    def _latest_checkpoint(self, connection: Connection, journal_key: str) -> Checkpoint | None:
        row = (
            connection.execute(
                select(checkpoints_table)
                .where(checkpoints_table.c.journal_key == journal_key)
                .order_by(checkpoints_table.c.generation.desc())
                .limit(1)
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        return Checkpoint(
            checkpoint_id=UUID(row["checkpoint_id"]),
            journal_key=row["journal_key"],
            generation=row["generation"],
            content_hash=row["content_hash"],
            payload=json.loads(row["payload_json"]),
        )

    def _immediate_connection(self) -> _ImmediateTransaction:
        return _ImmediateTransaction(self.engine)

    def _migrate_legacy_sqlite(self) -> None:
        with self.engine.begin() as connection:
            columns = {
                row[1] for row in connection.exec_driver_sql("PRAGMA table_info(runs)").fetchall()
            }
            if "degraded" not in columns:
                connection.exec_driver_sql(
                    "ALTER TABLE runs ADD COLUMN degraded INTEGER NOT NULL DEFAULT 0"
                )


class _ImmediateTransaction:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.connection: Connection | None = None

    def __enter__(self) -> Connection:
        self.connection = self.engine.connect()
        self.connection.exec_driver_sql("BEGIN IMMEDIATE")
        return self.connection

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        assert self.connection is not None
        if exc_type is None:
            self.connection.commit()
        else:
            self.connection.rollback()
        self.connection.close()


def _from_epoch(value: float) -> datetime:
    return datetime.fromtimestamp(value, tz=UTC)


def _json(value: dict[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _used_cents(rows: Any) -> int:
    return sum(
        row["reserved_cents"]
        if row["status"] == ReservationState.ACTIVE.value
        else (row["actual_cents"] or 0)
        for row in rows
    )
