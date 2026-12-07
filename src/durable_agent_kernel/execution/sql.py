from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, TypeVar
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from pydantic import BaseModel
from sqlalchemy import (
    Column,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    create_engine,
    delete,
    func,
    insert,
    or_,
    select,
    update,
)
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import IntegrityError

from durable_agent_kernel.domain import OutcomeKind, canonical_hash
from durable_agent_kernel.execution.models import (
    AttemptState,
    DeliveryCandidateManifest,
    LaneControllerState,
    LaneMode,
    PhaseContract,
    PhaseGateReport,
    PublicationIntent,
    PublicationState,
    RunRevision,
    RuntimeCounts,
    WorkAttempt,
    WorkCounts,
    WorkItem,
    WorkItemState,
    WorkResult,
)
from durable_agent_kernel.execution.repository import (
    AttemptCommit,
    AttemptSpec,
    ClaimedWork,
    LaneStateConflict,
    RecordNotFound,
    RevisionConflict,
    StaleAttemptCommit,
    WorkClaimConflict,
    WorkMaterializationConflict,
)
from durable_agent_kernel.resilience import BudgetExceeded, ReservationState

metadata = MetaData()

revisions = Table(
    "rhx_execution_revisions",
    metadata,
    Column("revision_id", String(36), primary_key=True),
    Column("run_id", String(36), nullable=False, index=True),
    Column("revision_hash", String(64), nullable=False, unique=True),
    Column("payload_json", Text, nullable=False),
)
work_items = Table(
    "rhx_execution_work",
    metadata,
    Column("work_key", String(64), primary_key=True),
    Column("revision_id", String(36), nullable=False),
    Column("phase", String(100), nullable=False),
    Column("state", String(40), nullable=False),
    Column("fencing_token", Integer, nullable=False),
    Column("next_attempt_at", String(40)),
    Column("lease_expires_at", String(40)),
    Column("payload_json", Text, nullable=False),
)
Index(
    "ix_rhx_execution_work_claim",
    work_items.c.revision_id,
    work_items.c.phase,
    work_items.c.state,
)
attempts = Table(
    "rhx_execution_attempts",
    metadata,
    Column("attempt_id", String(36), primary_key=True),
    Column("work_key", String(64), nullable=False, index=True),
    Column("revision_id", String(36), nullable=False),
    Column("phase", String(100), nullable=False),
    Column("fencing_token", Integer, nullable=False),
    Column("reservation_id", String(36), nullable=False, unique=True),
    Column("state", String(40), nullable=False),
    Column("commit_hash", String(64)),
    Column("payload_json", Text, nullable=False),
)
Index("ix_rhx_execution_attempt_revision_phase", attempts.c.revision_id, attempts.c.phase)
results = Table(
    "rhx_execution_results",
    metadata,
    Column("result_id", String(36), primary_key=True),
    Column("work_key", String(64), nullable=False),
    Column("revision_id", String(36), nullable=False),
    Column("attempt_id", String(36), nullable=False, unique=True),
    Column("payload_json", Text, nullable=False),
    UniqueConstraint("work_key", name="uq_rhx_result_work_key"),
)
budget_reservations = Table(
    "rhx_execution_budget_reservations",
    metadata,
    Column("reservation_id", String(36), primary_key=True),
    Column("revision_id", String(36), nullable=False),
    Column("phase", String(100), nullable=False),
    Column("provider", String(100), nullable=False),
    Column("reserved_cents", Integer, nullable=False),
    Column("actual_cents", Integer),
    Column("status", String(20), nullable=False),
)
budget_ledgers = Table(
    "rhx_execution_budget_ledgers",
    metadata,
    Column("revision_id", String(36), primary_key=True),
    Column("lock_version", Integer, nullable=False),
)
phase_contracts = Table(
    "rhx_execution_phase_contracts",
    metadata,
    Column("contract_id", String(36), primary_key=True),
    Column("revision_id", String(36), nullable=False),
    Column("phase", String(100), nullable=False),
    Column("payload_json", Text, nullable=False),
    UniqueConstraint("revision_id", "phase", name="uq_rhx_contract_revision_phase"),
)
gate_reports = Table(
    "rhx_execution_gate_reports",
    metadata,
    Column("report_id", String(36), primary_key=True),
    Column("revision_id", String(36), nullable=False),
    Column("phase", String(100), nullable=False),
    Column("ordinal", Integer, nullable=False),
    Column("created_at", String(40), nullable=False),
    Column("payload_json", Text, nullable=False),
)
lane_states = Table(
    "rhx_execution_lane_states",
    metadata,
    Column("revision_id", String(36), primary_key=True),
    Column("phase", String(100), primary_key=True),
    Column("version", Integer, nullable=False),
    Column("payload_json", Text, nullable=False),
)
candidates = Table(
    "rhx_execution_candidates",
    metadata,
    Column("candidate_id", String(36), primary_key=True),
    Column("revision_id", String(36), nullable=False),
    Column("created_at", String(40), nullable=False),
    Column("payload_json", Text, nullable=False),
)
publication_intents = Table(
    "rhx_execution_publication_intents",
    metadata,
    Column("intent_id", String(36), primary_key=True),
    Column("revision_id", String(36), nullable=False),
    Column("candidate_id", String(36), nullable=False),
    Column("idempotency_key_hash", String(64), nullable=False, unique=True),
    Column("state", String(40), nullable=False),
    Column("writer_id", String(100)),
    Column("fencing_token", Integer, nullable=False),
    Column("lease_expires_at", String(40)),
    Column("payload_json", Text, nullable=False),
)

ALL_TABLES = (
    publication_intents,
    candidates,
    lane_states,
    gate_reports,
    phase_contracts,
    budget_reservations,
    budget_ledgers,
    results,
    attempts,
    work_items,
    revisions,
)


class SqlExecutionRepository:
    def __init__(
        self,
        engine: Engine,
        *,
        transaction_hook: Callable[[str], None] | None = None,
        initialize_schema: bool | None = None,
        schema_name: str = "durable_agent_kernel",
    ) -> None:
        is_postgres = engine.dialect.name == "postgresql"
        self.engine = (
            engine.execution_options(schema_translate_map={None: schema_name})
            if is_postgres
            else engine
        )
        self.transaction_hook = transaction_hook or (lambda _stage: None)
        should_initialize = not is_postgres if initialize_schema is None else initialize_schema
        if should_initialize:
            metadata.create_all(self.engine)
        else:
            with self.engine.connect() as connection:
                connection.execute(select(revisions.c.revision_id).limit(0))

    @classmethod
    def sqlite(
        cls,
        path: str | Path,
        *,
        transaction_hook: Callable[[str], None] | None = None,
    ) -> SqlExecutionRepository:
        engine = create_engine(
            f"sqlite+pysqlite:///{Path(path)}",
            connect_args={"check_same_thread": False},
        )
        return cls(engine, transaction_hook=transaction_hook)

    @classmethod
    def postgres(
        cls, dsn: str, *, schema_name: str = "durable_agent_kernel"
    ) -> SqlExecutionRepository:
        return cls(
            create_engine(dsn, pool_pre_ping=True),
            initialize_schema=False,
            schema_name=schema_name,
        )

    def close(self) -> None:
        self.engine.dispose()

    def clear_for_tests(self) -> None:
        with self.engine.begin() as connection:
            for table in ALL_TABLES:
                connection.execute(delete(table))

    def create_revision(self, revision: RunRevision) -> RunRevision:
        revision_id = str(revision.revision_id)
        with self._transaction() as connection:
            existing = connection.execute(
                select(revisions.c.payload_json).where(revisions.c.revision_id == revision_id)
            ).scalar_one_or_none()
            if existing is not None:
                stored = RunRevision.model_validate_json(existing)
                if stored != revision:
                    raise RevisionConflict(f"revision {revision_id} is immutable")
                return stored
            conflicting = connection.execute(
                select(revisions.c.revision_id).where(
                    revisions.c.revision_hash == revision.revision_hash
                )
            ).scalar_one_or_none()
            if conflicting is not None:
                raise RevisionConflict("revision hash already belongs to another revision")
            connection.execute(
                insert(revisions).values(
                    revision_id=revision_id,
                    run_id=str(revision.run_id),
                    revision_hash=revision.revision_hash,
                    payload_json=_dump(revision),
                )
            )
            connection.execute(
                insert(budget_ledgers).values(revision_id=revision_id, lock_version=0)
            )
        return revision

    def get_revision(self, revision_id: UUID) -> RunRevision:
        with self.engine.connect() as connection:
            payload = connection.execute(
                select(revisions.c.payload_json).where(revisions.c.revision_id == str(revision_id))
            ).scalar_one_or_none()
        if payload is None:
            raise RecordNotFound(f"revision {revision_id}")
        return RunRevision.model_validate_json(payload)

    def materialize_work(self, items: tuple[WorkItem, ...]) -> tuple[WorkItem, ...]:
        with self._transaction() as connection:
            for item in items:
                if (
                    connection.execute(
                        select(revisions.c.revision_id).where(
                            revisions.c.revision_id == str(item.revision_id)
                        )
                    ).scalar_one_or_none()
                    is None
                ):
                    raise RecordNotFound(f"revision {item.revision_id}")
                existing = connection.execute(
                    select(work_items.c.payload_json).where(work_items.c.work_key == item.work_key)
                ).scalar_one_or_none()
                if existing is not None:
                    if WorkItem.model_validate_json(existing) != item:
                        raise WorkMaterializationConflict(item.work_key)
                    continue
                connection.execute(insert(work_items).values(**_work_values(item)))
        return items

    def claim_next(
        self,
        revision_id: UUID,
        *,
        phase: str,
        owner: str,
        now: datetime,
        lease_seconds: int,
        attempt_spec: AttemptSpec,
    ) -> ClaimedWork | None:
        claims = self.claim_available(
            revision_id,
            phase=phase,
            owner=owner,
            now=now,
            lease_seconds=lease_seconds,
            limit=1,
            attempt_spec=attempt_spec,
        )
        return claims[0] if claims else None

    def claim_available(
        self,
        revision_id: UUID,
        *,
        phase: str,
        owner: str,
        now: datetime,
        lease_seconds: int,
        limit: int,
        attempt_spec: AttemptSpec,
    ) -> tuple[ClaimedWork, ...]:
        if limit < 0 or lease_seconds <= 0:
            raise ValueError("limit must be non-negative and lease_seconds must be positive")
        if limit == 0:
            return ()
        with self._transaction() as connection:
            query = (
                select(work_items)
                .where(
                    work_items.c.revision_id == str(revision_id),
                    work_items.c.phase == phase,
                    work_items.c.state.in_(
                        [WorkItemState.PENDING.value, WorkItemState.RETRY_WAIT.value]
                    ),
                    or_(
                        work_items.c.next_attempt_at.is_(None),
                        work_items.c.next_attempt_at <= now.isoformat(),
                    ),
                )
                .order_by(work_items.c.work_key)
                .limit(limit)
            )
            if self.engine.dialect.name == "postgresql":
                query = query.with_for_update(skip_locked=True)
            rows = connection.execute(query).mappings().all()
            claims: list[ClaimedWork] = []
            for row in rows:
                item = WorkItem.model_validate_json(row["payload_json"])
                claims.append(
                    self._claim_item(connection, item, owner, now, lease_seconds, attempt_spec)
                )
            return tuple(claims)

    def claim_work(
        self,
        work_key: str,
        *,
        owner: str,
        now: datetime,
        lease_seconds: int,
        attempt_spec: AttemptSpec,
    ) -> ClaimedWork:
        with self._transaction() as connection:
            query = select(work_items).where(work_items.c.work_key == work_key)
            if self.engine.dialect.name == "postgresql":
                query = query.with_for_update()
            row = connection.execute(query).mappings().one_or_none()
            if row is None:
                raise RecordNotFound(work_key)
            item = WorkItem.model_validate_json(row["payload_json"])
            if item.state not in {WorkItemState.PENDING, WorkItemState.RETRY_WAIT}:
                raise WorkClaimConflict(f"work {work_key} is {item.state.value}")
            if item.next_attempt_at is not None and item.next_attempt_at > now:
                raise WorkClaimConflict(f"work {work_key} is not due")
            return self._claim_item(connection, item, owner, now, lease_seconds, attempt_spec)

    def _claim_item(
        self,
        connection: Connection,
        item: WorkItem,
        owner: str,
        now: datetime,
        lease_seconds: int,
        spec: AttemptSpec,
    ) -> ClaimedWork:
        self._reserve_budget(connection, item, spec)
        reservation_id = uuid4()
        # Reservation identity is created with the attempt so neither can be orphaned.
        connection.execute(
            insert(budget_reservations).values(
                reservation_id=str(reservation_id),
                revision_id=str(item.revision_id),
                phase=item.phase,
                provider=spec.provider,
                reserved_cents=spec.estimated_max_cost_cents,
                actual_cents=None,
                status=ReservationState.ACTIVE.value,
            )
        )
        fencing_token = item.fencing_token + 1
        lease_expires_at = now + timedelta(seconds=lease_seconds)
        claimed_item = item.model_copy(
            update={
                "state": WorkItemState.LEASED,
                "attempt_count": item.attempt_count + 1,
                "lease_owner": owner,
                "fencing_token": fencing_token,
                "lease_expires_at": lease_expires_at,
                "next_attempt_at": None,
                "terminal_reason": None,
                "updated_at": now,
            }
        )
        attempt = WorkAttempt(
            attempt_id=uuid4(),
            work_key=item.work_key,
            revision_id=item.revision_id,
            fencing_token=fencing_token,
            operator_name=spec.operator_name,
            operator_version=spec.operator_version,
            prompt_version=spec.prompt_version,
            input_schema_version=spec.input_schema_version,
            output_schema_version=spec.output_schema_version,
            provider=spec.provider,
            model=spec.model,
            reservation_id=reservation_id,
            max_attempts=spec.max_attempts,
            state=AttemptState.ACTIVE,
            started_at=now,
            deadline_at=now + timedelta(seconds=spec.timeout_seconds),
            input_hash=canonical_hash(
                {"input_spec_hash": spec.input_hash, "work_key": item.work_key}
            ),
        )
        claimed = connection.execute(
            update(work_items)
            .where(
                work_items.c.work_key == item.work_key,
                work_items.c.state == item.state.value,
            )
            .values(**_work_values(claimed_item))
        )
        if claimed.rowcount != 1:
            raise WorkClaimConflict(f"work {item.work_key} changed during claim")
        connection.execute(
            insert(attempts).values(
                attempt_id=str(attempt.attempt_id),
                work_key=item.work_key,
                revision_id=str(item.revision_id),
                phase=item.phase,
                fencing_token=fencing_token,
                reservation_id=str(reservation_id),
                state=attempt.state.value,
                commit_hash=None,
                payload_json=_dump(attempt),
            )
        )
        return ClaimedWork(claimed_item, attempt)

    def _reserve_budget(self, connection: Connection, item: WorkItem, spec: AttemptSpec) -> None:
        # One revision-scoped row is the shared serialization point for every
        # total, phase, and provider reservation. Locking individual work rows
        # is insufficient because concurrent workers can claim different work.
        locked = connection.execute(
            update(budget_ledgers)
            .where(budget_ledgers.c.revision_id == str(item.revision_id))
            .values(lock_version=budget_ledgers.c.lock_version + 1)
        )
        if locked.rowcount != 1:
            raise RecordNotFound(f"budget ledger {item.revision_id}")
        rows = (
            connection.execute(
                select(budget_reservations).where(
                    budget_reservations.c.revision_id == str(item.revision_id),
                    budget_reservations.c.status != ReservationState.RELEASED.value,
                )
            )
            .mappings()
            .all()
        )
        amount = spec.estimated_max_cost_cents
        if amount < 0:
            raise ValueError("estimated cost cannot be negative")
        if _used(rows) + amount > spec.total_limit_cents:
            raise BudgetExceeded("total budget would be exceeded")
        if spec.phase_limit_cents is not None:
            phase_used = _used(row for row in rows if row["phase"] == item.phase)
            if phase_used + amount > spec.phase_limit_cents:
                raise BudgetExceeded("phase budget would be exceeded")
        if spec.provider_limit_cents is not None:
            provider_used = _used(row for row in rows if row["provider"] == spec.provider)
            if provider_used + amount > spec.provider_limit_cents:
                raise BudgetExceeded("provider budget would be exceeded")

    def heartbeat(
        self,
        work_key: str,
        owner: str,
        fencing_token: int,
        *,
        now: datetime,
        lease_seconds: int,
    ) -> WorkItem:
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        with self._transaction() as connection:
            item = self._work_for_update(connection, work_key)
            if (
                item.state is not WorkItemState.LEASED
                or item.lease_owner != owner
                or item.fencing_token != fencing_token
                or item.lease_expires_at is None
                or item.lease_expires_at <= now
            ):
                raise StaleAttemptCommit(work_key)
            renewed = item.model_copy(
                update={
                    "lease_expires_at": now + timedelta(seconds=lease_seconds),
                    "updated_at": now,
                }
            )
            connection.execute(
                update(work_items)
                .where(work_items.c.work_key == work_key)
                .values(**_work_values(renewed))
            )
            return renewed

    def commit_attempt(self, commit: AttemptCommit, *, now: datetime) -> WorkItem:
        if commit.actual_cost_cents < 0:
            raise ValueError("actual cost cannot be negative")
        commit_hash = canonical_hash(asdict(commit))
        with self._transaction() as connection:
            attempt_row = (
                connection.execute(
                    select(attempts).where(attempts.c.attempt_id == str(commit.attempt_id))
                )
                .mappings()
                .one_or_none()
            )
            if attempt_row is None:
                raise StaleAttemptCommit("attempt does not exist")
            item = self._work_for_update(connection, commit.work_key)
            if attempt_row["state"] != AttemptState.ACTIVE.value:
                if attempt_row["commit_hash"] == commit_hash:
                    return item
                raise StaleAttemptCommit("attempt already completed with different outcome")
            attempt = WorkAttempt.model_validate_json(attempt_row["payload_json"])
            if (
                attempt.work_key != commit.work_key
                or attempt.fencing_token != commit.fencing_token
                or item.state is not WorkItemState.LEASED
                or item.fencing_token != commit.fencing_token
                or item.result_id is not None
            ):
                raise StaleAttemptCommit(commit.work_key)
            if item.lease_expires_at is None or item.lease_expires_at <= now:
                raise StaleAttemptCommit(f"lease expired for {commit.work_key}")
            reservation = (
                connection.execute(
                    select(budget_reservations).where(
                        budget_reservations.c.reservation_id == str(attempt.reservation_id)
                    )
                )
                .mappings()
                .one()
            )
            if reservation["status"] != ReservationState.ACTIVE.value:
                raise StaleAttemptCommit("budget reservation is no longer active")
            # The reservation prevents starting work above the approved budget.
            # Once a provider has incurred a higher charge, the ledger must
            # record the real amount rather than erasing spend that already happened.

            result_id: UUID | None = None
            output_hash: str | None = None
            evidence_hash: str | None = None
            if commit.outcome_kind is OutcomeKind.SUCCEEDED:
                if commit.result_payload is None or commit.evidence_payload is None:
                    raise ValueError("successful commit requires result and evidence payloads")
                result_id = uuid5(NAMESPACE_URL, f"dak-result:{attempt.attempt_id}")
                result = WorkResult(
                    result_id=result_id,
                    work_key=commit.work_key,
                    revision_id=attempt.revision_id,
                    attempt_id=attempt.attempt_id,
                    payload=commit.result_payload,
                    evidence=commit.evidence_payload,
                    created_at=now,
                )
                connection.execute(
                    insert(results).values(
                        result_id=str(result_id),
                        work_key=commit.work_key,
                        revision_id=str(attempt.revision_id),
                        attempt_id=str(attempt.attempt_id),
                        payload_json=_dump(result),
                    )
                )
                output_hash = result.payload_hash
                evidence_hash = result.evidence_hash
                self.transaction_hook("after_result_insert")

            attempt_state, work_state = _states_for(commit.outcome_kind)
            completed_attempt = attempt.model_copy(
                update={
                    "state": attempt_state,
                    "completed_at": now,
                    "outcome_kind": commit.outcome_kind,
                    "reason_code": commit.reason_code,
                    "output_hash": output_hash,
                    "evidence_hash": evidence_hash,
                    "actual_cost_cents": commit.actual_cost_cents,
                    "next_attempt_at": commit.next_attempt_at,
                }
            )
            completed_item = item.model_copy(
                update={
                    "state": work_state,
                    "lease_owner": None,
                    "lease_expires_at": None,
                    "next_attempt_at": commit.next_attempt_at,
                    "terminal_reason": commit.reason_code,
                    "result_id": result_id,
                    "updated_at": now,
                }
            )
            connection.execute(
                update(attempts)
                .where(attempts.c.attempt_id == str(attempt.attempt_id))
                .values(
                    state=attempt_state.value,
                    commit_hash=commit_hash,
                    payload_json=_dump(completed_attempt),
                )
            )
            connection.execute(
                update(budget_reservations)
                .where(budget_reservations.c.reservation_id == str(attempt.reservation_id))
                .values(
                    actual_cents=commit.actual_cost_cents,
                    status=ReservationState.SETTLED.value,
                )
            )
            connection.execute(
                update(work_items)
                .where(work_items.c.work_key == commit.work_key)
                .values(**_work_values(completed_item))
            )
            self.transaction_hook("before_commit")
            return completed_item

    def recover_expired(self, revision_id: UUID, *, now: datetime) -> tuple[str, ...]:
        recovered: list[str] = []
        with self._transaction() as connection:
            query = select(work_items).where(
                work_items.c.revision_id == str(revision_id),
                work_items.c.state == WorkItemState.LEASED.value,
                work_items.c.lease_expires_at <= now.isoformat(),
            )
            if self.engine.dialect.name == "postgresql":
                query = query.with_for_update(skip_locked=True)
            rows = connection.execute(query).mappings().all()
            for row in rows:
                item = WorkItem.model_validate_json(row["payload_json"])
                if (
                    item.state is not WorkItemState.LEASED
                    or item.lease_expires_at is None
                    or item.lease_expires_at > now
                ):
                    continue
                attempt_row = (
                    connection.execute(
                        select(attempts)
                        .where(
                            attempts.c.work_key == item.work_key,
                            attempts.c.fencing_token == item.fencing_token,
                            attempts.c.state == AttemptState.ACTIVE.value,
                        )
                        .with_for_update()
                    )
                    .mappings()
                    .one_or_none()
                )
                if attempt_row is None:
                    # The work row and active attempt are one atomic claim. If
                    # they disagree, do not guess and overwrite newer state.
                    continue
                attempt = WorkAttempt.model_validate_json(attempt_row["payload_json"])
                exhausted = item.attempt_count >= attempt.max_attempts
                attempt_state = (
                    AttemptState.PERMANENT_FAILED if exhausted else AttemptState.RETRYABLE_FAILED
                )
                outcome = (
                    OutcomeKind.PERMANENT_FAILURE if exhausted else OutcomeKind.RETRYABLE_FAILURE
                )
                reason = (
                    "retry_exhausted:worker_lease_expired" if exhausted else "worker_lease_expired"
                )
                retriable = item.model_copy(
                    update={
                        "state": (
                            WorkItemState.PERMANENT_FAILED
                            if exhausted
                            else WorkItemState.RETRY_WAIT
                        ),
                        "lease_owner": None,
                        "lease_expires_at": None,
                        "next_attempt_at": None if exhausted else now,
                        "terminal_reason": (
                            "retry_exhausted:worker_lease_expired"
                            if exhausted
                            else "worker_lease_expired"
                        ),
                        "updated_at": now,
                    }
                )
                recovered_update = connection.execute(
                    update(work_items)
                    .where(
                        work_items.c.work_key == item.work_key,
                        work_items.c.state == WorkItemState.LEASED.value,
                        work_items.c.fencing_token == item.fencing_token,
                        work_items.c.lease_expires_at <= now.isoformat(),
                    )
                    .values(**_work_values(retriable))
                )
                if recovered_update.rowcount != 1:
                    continue

                reservation = (
                    connection.execute(
                        select(budget_reservations).where(
                            budget_reservations.c.reservation_id == str(attempt.reservation_id)
                        )
                    )
                    .mappings()
                    .one()
                )
                # A worker can die after the provider charges but before commit.
                # Without a provider receipt, settle conservatively at the ceiling.
                incurred_cost = int(reservation["reserved_cents"])
                failed = attempt.model_copy(
                    update={
                        "state": attempt_state,
                        "completed_at": now,
                        "outcome_kind": outcome,
                        "reason_code": reason,
                        "actual_cost_cents": incurred_cost,
                        "next_attempt_at": None if exhausted else now,
                    }
                )
                attempt_updated = connection.execute(
                    update(attempts)
                    .where(
                        attempts.c.attempt_id == str(attempt.attempt_id),
                        attempts.c.state == AttemptState.ACTIVE.value,
                        attempts.c.fencing_token == item.fencing_token,
                    )
                    .values(state=failed.state.value, payload_json=_dump(failed))
                )
                if attempt_updated.rowcount != 1:
                    raise WorkClaimConflict(
                        f"attempt {attempt.attempt_id} changed during lease recovery"
                    )
                connection.execute(
                    update(budget_reservations)
                    .where(budget_reservations.c.reservation_id == str(attempt.reservation_id))
                    .values(
                        actual_cents=incurred_cost,
                        status=ReservationState.SETTLED.value,
                    )
                )
                recovered.append(item.work_key)
        return tuple(sorted(recovered))

    def list_work(self, revision_id: UUID, *, phase: str | None = None) -> tuple[WorkItem, ...]:
        query = select(work_items.c.payload_json).where(
            work_items.c.revision_id == str(revision_id)
        )
        if phase is not None:
            query = query.where(work_items.c.phase == phase)
        query = query.order_by(work_items.c.work_key)
        with self.engine.connect() as connection:
            rows = connection.execute(query).scalars().all()
        return tuple(WorkItem.model_validate_json(row) for row in rows)

    def list_attempts(
        self, revision_id: UUID, *, phase: str | None = None
    ) -> tuple[WorkAttempt, ...]:
        query = select(attempts.c.payload_json).where(attempts.c.revision_id == str(revision_id))
        if phase is not None:
            query = query.where(attempts.c.phase == phase)
        query = query.order_by(attempts.c.attempt_id)
        with self.engine.connect() as connection:
            rows = connection.execute(query).scalars().all()
        return tuple(WorkAttempt.model_validate_json(row) for row in rows)

    def get_result(self, result_id: UUID) -> WorkResult:
        with self.engine.connect() as connection:
            payload = connection.execute(
                select(results.c.payload_json).where(results.c.result_id == str(result_id))
            ).scalar_one_or_none()
        if payload is None:
            raise RecordNotFound(f"result {result_id}")
        return WorkResult.model_validate_json(payload)

    def list_results(self, revision_id: UUID) -> tuple[WorkResult, ...]:
        with self.engine.connect() as connection:
            rows = (
                connection.execute(
                    select(results.c.payload_json)
                    .where(results.c.revision_id == str(revision_id))
                    .order_by(results.c.work_key)
                )
                .scalars()
                .all()
            )
        return tuple(WorkResult.model_validate_json(row) for row in rows)

    def ledger_watermark(self, revision_id: UUID) -> str:
        items = self.list_work(revision_id)
        committed_results = self.list_results(revision_id)
        attempts_for_revision = self.list_attempts(revision_id)
        return canonical_hash(
            {
                "revision_id": str(revision_id),
                "work": [
                    {
                        "work_key": item.work_key,
                        "state": item.state.value,
                        "result_id": None if item.result_id is None else str(item.result_id),
                        "fencing_token": item.fencing_token,
                        "attempt_count": item.attempt_count,
                    }
                    for item in items
                ],
                "attempts": [
                    {
                        "attempt_id": str(attempt.attempt_id),
                        "state": attempt.state.value,
                        "outcome": (
                            None if attempt.outcome_kind is None else attempt.outcome_kind.value
                        ),
                        "output_hash": attempt.output_hash,
                        "evidence_hash": attempt.evidence_hash,
                        "cost": attempt.actual_cost_cents,
                    }
                    for attempt in attempts_for_revision
                ],
                "results": [
                    {
                        "result_id": str(result.result_id),
                        "payload_hash": result.payload_hash,
                        "evidence_hash": result.evidence_hash,
                    }
                    for result in committed_results
                ],
            }
        )

    def store_phase_contract(self, contract: PhaseContract) -> PhaseContract:
        return self._store_immutable(
            phase_contracts,
            "contract_id",
            str(contract.contract_id),
            contract,
            revision_id=str(contract.revision_id),
            phase=contract.phase,
        )

    def list_phase_contracts(self, revision_id: UUID) -> tuple[PhaseContract, ...]:
        with self.engine.connect() as connection:
            rows = (
                connection.execute(
                    select(phase_contracts.c.payload_json)
                    .where(phase_contracts.c.revision_id == str(revision_id))
                    .order_by(phase_contracts.c.phase)
                )
                .scalars()
                .all()
            )
        return tuple(PhaseContract.model_validate_json(row) for row in rows)

    def store_gate_report(self, report: PhaseGateReport) -> PhaseGateReport:
        identity = str(report.report_id)
        with self._transaction() as connection:
            existing = connection.execute(
                select(gate_reports.c.payload_json).where(gate_reports.c.report_id == identity)
            ).scalar_one_or_none()
            if existing is not None:
                stored = PhaseGateReport.model_validate_json(existing)
                if stored != report:
                    raise WorkMaterializationConflict(identity)
                return stored
            locked = connection.execute(
                update(budget_ledgers)
                .where(budget_ledgers.c.revision_id == str(report.revision_id))
                .values(lock_version=budget_ledgers.c.lock_version + 1)
            )
            if locked.rowcount != 1:
                raise RecordNotFound(f"budget ledger {report.revision_id}")
            ordinal = connection.execute(
                select(func.coalesce(func.max(gate_reports.c.ordinal), 0) + 1).where(
                    gate_reports.c.revision_id == str(report.revision_id)
                )
            ).scalar_one()
            connection.execute(
                insert(gate_reports).values(
                    report_id=identity,
                    revision_id=str(report.revision_id),
                    phase=report.phase,
                    ordinal=ordinal,
                    created_at=report.created_at.isoformat(),
                    payload_json=_dump(report),
                )
            )
        return report

    def latest_gate_report(self, revision_id: UUID, phase: str) -> PhaseGateReport | None:
        with self.engine.connect() as connection:
            payload = connection.execute(
                select(gate_reports.c.payload_json)
                .where(
                    gate_reports.c.revision_id == str(revision_id),
                    gate_reports.c.phase == phase,
                )
                .order_by(gate_reports.c.ordinal.desc())
                .limit(1)
            ).scalar_one_or_none()
        return None if payload is None else PhaseGateReport.model_validate_json(payload)

    def get_lane_state(self, revision_id: UUID, phase: str) -> LaneControllerState:
        with self.engine.connect() as connection:
            payload = connection.execute(
                select(lane_states.c.payload_json).where(
                    lane_states.c.revision_id == str(revision_id), lane_states.c.phase == phase
                )
            ).scalar_one_or_none()
        if payload is None:
            raise RecordNotFound(f"lane {revision_id}/{phase}")
        return LaneControllerState.model_validate_json(payload)

    def list_lane_states(self, revision_id: UUID) -> tuple[LaneControllerState, ...]:
        with self.engine.connect() as connection:
            rows = (
                connection.execute(
                    select(lane_states.c.payload_json)
                    .where(lane_states.c.revision_id == str(revision_id))
                    .order_by(lane_states.c.phase)
                )
                .scalars()
                .all()
            )
        return tuple(LaneControllerState.model_validate_json(row) for row in rows)

    def reserve_canary_slots(
        self,
        revision_id: UUID,
        phase: str,
        *,
        requested: int,
        now: datetime,
    ) -> int:
        if requested < 0:
            raise ValueError("requested canary slots cannot be negative")
        if requested == 0:
            return 0
        with self._transaction() as connection:
            state = self._lane_for_update(connection, revision_id, phase)
            if state.mode is not LaneMode.CANARY or state.current_concurrency == 0:
                return 0
            remaining = max(
                0,
                state.canary_target - state.canary_completed - state.canary_reserved,
            )
            reserved = min(requested, remaining)
            if reserved == 0:
                return 0
            changed = state.model_copy(
                update={
                    "canary_reserved": state.canary_reserved + reserved,
                    "version": state.version + 1,
                    "updated_at": now,
                }
            )
            updated = connection.execute(
                update(lane_states)
                .where(
                    lane_states.c.revision_id == str(revision_id),
                    lane_states.c.phase == phase,
                    lane_states.c.version == state.version,
                )
                .values(version=changed.version, payload_json=_dump(changed))
            )
            if updated.rowcount != 1:
                raise LaneStateConflict("lane changed during canary reservation")
            return reserved

    def release_canary_slots(
        self,
        revision_id: UUID,
        phase: str,
        *,
        count: int,
        now: datetime,
    ) -> None:
        if count < 0:
            raise ValueError("released canary slots cannot be negative")
        if count == 0:
            return
        with self._transaction() as connection:
            state = self._lane_for_update(connection, revision_id, phase)
            if count > state.canary_reserved:
                raise LaneStateConflict("cannot release more canary slots than reserved")
            changed = state.model_copy(
                update={
                    "canary_reserved": state.canary_reserved - count,
                    "version": state.version + 1,
                    "updated_at": now,
                }
            )
            updated = connection.execute(
                update(lane_states)
                .where(
                    lane_states.c.revision_id == str(revision_id),
                    lane_states.c.phase == phase,
                    lane_states.c.version == state.version,
                )
                .values(version=changed.version, payload_json=_dump(changed))
            )
            if updated.rowcount != 1:
                raise LaneStateConflict("lane changed during canary release")

    def set_lane_state(
        self, state: LaneControllerState, *, expected_version: int
    ) -> LaneControllerState:
        with self._transaction() as connection:
            existing = connection.execute(
                select(lane_states.c.version).where(
                    lane_states.c.revision_id == str(state.revision_id),
                    lane_states.c.phase == state.phase,
                )
            ).scalar_one_or_none()
            if existing is None:
                if expected_version != -1 or state.version != 0:
                    raise LaneStateConflict("lane state creation requires expected_version=-1")
                connection.execute(
                    insert(lane_states).values(
                        revision_id=str(state.revision_id),
                        phase=state.phase,
                        version=state.version,
                        payload_json=_dump(state),
                    )
                )
            else:
                if existing != expected_version or state.version != expected_version + 1:
                    raise LaneStateConflict("lane state version changed")
                changed = connection.execute(
                    update(lane_states)
                    .where(
                        lane_states.c.revision_id == str(state.revision_id),
                        lane_states.c.phase == state.phase,
                        lane_states.c.version == expected_version,
                    )
                    .values(version=state.version, payload_json=_dump(state))
                )
                if changed.rowcount != 1:
                    raise LaneStateConflict("lane state changed during conditional update")
        return state

    def store_candidate(self, manifest: DeliveryCandidateManifest) -> DeliveryCandidateManifest:
        return self._store_immutable(
            candidates,
            "candidate_id",
            str(manifest.candidate_id),
            manifest,
            revision_id=str(manifest.revision_id),
            created_at=manifest.created_at.isoformat(),
        )

    def latest_candidate(self, revision_id: UUID) -> DeliveryCandidateManifest | None:
        with self.engine.connect() as connection:
            payload = connection.execute(
                select(candidates.c.payload_json)
                .where(candidates.c.revision_id == str(revision_id))
                .order_by(candidates.c.created_at.desc())
                .limit(1)
            ).scalar_one_or_none()
        return None if payload is None else DeliveryCandidateManifest.model_validate_json(payload)

    def create_publication_intent(self, intent: PublicationIntent) -> PublicationIntent:
        try:
            return self._store_immutable(
                publication_intents,
                "intent_id",
                str(intent.intent_id),
                intent,
                revision_id=str(intent.revision_id),
                candidate_id=str(intent.candidate_id),
                idempotency_key_hash=intent.idempotency_key_hash,
                state=intent.state.value,
                writer_id=intent.writer_id,
                fencing_token=intent.fencing_token,
                lease_expires_at=(
                    None if intent.lease_expires_at is None else intent.lease_expires_at.isoformat()
                ),
            )
        except IntegrityError as exc:
            raise WorkMaterializationConflict("publication idempotency key conflict") from exc

    def get_publication_intent(self, idempotency_key_hash: str) -> PublicationIntent | None:
        with self.engine.connect() as connection:
            payload = connection.execute(
                select(publication_intents.c.payload_json).where(
                    publication_intents.c.idempotency_key_hash == idempotency_key_hash
                )
            ).scalar_one_or_none()
        return None if payload is None else PublicationIntent.model_validate_json(payload)

    def update_publication_intent(
        self,
        intent: PublicationIntent,
        *,
        expected_state: PublicationState,
        expected_fencing_token: int,
    ) -> PublicationIntent:
        with self._transaction() as connection:
            result = connection.execute(
                update(publication_intents)
                .where(
                    publication_intents.c.intent_id == str(intent.intent_id),
                    publication_intents.c.state == expected_state.value,
                    publication_intents.c.fencing_token == expected_fencing_token,
                )
                .values(
                    state=intent.state.value,
                    writer_id=intent.writer_id,
                    fencing_token=intent.fencing_token,
                    lease_expires_at=(
                        None
                        if intent.lease_expires_at is None
                        else intent.lease_expires_at.isoformat()
                    ),
                    payload_json=_dump(intent),
                )
            )
            if result.rowcount != 1:
                raise WorkMaterializationConflict("publication state changed")
        return intent

    def renew_publication_lease(
        self,
        intent_id: UUID,
        *,
        writer_id: str,
        fencing_token: int,
        now: datetime,
        lease_seconds: float,
    ) -> PublicationIntent:
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        with self._transaction() as connection:
            query = select(publication_intents.c.payload_json).where(
                publication_intents.c.intent_id == str(intent_id)
            )
            if self.engine.dialect.name == "postgresql":
                query = query.with_for_update()
            payload = connection.execute(query).scalar_one_or_none()
            if payload is None:
                raise RecordNotFound(f"publication intent {intent_id}")
            intent = PublicationIntent.model_validate_json(payload)
            if (
                intent.state is not PublicationState.WRITING
                or intent.writer_id != writer_id
                or intent.fencing_token != fencing_token
                or intent.lease_expires_at is None
                or intent.lease_expires_at <= now
            ):
                raise WorkMaterializationConflict("publication lease is stale")
            renewed_expiry = now + timedelta(seconds=lease_seconds)
            renewed = intent.model_copy(
                update={
                    "lease_expires_at": renewed_expiry,
                    "updated_at": now,
                }
            )
            changed = connection.execute(
                update(publication_intents)
                .where(
                    publication_intents.c.intent_id == str(intent_id),
                    publication_intents.c.state == PublicationState.WRITING.value,
                    publication_intents.c.writer_id == writer_id,
                    publication_intents.c.fencing_token == fencing_token,
                )
                .values(
                    lease_expires_at=renewed_expiry.isoformat(),
                    payload_json=_dump(renewed),
                )
            )
            if changed.rowcount != 1:
                raise WorkMaterializationConflict("publication lease changed")
        return renewed

    def active_runtime_counts(self, revision_id: UUID, phase: str) -> RuntimeCounts:
        revision_text = str(revision_id)
        with self.engine.connect() as connection:
            active_attempts = connection.execute(
                select(func.count())
                .select_from(attempts)
                .where(
                    attempts.c.revision_id == revision_text,
                    attempts.c.phase == phase,
                    attempts.c.state == AttemptState.ACTIVE.value,
                )
            ).scalar_one()
            active_leases = connection.execute(
                select(func.count())
                .select_from(work_items)
                .where(
                    work_items.c.revision_id == revision_text,
                    work_items.c.phase == phase,
                    work_items.c.state == WorkItemState.LEASED.value,
                )
            ).scalar_one()
            active_reservations = connection.execute(
                select(func.count())
                .select_from(budget_reservations)
                .where(
                    budget_reservations.c.revision_id == revision_text,
                    budget_reservations.c.phase == phase,
                    budget_reservations.c.status == ReservationState.ACTIVE.value,
                )
            ).scalar_one()
        return RuntimeCounts(
            active_attempts=active_attempts,
            active_leases=active_leases,
            active_reservations=active_reservations,
        )

    def count_work(self, revision_id: UUID) -> WorkCounts:
        with self.engine.connect() as connection:
            rows = connection.execute(
                select(work_items.c.state, func.count())
                .where(work_items.c.revision_id == str(revision_id))
                .group_by(work_items.c.state)
            ).all()
        by_state = {WorkItemState(state): count for state, count in rows}
        return WorkCounts(selected=sum(by_state.values()), by_state=by_state)

    def duplicate_result_count(self, revision_id: UUID) -> int:
        duplicate_groups = (
            select(results.c.work_key)
            .where(results.c.revision_id == str(revision_id))
            .group_by(results.c.work_key)
            .having(func.count() > 1)
            .subquery()
        )
        with self.engine.connect() as connection:
            return int(
                connection.execute(
                    select(func.count()).select_from(duplicate_groups)
                ).scalar_one()
            )

    def stale_commit_count(self, revision_id: UUID) -> int:
        with self.engine.connect() as connection:
            result_rows = connection.execute(
                select(results.c.result_id, results.c.work_key).where(
                    results.c.revision_id == str(revision_id)
                )
            ).all()
            work_rows = connection.execute(
                select(work_items.c.work_key, work_items.c.payload_json).where(
                    work_items.c.revision_id == str(revision_id)
                )
            ).all()
        committed_ids = {
            work_key: WorkItem.model_validate_json(payload).result_id
            for work_key, payload in work_rows
        }
        return sum(
            1
            for result_id, work_key in result_rows
            if str(committed_ids.get(work_key)) != result_id
        )

    def total_cost(self, revision_id: UUID) -> int:
        with self.engine.connect() as connection:
            value = connection.execute(
                select(func.coalesce(func.sum(budget_reservations.c.actual_cents), 0)).where(
                    budget_reservations.c.revision_id == str(revision_id),
                    budget_reservations.c.status == ReservationState.SETTLED.value,
                )
            ).scalar_one()
        return int(value)

    def _work_for_update(self, connection: Connection, work_key: str) -> WorkItem:
        query = select(work_items.c.payload_json).where(work_items.c.work_key == work_key)
        if self.engine.dialect.name == "postgresql":
            query = query.with_for_update()
        payload = connection.execute(query).scalar_one_or_none()
        if payload is None:
            raise RecordNotFound(work_key)
        return WorkItem.model_validate_json(payload)

    def _lane_for_update(
        self, connection: Connection, revision_id: UUID, phase: str
    ) -> LaneControllerState:
        query = select(lane_states.c.payload_json).where(
            lane_states.c.revision_id == str(revision_id),
            lane_states.c.phase == phase,
        )
        if self.engine.dialect.name == "postgresql":
            query = query.with_for_update()
        payload = connection.execute(query).scalar_one_or_none()
        if payload is None:
            raise RecordNotFound(f"lane {revision_id}/{phase}")
        return LaneControllerState.model_validate_json(payload)

    def _store_immutable(
        self,
        table: Table,
        id_column: str,
        identity: str,
        model: ModelT,
        **values: Any,
    ) -> ModelT:
        column = table.c[id_column]
        with self._transaction() as connection:
            existing = connection.execute(
                select(table.c.payload_json).where(column == identity)
            ).scalar_one_or_none()
            if existing is not None:
                if json.loads(existing) != json.loads(_dump(model)):
                    raise WorkMaterializationConflict(identity)
                return model.__class__.model_validate_json(existing)
            connection.execute(
                insert(table).values(
                    **{id_column: identity, **values, "payload_json": _dump(model)}
                )
            )
        return model

    @contextmanager
    def _transaction(self) -> Iterator[Connection]:
        if self.engine.dialect.name != "sqlite":
            with self.engine.begin() as connection:
                yield connection
            return
        connection = self.engine.connect()
        try:
            connection.exec_driver_sql("BEGIN IMMEDIATE")
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()


ModelT = TypeVar("ModelT", bound=BaseModel)


def _dump(model: BaseModel) -> str:
    return model.model_dump_json(exclude_computed_fields=True)


def _work_values(item: WorkItem) -> dict[str, Any]:
    return {
        "work_key": item.work_key,
        "revision_id": str(item.revision_id),
        "phase": item.phase,
        "state": item.state.value,
        "fencing_token": item.fencing_token,
        "next_attempt_at": (
            None if item.next_attempt_at is None else item.next_attempt_at.isoformat()
        ),
        "lease_expires_at": (
            None if item.lease_expires_at is None else item.lease_expires_at.isoformat()
        ),
        "payload_json": _dump(item),
    }


def _used(rows: Any) -> int:
    return sum(
        row["reserved_cents"]
        if row["status"] == ReservationState.ACTIVE.value
        else (row["actual_cents"] or 0)
        for row in rows
    )


def _states_for(outcome: OutcomeKind) -> tuple[AttemptState, WorkItemState]:
    if outcome is OutcomeKind.SUCCEEDED:
        return AttemptState.SUCCEEDED, WorkItemState.SUCCEEDED
    if outcome in {OutcomeKind.RETRYABLE_FAILURE, OutcomeKind.PROVIDER_UNAVAILABLE}:
        return AttemptState.RETRYABLE_FAILED, WorkItemState.RETRY_WAIT
    if outcome is OutcomeKind.EVIDENCE_INSUFFICIENT:
        return AttemptState.EVIDENCE_BLOCKED, WorkItemState.EVIDENCE_BLOCKED
    return AttemptState.PERMANENT_FAILED, WorkItemState.PERMANENT_FAILED
