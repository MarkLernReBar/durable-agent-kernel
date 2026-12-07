from __future__ import annotations

from decimal import Decimal

import pytest

from durable_agent_kernel.resilience import BudgetExceeded, BudgetLedger
from durable_agent_kernel.storage import SqliteRepository


@pytest.fixture
def ledger(repo: SqliteRepository) -> BudgetLedger:
    return BudgetLedger(
        repo,
        run_id="run-1",
        total_usd=Decimal("10.00"),
        phase_usd={"research": Decimal("8.00")},
        provider_usd={"primary": Decimal("9.00")},
    )


def test_reservation_prevents_total_overspend(ledger: BudgetLedger) -> None:
    ledger.reserve("research", "primary", Decimal("7.00"))
    with pytest.raises(BudgetExceeded, match="total"):
        ledger.reserve("research", "primary", Decimal("4.00"))


def test_reservation_prevents_phase_overspend(ledger: BudgetLedger) -> None:
    ledger.reserve("research", "primary", Decimal("7.00"))
    with pytest.raises(BudgetExceeded, match="phase"):
        ledger.reserve("research", "primary", Decimal("2.00"))


def test_settlement_releases_unused_reservation(ledger: BudgetLedger) -> None:
    reservation = ledger.reserve("research", "primary", Decimal("7.00"))
    reservation.settle(Decimal("2.00"))
    next_reservation = ledger.reserve("research", "primary", Decimal("6.00"))
    assert next_reservation.amount_usd == Decimal("6.00")


def test_actual_cost_cannot_exceed_reserved_cost(ledger: BudgetLedger) -> None:
    reservation = ledger.reserve("research", "primary", Decimal("2.00"))
    with pytest.raises(BudgetExceeded, match="reservation"):
        reservation.settle(Decimal("2.01"))


def test_budget_snapshot_distinguishes_reserved_and_spent(ledger: BudgetLedger) -> None:
    active = ledger.reserve("research", "primary", Decimal("3.00"))
    settled = ledger.reserve("research", "primary", Decimal("2.00"))
    settled.settle(Decimal("1.25"))
    snapshot = ledger.snapshot()
    assert snapshot.reserved_usd == active.amount_usd
    assert snapshot.spent_usd == Decimal("1.25")
