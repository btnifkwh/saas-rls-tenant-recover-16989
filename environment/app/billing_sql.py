# SPDX-License-Identifier: MIT
"""Shared billing delta math and SQL helpers (M1 baseline)."""

from __future__ import annotations


def delta_for_event(event_type: str, amount_cents: int) -> int:
    """Deterministic signed ledger delta in cents for each usage event type."""
    if event_type in ("meter_charge", "plan_downgrade_hold"):
        return -int(amount_cents)
    if event_type in ("hold_release", "credit_adjustment"):
        return int(amount_cents)
    raise ValueError(f"Unknown usage event_type: {event_type}")


SQL_INSERT_LEDGER_NON_IDEM = """
INSERT INTO billing_ledger (tenant_id, idempotency_key, entry_type, delta_cents, source_ref)
VALUES ($1, $2, $3, $4, $5)
"""

SQL_UPDATE_TENANT_BALANCE = """
UPDATE tenants
SET credit_balance_cents = credit_balance_cents + $1, updated_at = NOW()
WHERE tenant_id = $2
"""
