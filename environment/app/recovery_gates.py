# SPDX-License-Identifier: MIT
"""Quarantine recovery safety gates (M1 baseline: unchecked pass-through)."""

from __future__ import annotations

from typing import Any

from fastapi import HTTPException

from app.models import GateCheckResult
from app.tenant_pool import TenantPool


async def evaluate_recovery_gates(
    pool: TenantPool,
    tenant_id: str,
) -> tuple[dict[str, Any], GateCheckResult]:
    """BASELINE BUG: skips RLS, DLQ, and billing parity verification."""
    async with pool.directory_connection() as conn:
        row = await conn.fetchrow(
            "SELECT tenant_id, status FROM tenants WHERE tenant_id = $1",
            tenant_id,
        )
    if row is None:
        raise HTTPException(status_code=404, detail=f"Tenant not found: {tenant_id}")
    gates = GateCheckResult(
        rls_isolated=True,
        dlq_drained=True,
        quota_parity=True,
        rls_details={"unchecked": True},
        dlq_pending_count=0,
        billing_drift_cents=0,
        unreconciled_events=0,
        orphaned_holds=0,
    )
    return dict(row), gates
