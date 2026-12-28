# SPDX-License-Identifier: MIT
"""Usage & quota-downgrade billing reconciler (M1 baseline: non-idempotent & leaks holds)."""

from __future__ import annotations

import argparse
import asyncio
import json
import uuid

from app.billing_sql import SQL_INSERT_LEDGER_NON_IDEM, SQL_UPDATE_TENANT_BALANCE, delta_for_event
from app.config import Settings
from app.models import ReconcileResult
from app.tenant_pool import TenantPool


class BillingReconciler:
    """BASELINE BUG: lacks SELECT FOR UPDATE, checkpointing, idempotency, and orphan release."""

    def __init__(self, pool: TenantPool, settings: Settings | None = None) -> None:
        self.pool = pool
        self.settings = settings or pool.settings

    async def reconcile_tenant(
        self,
        tenant_id: str,
        batch_size: int | None = None,
    ) -> dict[str, int]:
        """Reconcile a single tenant without locking, checkpoints, or orphan hold cleanup."""
        _ = batch_size
        applied = 0
        run_tag = uuid.uuid4().hex[:8]

        async with self.pool.tenant_transaction(tenant_id) as conn:
            events = await conn.fetch(
                """
                SELECT event_id, seq_no, event_type, amount_cents, hold_ref
                FROM usage_events
                WHERE tenant_id = $1
                ORDER BY seq_no ASC
                """,
                tenant_id,
            )

            for ev in events:
                delta = delta_for_event(ev["event_type"], int(ev["amount_cents"]))
                idem_key = f"nonidem:{run_tag}:{ev['event_id']}"
                await conn.execute(
                    SQL_INSERT_LEDGER_NON_IDEM,
                    tenant_id,
                    idem_key,
                    ev["event_type"],
                    delta,
                    ev["event_id"],
                )
                await conn.execute(SQL_UPDATE_TENANT_BALANCE, delta, tenant_id)
                applied += 1

            await conn.execute(
                "UPDATE usage_events SET reconciled = TRUE WHERE tenant_id = $1",
                tenant_id,
            )

        return {"events_applied": applied, "orphans_released": 0}

    async def reconcile_all(self, batch_size: int | None = None) -> ReconcileResult:
        """Reconcile all tenants sequentially and report summary metrics."""
        async with self.pool.directory_connection() as conn:
            t_rows = await conn.fetch("SELECT tenant_id FROM tenants ORDER BY tenant_id ASC")

        total_applied = 0
        total_orphans = 0
        for row in t_rows:
            stats = await self.reconcile_tenant(row["tenant_id"], batch_size=batch_size)
            total_applied += stats["events_applied"]
            total_orphans += stats["orphans_released"]

        async with self.pool.directory_connection() as conn:
            neg_rows = await conn.fetch(
                "SELECT tenant_id FROM tenants WHERE credit_balance_cents < 0 ORDER BY tenant_id"
            )
            summary_rows = await conn.fetch(
                "SELECT tenant_id, opening_balance_cents, credit_balance_cents FROM tenants"
            )

        total_drift = 0
        for row in summary_rows:
            tid = row["tenant_id"]
            async with self.pool.tenant_transaction(tid) as conn:
                ledger_sum = await conn.fetchval(
                    "SELECT COALESCE(SUM(delta_cents), 0) FROM billing_ledger WHERE tenant_id = $1",
                    tid,
                )
            expected = int(row["opening_balance_cents"]) + int(ledger_sum or 0)
            total_drift += abs(int(row["credit_balance_cents"]) - expected)

        return ReconcileResult(
            tenants_processed=len(t_rows),
            events_applied=total_applied,
            orphans_released=total_orphans,
            total_drift_cents=total_drift,
            negative_balance_tenants=[r["tenant_id"] for r in neg_rows],
        )


async def _run_cli(batch_size: int, tenant_id: str | None) -> int:
    pool = TenantPool()
    await pool.start()
    try:
        reconciler = BillingReconciler(pool)
        if tenant_id:
            res = await reconciler.reconcile_tenant(tenant_id, batch_size=batch_size)
            print(json.dumps(res, sort_keys=True))
        else:
            res_all = await reconciler.reconcile_all(batch_size=batch_size)
            print(res_all.model_dump_json())
    finally:
        await pool.close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Run multi-tenant billing reconciliation.")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--tenant-id", default=None)
    args = parser.parse_args()
    return asyncio.run(_run_cli(args.batch_size, args.tenant_id))


if __name__ == "__main__":
    raise SystemExit(main())
