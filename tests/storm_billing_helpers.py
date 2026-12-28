# SPDX-License-Identifier: MIT
"""Storm DLQ, weighted fairness, and SIGKILL billing replay helpers for test_outputs.py."""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import asyncpg

from app.billing_reconciler import BillingReconciler
from app.tenant_pool import TenantPool
from conftest import get_admin_dsn, get_app_dsn
from seed_tenants import NOISY_STORM_COUNT, NOISY_TENANT_ID


async def verify_lossless_dlq_and_seed_fair_cmp(admin_dsn: str | None = None) -> None:
    """Assert all 10k storm events are preserved in dlq_entries and seed fairness probe."""
    conn = await asyncpg.connect(admin_dsn or get_admin_dsn())
    try:
        wh_total = await conn.fetchval(
            "SELECT COUNT(*) FROM webhook_events WHERE tenant_id = $1", NOISY_TENANT_ID
        )
        wh_dl = await conn.fetchval(
            "SELECT COUNT(*) FROM webhook_events "
            "WHERE tenant_id = $1 AND status = 'dead_lettered'",
            NOISY_TENANT_ID,
        )
        dlq_cnt = await conn.fetchval(
            "SELECT COUNT(*) FROM dlq_entries WHERE tenant_id = $1 AND drained_at IS NULL",
            NOISY_TENANT_ID,
        )
        assert int(wh_total) == NOISY_STORM_COUNT, "Noisy webhook_events rows were deleted"
        assert int(wh_dl) == NOISY_STORM_COUNT, "Not all storm events transitioned to DLQ"
        assert int(dlq_cnt) == NOISY_STORM_COUNT, f"DLQ dropped rows: {dlq_cnt}"

        await conn.execute("DELETE FROM webhook_events WHERE status = 'queued'")
        for tid in ("tnt_0001", "tnt_0022"):
            for i in range(12):
                await conn.execute(
                    """
                    INSERT INTO webhook_events (
                        event_id, tenant_id, payload_hash, status, retry_count, created_at
                    )
                    VALUES ($1, $2, 'fair_hash', 'queued', 0, NOW())
                    """,
                    f"fair_cmp_{tid}_{i:02d}",
                    tid,
                )
    finally:
        await conn.close()


async def spawn_and_sigkill_reconciler(env_dir: Path) -> int:
    """Spawn billing_reconciler CLI, send real SIGKILL mid-flight, return ledger count."""
    env = os.environ.copy()
    env["PYTHONPATH"] = str(env_dir)
    env["DATABASE_URL"] = get_app_dsn()
    env["ADMIN_DATABASE_URL"] = get_admin_dsn()

    conn = await asyncpg.connect(get_admin_dsn())
    try:
        proc = subprocess.Popen(
            [sys.executable, "-m", "app.billing_reconciler", "--batch-size", "100"],
            cwd=str(env_dir),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline and proc.poll() is None:
                cnt = int(await conn.fetchval("SELECT COUNT(*) FROM billing_ledger"))
                if cnt >= 600:
                    os.kill(proc.pid, signal.SIGKILL)
                    proc.wait(timeout=10)
                    return cnt
                await asyncio.sleep(0.004)
            proc.wait(timeout=10)
            return int(await conn.fetchval("SELECT COUNT(*) FROM billing_ledger"))
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
    finally:
        await conn.close()


async def finish_and_stress_billing_replay() -> None:
    """Run concurrent tenant locks, full reconciliation, checkpoint rewind, and replay."""
    pool = TenantPool()
    await pool.start()
    try:
        rec = BillingReconciler(pool)
        await asyncio.gather(*(rec.reconcile_tenant("tnt_0012", batch_size=75) for _ in range(4)))
        res1 = await rec.reconcile_all(batch_size=100)
        assert res1.total_drift_cents == 0
        assert res1.negative_balance_tenants == []

        conn = await asyncpg.connect(get_admin_dsn())
        try:
            await conn.execute(
                "UPDATE reconcile_checkpoints SET last_seq_no = 25 WHERE tenant_id = 'tnt_0019'"
            )
            await conn.execute(
                "UPDATE usage_events SET reconciled = FALSE "
                "WHERE tenant_id = 'tnt_0019' AND seq_no BETWEEN 26 AND 140"
            )
        finally:
            await conn.close()

        res2 = await rec.reconcile_all(batch_size=100)
        assert res2.total_drift_cents == 0
        assert res2.negative_balance_tenants == []
    finally:
        await pool.close()
