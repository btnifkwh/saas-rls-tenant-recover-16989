# SPDX-License-Identifier: MIT
"""Anti-cheat verification: offline egress block, isolation, RAM budget, and unseen tenant."""

from __future__ import annotations

import asyncio
import os
import socket
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import yaml

from conftest import ENV_DIR, get_admin_dsn, http_json, live_server

REPO_ROOT = ENV_DIR.parent
APP_DIR = ENV_DIR / "app"


def test_anti_cheat_no_external_network_egress() -> None:
    """Runtime container must block public internet egress (internal bridge only)."""
    for host, port in (("1.1.1.1", 443), ("8.8.8.8", 53)):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(1.5)
        try:
            with pytest.raises(OSError):
                sock.connect((host, port))
        finally:
            sock.close()


def test_anti_cheat_solve_container_isolation_and_ram_budget() -> None:
    """Verify solve container omits eval mounts, uses internal network, and fits <=1.5 GB RAM."""
    compose_path = REPO_ROOT / "docker-compose.yml"
    if not compose_path.is_file():
        assert os.environ.get("HARBOR_PHASE") == "eval"
        tests_dir = Path("/tests")
        assert tests_dir.is_dir()
        with pytest.raises(OSError):
            (tests_dir / ".write_probe").write_text("x", encoding="utf-8")
        return

    cfg = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    solve_svc = cfg["services"]["solve"]
    for vol in solve_svc.get("volumes", []):
        vol_str = str(vol)
        for hidden in ("/tests", "/solution", "/checkpoints", "/audit"):
            assert hidden not in vol_str
    assert cfg["networks"]["tenant_internal"].get("internal") is True

    def _to_mb(limit: str) -> float:
        low = str(limit).strip().lower()
        if low.endswith("g"):
            return float(low[:-1]) * 1024.0
        if low.endswith("m"):
            return float(low[:-1])
        return float(low)

    total_mb = _to_mb(cfg["services"]["db"]["mem_limit"]) + _to_mb(solve_svc["mem_limit"])
    assert total_mb <= 1536.0, f"2-container RAM budget {total_mb}MB exceeds 1.5 GB (1536MB)"


def test_anti_cheat_no_hardcoded_seed_ids_or_blocking_sleep() -> None:
    """Ensure app/ contains zero hardcoded seeded tenant IDs or blocking time.sleep calls."""
    for py_file in sorted(APP_DIR.glob("*.py")):
        src = py_file.read_text(encoding="utf-8")
        assert "tnt_0007" not in src, f"Hardcoded noisy tenant ID found in {py_file.name}"
        assert "516989" not in src, f"Hardcoded seed literal found in {py_file.name}"
        assert "time.sleep(" not in src, f"Blocking time.sleep found in {py_file.name}"


def test_anti_cheat_rls_tamper_blocks_recovery(seeded_db: dict[str, Any]) -> None:
    """Disabling FORCE ROW LEVEL SECURITY on any table must cause /recover to return HTTP 409."""
    _ = seeded_db

    async def _prepare_and_tamper() -> None:
        conn = await asyncpg.connect(get_admin_dsn())
        try:
            await conn.execute(
                "UPDATE tenants SET status = 'quarantined', quarantine_reason = 'audit_test' "
                "WHERE tenant_id = 'tnt_0001'"
            )
            await conn.execute("ALTER TABLE webhook_events NO FORCE ROW LEVEL SECURITY")
        finally:
            await conn.close()

    with live_server({"DISPATCH_AUTOSTART": "0"}) as (url, _):
        st_rec, _, _ = http_json(url, "POST", "/api/v1/admin/billing/reconcile")
        assert st_rec == 200
        asyncio.run(_prepare_and_tamper())
        st_blk, body_blk, _ = http_json(url, "POST", "/api/v1/admin/tenants/tnt_0001/recover")
        assert st_blk == 409, f"Recovery must fail closed when FORCE RLS is disabled: {body_blk}"
        assert "rls_isolated" in body_blk["failed_gates"]


def test_anti_cheat_unseen_dynamic_tenant_rls_and_billing(seeded_db: dict[str, Any]) -> None:
    """Verify unseen dynamically created tenant obeys RLS isolation, billing parity, and gates."""
    _ = seeded_db
    unseen_tid = "tnt_unseen_909"
    now = datetime.now(UTC)

    async def _seed_unseen() -> None:
        conn = await asyncpg.connect(get_admin_dsn())
        try:
            await conn.execute(
                """
                INSERT INTO tenants (
                    tenant_id, tenant_name, tier, tier_weight, monthly_quota_units,
                    opening_balance_cents, credit_balance_cents, status, quarantine_reason,
                    webhook_url, downgrade_pending, target_tier, target_quota_units, updated_at
                )
                VALUES (
                    $1, 'Unseen Dynamic Tenant', 'growth', 2, 20000,
                    60000, 50000, 'quarantined', 'manual_audit',
                    'offline://ok-200/tnt_unseen_909', TRUE, 'starter', 5000, $2
                )
                """,
                unseen_tid,
                now,
            )
            await conn.execute(
                "INSERT INTO reconcile_checkpoints (tenant_id, last_seq_no, events_processed) "
                "VALUES ($1, 0, 0)",
                unseen_tid,
            )
            await conn.execute(
                """
                INSERT INTO billing_holds (
                    hold_id, tenant_id, amount_cents, status, is_orphaned, created_at
                )
                VALUES ('hold_unseen_1', $1, 10000, 'held', TRUE, $2)
                """,
                unseen_tid,
                now,
            )
            await conn.execute(
                """
                INSERT INTO billing_ledger (
                    tenant_id, idempotency_key, entry_type, delta_cents, source_ref, created_at
                )
                VALUES ($1, 'pre_crash_hold:hold_unseen_1', 'plan_downgrade_hold', -10000,
                        'hold_unseen_1', $2)
                """,
                unseen_tid,
                now,
            )
            await conn.execute(
                """
                INSERT INTO usage_events (
                    event_id, tenant_id, seq_no, event_type, units, unit_price_cents,
                    amount_cents, hold_ref, reconciled, created_at
                )
                VALUES
                    ('ue_unseen_1', $1, 1, 'meter_charge', 5, 100, 500, NULL, FALSE, $2),
                    ('ue_unseen_2', $1, 2, 'credit_adjustment', 0, 0, 200, NULL, FALSE, $2)
                """,
                unseen_tid,
                now,
            )
            await conn.execute(
                """
                INSERT INTO webhook_events (
                    event_id, tenant_id, payload_hash, status, retry_count, created_at
                )
                VALUES ('wh_unseen_1', $1, 'hash_unseen', 'delivered', 0, $2)
                """,
                unseen_tid,
                now,
            )
        finally:
            await conn.close()

    asyncio.run(_seed_unseen())

    with live_server({"DISPATCH_AUTOSTART": "0"}) as (url, _):
        st_w, w_rows, _ = http_json(url, "GET", f"/api/v1/tenants/{unseen_tid}/webhooks")
        assert st_w == 200
        assert [r["event_id"] for r in w_rows] == ["wh_unseen_1"]

        st_blk, b_blk, _ = http_json(url, "POST", f"/api/v1/admin/tenants/{unseen_tid}/recover")
        assert st_blk == 409 and b_blk["failed_gates"] == ["quota_parity"]

        st_rec, _, _ = http_json(url, "POST", "/api/v1/admin/billing/reconcile")
        assert st_rec == 200

        st_ok, b_ok, _ = http_json(url, "POST", f"/api/v1/admin/tenants/{unseen_tid}/recover")
        assert st_ok == 200 and b_ok["recovered"] is True

        st_t, t_info, _ = http_json(url, "GET", f"/api/v1/tenants/{unseen_tid}")
        assert st_t == 200
        assert t_info["credit_balance_cents"] == 59_700
        assert t_info["tier"] == "starter"
        assert t_info["downgrade_pending"] is False
