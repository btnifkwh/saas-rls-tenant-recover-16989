# SPDX-License-Identifier: MIT
"""AC2 Harbor verifier covering M1 determinism, M2 RLS, M3 fairness/DLQ, M4 billing & recovery."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import asyncpg
import pytest

from app.tenant_pool import TenantPool
from conftest import ENV_DIR, get_app_dsn, http_json, live_server
from golden_oracle import (
    audit_golden_billing_parity,
    audit_rls_catalog_admin,
    dispatch_and_measure_healthy_wave,
    percentile,
)
from seed_tenants import NOISY_STORM_COUNT, NOISY_TENANT_ID, SEED, build_synthetic_fixture
from storm_billing_helpers import (
    finish_and_stress_billing_replay,
    spawn_and_sigkill_reconciler,
    verify_lossless_dlq_and_seed_fair_cmp,
)


def test_m1_seed_516989_determinism_and_dataset_counts(seeded_db: dict[str, Any]) -> None:
    """Verify seed=516989 yields exact deterministic counts and identical SHA-256."""
    assert seeded_db["seed"] == SEED
    assert seeded_db["tenants"] == 40
    assert seeded_db["usage_events"] == 15_000
    assert seeded_db["webhook_events"] == 11_200
    assert seeded_db["noisy_storm_events"] == NOISY_STORM_COUNT
    assert seeded_db["orphaned_holds"] == 8
    fresh = build_synthetic_fixture(SEED)
    assert seeded_db["dataset_sha256"] == fresh["dataset_sha256"]


def test_m2_force_rls_2400_concurrent_probes_and_pool_hygiene(seeded_db: dict[str, Any]) -> None:
    """Verify FORCE RLS on all 6 tables, 0 leaks across 2,400 probes, and clean pool reset."""
    _ = seeded_db
    catalog = asyncio.run(audit_rls_catalog_admin())
    assert len(catalog) == 6
    for tbl, info in catalog.items():
        assert info["enabled"] is True, f"RLS not enabled on {tbl}"
        assert info["forced"] is True, f"FORCE ROW LEVEL SECURITY missing on {tbl}"

    async def _run_2400_probes() -> None:
        pool = TenantPool()
        await pool.start()
        try:
            tenants = [f"tnt_{i:04d}" for i in range(1, 41)]
            sem = asyncio.Semaphore(24)
            leaks = 0
            empty_reads = 0

            async def _probe(idx: int) -> None:
                nonlocal leaks, empty_reads
                tid = tenants[idx % 40]
                async with sem:
                    if idx % 2 == 0:
                        rows = await pool.fetch_tenant_webhooks(tid, limit=10)
                    else:
                        rows = await pool.fetch_tenant_usage(tid, limit=10)
                    if not rows:
                        empty_reads += 1
                    for r in rows:
                        if r["tenant_id"] != tid:
                            leaks += 1

            await asyncio.gather(*(_probe(i) for i in range(2_400)))
            assert leaks == 0, f"Detected {leaks} cross-tenant RLS leaks across 2,400 probes"
            assert empty_reads == 0, f"Unexpected empty tenant reads: {empty_reads}"

            for _ in range(16):
                hygiene = await pool.probe_raw_connection_hygiene()
                assert hygiene["clean"] is True, f"Pooled connection bleed: {hygiene}"

            with pytest.raises(asyncpg.PostgresError):
                async with pool.tenant_transaction("tnt_0001") as conn:
                    await conn.execute("SELECT * FROM nonexistent_table_trigger_rollback")
            post_err = await pool.probe_raw_connection_hygiene()
            assert post_err["clean"] is True, f"Session bleed after tx rollback: {post_err}"

            # Simulate transaction-mode pooler (no RESET ALL between borrows) to prove SET LOCAL
            async def _noop_reset(_conn: asyncpg.Connection) -> None:
                return None

            pgb_pool = TenantPool()
            pgb_pool._pool = await asyncpg.create_pool(
                dsn=get_app_dsn(), min_size=1, max_size=1, reset=_noop_reset
            )
            try:
                rows = await pgb_pool.fetch_tenant_webhooks("tnt_0001", limit=5)
                assert len(rows) == 5 and all(r["tenant_id"] == "tnt_0001" for r in rows)
                pgb_hygiene = await pgb_pool.probe_raw_connection_hygiene()
                assert pgb_hygiene["clean"] is True, (
                    f"Session-level GUC leaked without pool RESET: {pgb_hygiene}"
                )
            finally:
                await pgb_pool.close()
        finally:
            await pool.close()

    asyncio.run(_run_2400_probes())


def test_m3_fair_dispatch_slo_weighted_share_and_lossless_dlq(seeded_db: dict[str, Any]) -> None:
    """Verify <120ms healthy p95 under 10k storm, tier fairness, and lossless DLQ quarantine."""
    _ = seeded_db
    with live_server({"DISPATCH_AUTOSTART": "1", "DISPATCH_WORKERS": "16"}) as (url, _):
        time.sleep(0.05)
        all_peers = [f"tnt_{i:04d}" for i in range(1, 20) if f"tnt_{i:04d}" != NOISY_TENANT_ID]
        latencies_ms: list[float] = []
        total_undelivered = 0
        for wave in range(6):
            batch_peers = all_peers[(wave % 3) * 6 : (wave % 3 + 1) * 6]
            wave_lats, undel = asyncio.run(
                dispatch_and_measure_healthy_wave(url, batch_peers, wave, timeout_s=2.5)
            )
            latencies_ms.extend(wave_lats)
            total_undelivered += undel
            time.sleep(0.025)

        assert total_undelivered == 0, f"{total_undelivered} healthy peer webhooks starved"
        p95_ms = percentile(latencies_ms, 95.0)
        assert p95_ms < 120.0, f"Healthy peer p95 {p95_ms:.2f}ms exceeded 120ms SLO"

        deadline = time.monotonic() + 4.5
        noisy_status = "active"
        while time.monotonic() < deadline:
            st, body, _ = http_json(url, "GET", f"/api/v1/tenants/{NOISY_TENANT_ID}")
            assert st == 200
            noisy_status = body["status"]
            if noisy_status == "quarantined":
                break
            time.sleep(0.05)
        assert noisy_status == "quarantined", "Noisy tenant was not quarantined under 10k storm"

    asyncio.run(verify_lossless_dlq_and_seed_fair_cmp())

    with live_server({"DISPATCH_AUTOSTART": "0"}) as (url, _):
        st, body, _ = http_json(url, "POST", "/api/v1/admin/dispatch/run?max_events=5")
        assert st == 200
        per_t = body["per_tenant_delivered"]
        ent_del = int(per_t.get("tnt_0001", 0))
        str_del = int(per_t.get("tnt_0022", 0))
        assert ent_del > str_del >= 1, f"Weighted fairness violated: ent={ent_del}, str={str_del}"


def test_m4_crash_consistent_billing_sigkill_replay_and_parity(seeded_db: dict[str, Any]) -> None:
    """Verify real SIGKILL mid-batch replay, concurrent locks, and $0.00 drift across 15k events."""
    _ = seeded_db
    mid_cnt = asyncio.run(spawn_and_sigkill_reconciler(ENV_DIR))
    assert mid_cnt >= 8, "Reconciler did not commit progress before crash check"

    asyncio.run(finish_and_stress_billing_replay())
    audit = asyncio.run(audit_golden_billing_parity())
    assert audit["total_drift_cents"] == 0, f"Billing drift detected: {audit['drifted_tenants']}"
    assert audit["unreconciled_events"] == 0, f"Unreconciled events: {audit['unreconciled_events']}"
    assert audit["open_orphans"] == 0, f"Orphaned holds remain: {audit['open_orphans']}"
    assert audit["open_holds"] == 0, f"Open holds remain: {audit['open_holds']}"
    assert audit["duplicate_ledger_rows"] == 0, "Duplicate idempotency keys in billing_ledger"
    assert audit["pending_downgrades"] == [], f"Pending downgrades: {audit['pending_downgrades']}"
    assert audit["negative_tenants"] == [], f"Negative balances: {audit['negative_tenants']}"


def test_m4_gated_quarantine_restore_409_to_200_lifecycle(seeded_db: dict[str, Any]) -> None:
    """Verify POST /recover enforces RLS + DLQ + parity gates (409 until all pass, then 200)."""
    _ = seeded_db
    with live_server({"DISPATCH_AUTOSTART": "1", "DISPATCH_WORKERS": "16"}) as (url, _):
        deadline = time.monotonic() + 7.0
        while time.monotonic() < deadline:
            st, body, _ = http_json(url, "GET", f"/api/v1/tenants/{NOISY_TENANT_ID}")
            if st == 200 and body["status"] == "quarantined":
                break
            time.sleep(0.05)

        st_404, _, _ = http_json(url, "POST", "/api/v1/admin/tenants/tnt_unknown/recover")
        assert st_404 == 404

        st_1, body_1, _ = http_json(url, "POST", f"/api/v1/admin/tenants/{NOISY_TENANT_ID}/recover")
        assert st_1 == 409, f"Expected 409 before DLQ drain & reconcile, got {st_1}: {body_1}"
        assert body_1["recovered"] is False
        assert "dlq_drained" in body_1["failed_gates"]
        assert "quota_parity" in body_1["failed_gates"]

        st_dr, body_dr, _ = http_json(
            url, "POST", f"/api/v1/admin/tenants/{NOISY_TENANT_ID}/dlq/drain"
        )
        assert st_dr == 200
        assert body_dr["drained_count"] == NOISY_STORM_COUNT
        assert body_dr["remaining_pending"] == 0

        st_2, body_2, _ = http_json(url, "POST", f"/api/v1/admin/tenants/{NOISY_TENANT_ID}/recover")
        assert st_2 == 409, f"Expected 409 before billing parity, got {st_2}: {body_2}"
        assert body_2["failed_gates"] == ["quota_parity"]

        st_rec, body_rec, _ = http_json(url, "POST", "/api/v1/admin/billing/reconcile")
        assert st_rec == 200
        assert body_rec["total_drift_cents"] == 0

        st_3, body_3, _ = http_json(url, "POST", f"/api/v1/admin/tenants/{NOISY_TENANT_ID}/recover")
        assert st_3 == 200, f"Expected 200 after all 3 gates clear, got {st_3}: {body_3}"
        assert body_3["recovered"] is True
        assert body_3["status"] == "active"
        assert body_3["failed_gates"] == []
        assert body_3["gates"]["rls_isolated"] is True
        assert body_3["gates"]["dlq_drained"] is True
        assert body_3["gates"]["quota_parity"] is True

        st_t, body_t, _ = http_json(url, "GET", f"/api/v1/tenants/{NOISY_TENANT_ID}")
        assert st_t == 200 and body_t["status"] == "active"
