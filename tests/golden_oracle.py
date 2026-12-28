# SPDX-License-Identifier: MIT
"""Independent golden billing & RLS audit helpers for test_outputs.py."""

from __future__ import annotations

import asyncio
import http.client
import json
import math
import time
from typing import Any
from urllib.parse import urlparse

import asyncpg

from app.config import RLS_TENANT_TABLES
from conftest import get_admin_dsn


def percentile(values: list[float], pct: float) -> float:
    """Compute linear-interpolated percentile over non-empty latencies."""
    if not values:
        raise ValueError("Cannot compute percentile of empty list")
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (pct / 100.0)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (idx - lo)


async def audit_rls_catalog_admin(admin_dsn: str | None = None) -> dict[str, dict[str, bool]]:
    """Inspect pg_class directly as admin for all 6 tenant tables."""
    conn = await asyncpg.connect(admin_dsn or get_admin_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT relname, relrowsecurity, relforcerowsecurity
            FROM pg_class
            WHERE relname = ANY($1::text[])
            ORDER BY relname ASC
            """,
            list(RLS_TENANT_TABLES),
        )
        return {
            row["relname"]: {
                "enabled": bool(row["relrowsecurity"]),
                "forced": bool(row["relforcerowsecurity"]),
            }
            for row in rows
        }
    finally:
        await conn.close()


async def audit_golden_billing_parity(admin_dsn: str | None = None) -> dict[str, Any]:
    """Compute exact independent billing parity across all tenants and usage events."""
    conn = await asyncpg.connect(admin_dsn or get_admin_dsn())
    try:
        tenants = await conn.fetch(
            """
            SELECT tenant_id, tier, monthly_quota_units, opening_balance_cents,
                   credit_balance_cents, downgrade_pending, target_tier, target_quota_units
            FROM tenants
            ORDER BY tenant_id ASC
            """
        )
        usage_sums = await conn.fetch(
            """
            SELECT tenant_id,
                   COUNT(*) AS total_events,
                   COUNT(*) FILTER (WHERE reconciled = FALSE) AS unreconciled_events,
                   COALESCE(SUM(
                       CASE
                           WHEN event_type IN ('meter_charge', 'plan_downgrade_hold')
                           THEN -amount_cents
                           ELSE amount_cents
                       END
                   ), 0) AS expected_usage_delta
            FROM usage_events
            GROUP BY tenant_id
            """
        )
        ledger_sums = await conn.fetch(
            """
            SELECT tenant_id,
                   COUNT(*) AS ledger_rows,
                   COUNT(DISTINCT idempotency_key) AS distinct_idem_keys,
                   COALESCE(SUM(delta_cents), 0) AS ledger_delta
            FROM billing_ledger
            GROUP BY tenant_id
            """
        )
        orphan_rows = await conn.fetch(
            """
            SELECT tenant_id,
                   COUNT(*) FILTER (WHERE status = 'held' AND is_orphaned = TRUE) AS open_orphans,
                   COUNT(*) FILTER (WHERE status = 'held') AS open_holds
            FROM billing_holds
            GROUP BY tenant_id
            """
        )
        usage_map = {r["tenant_id"]: dict(r) for r in usage_sums}
        ledger_map = {r["tenant_id"]: dict(r) for r in ledger_sums}
        orphan_map = {r["tenant_id"]: dict(r) for r in orphan_rows}

        total_drift = 0
        total_unreconciled = 0
        total_open_orphans = 0
        total_open_holds = 0
        duplicate_ledger_rows = 0
        pending_downgrades: list[str] = []
        negative_tenants: list[str] = []
        drifted_tenants: list[dict[str, Any]] = []

        for t in tenants:
            tid = t["tenant_id"]
            opening = int(t["opening_balance_cents"])
            actual = int(t["credit_balance_cents"])
            u = usage_map.get(tid, {"unreconciled_events": 0, "expected_usage_delta": 0})
            l_row = ledger_map.get(
                tid, {"ledger_rows": 0, "distinct_idem_keys": 0, "ledger_delta": 0}
            )
            h_row = orphan_map.get(tid, {"open_orphans": 0, "open_holds": 0})

            expected_from_usage = opening + int(u["expected_usage_delta"])
            expected_from_ledger = opening + int(l_row["ledger_delta"])
            drift = max(abs(actual - expected_from_usage), abs(actual - expected_from_ledger))

            total_drift += drift
            total_unreconciled += int(u["unreconciled_events"])
            total_open_orphans += int(h_row["open_orphans"])
            total_open_holds += int(h_row["open_holds"])
            duplicate_ledger_rows += int(l_row["ledger_rows"]) - int(l_row["distinct_idem_keys"])

            if t["downgrade_pending"]:
                pending_downgrades.append(tid)
            if actual < 0:
                negative_tenants.append(tid)
            if drift != 0:
                drifted_tenants.append(
                    {
                        "tenant_id": tid,
                        "actual": actual,
                        "expected_usage": expected_from_usage,
                        "expected_ledger": expected_from_ledger,
                    }
                )

        return {
            "tenant_count": len(tenants),
            "total_drift_cents": total_drift,
            "unreconciled_events": total_unreconciled,
            "open_orphans": total_open_orphans,
            "open_holds": total_open_holds,
            "duplicate_ledger_rows": duplicate_ledger_rows,
            "pending_downgrades": pending_downgrades,
            "negative_tenants": negative_tenants,
            "drifted_tenants": drifted_tenants,
        }
    finally:
        await conn.close()


async def dispatch_and_measure_healthy_wave(
    base_url: str,
    peers: list[str],
    wave_idx: int,
    timeout_s: float = 3.0,
) -> tuple[list[float], int]:
    """Concurrently enqueue healthy webhooks and measure true enqueue-to-delivered latency (ms)."""
    parsed = urlparse(base_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 80

    def _one_sync(tid: str) -> float | None:
        eid = f"live_healthy_{tid}_{wave_idx}"
        payload = json.dumps({"event_id": eid, "payload_hash": f"hash_{eid}"}).encode("utf-8")
        conn = http.client.HTTPConnection(host, port, timeout=3.0)
        try:
            t0 = time.perf_counter()
            conn.request(
                "POST",
                f"/api/v1/tenants/{tid}/webhooks",
                body=payload,
                headers={"Content-Type": "application/json", "Accept": "application/json"},
            )
            resp = conn.getresponse()
            resp.read()
            if resp.status != 201:
                return None
            deadline = time.monotonic() + timeout_s
            while time.monotonic() < deadline:
                conn.request(
                    "GET",
                    f"/api/v1/tenants/{tid}/webhooks/{eid}",
                    headers={"Accept": "application/json"},
                )
                r2 = conn.getresponse()
                raw = r2.read().decode("utf-8")
                if r2.status == 200 and raw and json.loads(raw).get("status") == "delivered":
                    return (time.perf_counter() - t0) * 1000.0
                time.sleep(0.005)
            return None
        finally:
            conn.close()

    results = await asyncio.gather(*(asyncio.to_thread(_one_sync, tid) for tid in peers))
    latencies = [r for r in results if r is not None]
    undelivered = sum(1 for r in results if r is None)
    return latencies, undelivered
