#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Deterministic seed=516989 fixture generator for saas_rls_tenant_recover_16989."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg

SEED = 516989
TENANT_COUNT = 40
USAGE_EVENTS_PER_TENANT = 375
NOISY_TENANT_ID = "tnt_0007"
NOISY_STORM_COUNT = 10_000
DOWNGRADE_TENANTS = ("tnt_0007", "tnt_0012", "tnt_0019", "tnt_0025")
BASE_CLOCK = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
DEFAULT_ADMIN_DSN = "postgresql://saas_admin:saas_admin_offline_dev@db:5432/saas_rls_lab"

TIER_SPECS: dict[str, tuple[int, int, int]] = {
    "enterprise": (4, 50_000, 180_000),
    "growth": (2, 20_000, 95_000),
    "starter": (1, 5_000, 48_000),
}

TABLE_COLUMNS: dict[str, list[str]] = {
    "tenants": [
        "tenant_id", "tenant_name", "tier", "tier_weight", "monthly_quota_units",
        "opening_balance_cents", "credit_balance_cents", "status", "quarantine_reason",
        "webhook_url", "downgrade_pending", "target_tier", "target_quota_units", "updated_at",
    ],
    "reconcile_checkpoints": ["tenant_id", "last_seq_no", "events_processed", "updated_at"],
    "billing_holds": [
        "hold_id", "tenant_id", "amount_cents", "status",
        "is_orphaned", "downgrade_batch_id", "created_at", "released_at",
    ],
    "billing_ledger": [
        "tenant_id", "idempotency_key", "entry_type", "delta_cents", "source_ref", "created_at",
    ],
    "usage_events": [
        "event_id", "tenant_id", "seq_no", "event_type", "units",
        "unit_price_cents", "amount_cents", "hold_ref", "reconciled", "created_at",
    ],
    "webhook_events": [
        "event_id", "tenant_id", "payload_hash", "status",
        "retry_count", "last_error", "created_at", "delivered_at",
    ],
}


def _tier_for_index(idx: int) -> str:
    if idx == 7:
        return "starter"
    if idx <= 9:
        return "enterprise"
    if idx <= 21:
        return "growth"
    return "starter"


def build_synthetic_fixture(seed: int = SEED) -> dict[str, Any]:
    """Generate deterministic 40-tenant, 15k-usage-event, 11.2k-webhook-event dataset."""
    rng = random.Random(seed)
    tenants: list[tuple[Any, ...]] = []
    usage_events: list[tuple[Any, ...]] = []
    webhook_events: list[tuple[Any, ...]] = []
    billing_holds: list[tuple[Any, ...]] = []
    billing_ledger: list[tuple[Any, ...]] = []
    checkpoints: list[tuple[Any, ...]] = []

    for idx in range(1, TENANT_COUNT + 1):
        tid = f"tnt_{idx:04d}"
        tier = _tier_for_index(idx)
        weight, quota, opening = TIER_SPECS[tier]
        is_noisy = tid == NOISY_TENANT_ID
        is_downgrade = tid in DOWNGRADE_TENANTS

        orphan_total = 0
        if is_downgrade:
            for h_idx, amount in ((1, 15_000), (2, 12_500)):
                hold_id = f"hold_orphan_{tid}_{h_idx:02d}"
                created = BASE_CLOCK - timedelta(minutes=45 - h_idx * 5)
                billing_holds.append(
                    (hold_id, tid, amount, "held", True, f"dg_crash_{tid}", created, None)
                )
                billing_ledger.append(
                    (tid, f"pre_crash_hold:{hold_id}", "plan_downgrade_hold",
                     -amount, hold_id, created)
                )
                orphan_total += amount

        webhook_url = f"offline://fail-503/{tid}" if is_noisy else f"offline://ok-200/{tid}"
        target_tier = "starter" if is_downgrade else None
        target_quota = (2_500 if is_noisy else 5_000) if is_downgrade else None

        tenants.append((
            tid, f"Acme Tenant {idx:02d}", tier, weight, quota, opening, opening - orphan_total,
            "active", None, webhook_url, is_downgrade, target_tier, target_quota,
            BASE_CLOCK - timedelta(hours=1),
        ))
        checkpoints.append((tid, 0, 0, BASE_CLOCK - timedelta(hours=1)))

        open_holds: list[tuple[str, int]] = []
        for seq in range(1, USAGE_EVENTS_PER_TENANT + 1):
            ev_id = f"ue_{seed}_{tid}_{seq:04d}"
            ev_ts = BASE_CLOCK - timedelta(seconds=(USAGE_EVENTS_PER_TENANT - seq) * 15)
            hold_ref: str | None = None
            if open_holds and (seq % 17 == 0 or seq == USAGE_EVENTS_PER_TENANT):
                hold_ref, amount = open_holds.pop(0)
                ev_type, units, unit_price = "hold_release", 0, 0
            elif seq % 31 == 0 and seq < USAGE_EVENTS_PER_TENANT - 20:
                hold_ref = f"hold_stream_{tid}_{seq:04d}"
                ev_type, units, unit_price = "plan_downgrade_hold", 0, 0
                amount = rng.choice((400, 600, 800))
                open_holds.append((hold_ref, amount))
            elif seq % 19 == 0:
                ev_type, units, unit_price = "credit_adjustment", 0, 0
                amount = rng.choice((50, 100, 150, 200))
            else:
                ev_type = "meter_charge"
                units = rng.randint(1, 6)
                unit_price = rng.choice((10, 15, 20, 25))
                amount = units * unit_price
            usage_events.append(
                (ev_id, tid, seq, ev_type, units, unit_price, amount, hold_ref, False, ev_ts)
            )

        if is_noisy:
            for s_idx in range(1, NOISY_STORM_COUNT + 1):
                w_id = f"wh_storm_{seed}_{tid}_{s_idx:05d}"
                p_hash = hashlib.sha256(f"{w_id}:{tid}".encode()).hexdigest()[:24]
                w_ts = BASE_CLOCK - timedelta(seconds=12_000 - s_idx)
                webhook_events.append((w_id, tid, p_hash, "queued", 0, None, w_ts, None))
        else:
            total_w = 31 if idx <= 31 else 30
            for w_idx in range(1, total_w + 1):
                w_id = f"wh_peer_{seed}_{tid}_{w_idx:04d}"
                p_hash = hashlib.sha256(f"{w_id}:{tid}".encode()).hexdigest()[:24]
                w_ts = BASE_CLOCK - timedelta(seconds=600 - w_idx * 10)
                webhook_events.append(
                    (w_id, tid, p_hash, "delivered", 0, None, w_ts, w_ts + timedelta(seconds=1))
                )

    digest = compute_dataset_sha256(
        tenants, usage_events, webhook_events, billing_holds, billing_ledger
    )
    return {
        "seed": seed,
        "tenants": tenants,
        "usage_events": usage_events,
        "webhook_events": webhook_events,
        "billing_holds": billing_holds,
        "billing_ledger": billing_ledger,
        "reconcile_checkpoints": checkpoints,
        "dataset_sha256": digest,
    }


def compute_dataset_sha256(
    tenants: list[tuple[Any, ...]],
    usage_events: list[tuple[Any, ...]],
    webhook_events: list[tuple[Any, ...]],
    billing_holds: list[tuple[Any, ...]],
    billing_ledger: list[tuple[Any, ...]],
) -> str:
    """Compute canonical SHA-256 across all deterministic seeded records."""
    hasher = hashlib.sha256()
    for section, rows in (
        ("tenants", tenants),
        ("usage_events", usage_events),
        ("webhook_events", webhook_events),
        ("billing_holds", billing_holds),
        ("billing_ledger", billing_ledger),
    ):
        hasher.update(f"[{section}:{len(rows)}]\n".encode())
        for row in rows:
            norm = [v.isoformat() if isinstance(v, datetime) else v for v in row]
            hasher.update((json.dumps(norm, separators=(",", ":")) + "\n").encode())
    return hasher.hexdigest()


async def seed_database(
    admin_dsn: str | None = None,
    reset: bool = True,
    schema_path: Path | None = None,
) -> dict[str, Any]:
    """Apply schema (if requested) and load deterministic seed=516989 rows into Postgres."""
    dsn = admin_dsn or os.environ.get("ADMIN_DATABASE_URL", DEFAULT_ADMIN_DSN)
    data = build_synthetic_fixture(SEED)

    conn = await asyncpg.connect(dsn)
    try:
        if schema_path is not None:
            await conn.execute(schema_path.read_text(encoding="utf-8"))
        if reset:
            await conn.execute(
                "TRUNCATE TABLE dlq_entries, webhook_events, usage_events, "
                "billing_holds, billing_ledger, reconcile_checkpoints, tenants "
                "RESTART IDENTITY CASCADE"
            )
        for tbl in (
            "tenants", "reconcile_checkpoints", "billing_holds",
            "billing_ledger", "usage_events", "webhook_events",
        ):
            await conn.copy_records_to_table(
                tbl, records=data[tbl], columns=TABLE_COLUMNS[tbl]
            )
        await conn.execute(
            "ANALYZE tenants, reconcile_checkpoints, billing_holds, "
            "billing_ledger, usage_events, webhook_events, dlq_entries"
        )
    finally:
        await conn.close()

    return {
        "seed": SEED,
        "tenants": len(data["tenants"]),
        "usage_events": len(data["usage_events"]),
        "webhook_events": len(data["webhook_events"]),
        "noisy_storm_events": NOISY_STORM_COUNT,
        "orphaned_holds": len(data["billing_holds"]),
        "dataset_sha256": data["dataset_sha256"],
    }


def main() -> int:
    schema = Path(__file__).resolve().parent / "db" / "schema.sql"
    summary = asyncio.run(seed_database(reset=True, schema_path=schema))
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
