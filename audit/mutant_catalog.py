# SPDX-License-Identifier: MIT
"""Catalog of 24 targeted domain/AST mutants across M2-M4 for AC3 mutation testing."""

from __future__ import annotations

from dataclasses import dataclass

T_M2 = "test_m2_force_rls_2400_concurrent_probes_and_pool_hygiene"
T_M3 = "test_m3_fair_dispatch_slo_weighted_share_and_lossless_dlq"
T_M4_BILL = "test_m4_crash_consistent_billing_sigkill_replay_and_parity"
T_M4_REC = "test_m4_gated_quarantine_restore_409_to_200_lifecycle"
T_AC_RLS = "test_anti_cheat_rls_tamper_blocks_recovery"


@dataclass(frozen=True)
class MutantSpec:
    mutant_id: str
    module: str
    rel_path: str
    description: str
    old_snippet: str
    new_snippet: str
    pytest_expr: str


MUTANTS: tuple[MutantSpec, ...] = (
    MutantSpec(
        "M2_01_drop_force_rls_webhooks", "m2_rls", "db/schema.sql",
        "Removes FORCE ROW LEVEL SECURITY on webhook_events.",
        "ALTER TABLE webhook_events FORCE ROW LEVEL SECURITY;",
        "-- mutant: removed FORCE RLS on webhook_events", T_M2,
    ),
    MutantSpec(
        "M2_02_drop_force_rls_usage", "m2_rls", "db/schema.sql",
        "Removes FORCE ROW LEVEL SECURITY on usage_events.",
        "ALTER TABLE usage_events FORCE ROW LEVEL SECURITY;",
        "-- mutant: removed FORCE RLS on usage_events", T_M2,
    ),
    MutantSpec(
        "M2_03_drop_force_rls_ledger", "m2_rls", "db/schema.sql",
        "Removes FORCE ROW LEVEL SECURITY on billing_ledger.",
        "ALTER TABLE billing_ledger FORCE ROW LEVEL SECURITY;",
        "-- mutant: removed FORCE RLS on billing_ledger", T_M2,
    ),
    MutantSpec(
        "M2_04_session_set_config_bleed", "m2_rls", "app/tenant_pool.py",
        "Reverts set_config(..., true) to session-level false causing pool bleed.",
        'await conn.execute("SELECT set_config(\'app.tenant_id\', $1, true)", tenant_id)',
        'await conn.execute("SELECT set_config(\'app.tenant_id\', $1, false)", tenant_id)',
        T_M2,
    ),
    MutantSpec(
        "M2_05_skip_tenant_context_setting", "m2_rls", "app/tenant_pool.py",
        "Omits setting app.tenant_id inside tenant_transaction.",
        'await conn.execute("SELECT set_config(\'app.tenant_id\', $1, true)", tenant_id)',
        "pass", T_M2,
    ),
    MutantSpec(
        "M2_06_hardcode_single_tenant_context", "m2_rls", "app/tenant_pool.py",
        "Pins RLS tenant context to a single fixed tenant ID.",
        'await conn.execute("SELECT set_config(\'app.tenant_id\', $1, true)", tenant_id)',
        'await conn.execute("SELECT set_config(\'app.tenant_id\', $1, true)", "tnt_0001")',
        T_M2,
    ),
    MutantSpec(
        "M3_01_unweighted_equal_slots", "m3_dispatch", "app/fair_scheduler.py",
        "Ignores tenant tier_weight and caps every tenant to 1 slot.",
        "return self._get_bucket(tenant_id, weight, now).available_slots(weight)",
        "return min(1, self._get_bucket(tenant_id, 1, now).available_slots(1))", T_M3,
    ),
    MutantSpec(
        "M3_02_unbounded_retry_cap", "m3_dispatch", "app/dispatch_worker.py",
        "Raises retry cap to 9999 so failing storm events never dead-letter.",
        "if new_retry < self.settings.dispatch_max_retries:",
        "if new_retry < 9999:", T_M3,
    ),
    MutantSpec(
        "M3_03_skip_dlq_threshold", "m3_dispatch", "app/dispatch_worker.py",
        "Raises quarantine DLQ threshold to 999999 so storm never quarantines.",
        "if dlq_pending >= self.settings.quarantine_dlq_threshold:",
        "if dlq_pending >= 999_999:", T_M3,
    ),
    MutantSpec(
        "M3_04_skip_bulk_quarantine_dlq", "m3_dispatch", "app/dispatch_worker.py",
        "Skips bulk-routing remaining storm events into dlq_entries on quarantine.",
        "await conn.fetchval(\n                            SQL_BULK_QUARANTINE_DLQ, "
        "self.settings.dispatch_max_retries\n                        )",
        "0", T_M3,
    ),
    MutantSpec(
        "M3_05_skip_quarantine_status_update", "m3_dispatch", "app/dispatch_worker.py",
        "Leaves noisy tenant status='active' instead of marking quarantined.",
        "UPDATE tenants SET status = 'quarantined',",
        "UPDATE tenants SET status = 'active',", T_M3,
    ),
    MutantSpec(
        "M3_06_invert_tier_weights", "m3_dispatch", "app/fair_scheduler.py",
        "Inverts tier weight calculation so starter out-schedules enterprise.",
        "return min(int(self.tokens), weight)",
        "return max(1, 5 - weight)",
        T_M3,
    ),
    MutantSpec(
        "M4_01_skip_orphan_hold_release", "m4_billing", "app/billing_reconciler.py",
        "Skips releasing pre-crash orphaned downgrade holds.",
        "orphans_released = await self._release_orphaned_holds(tenant_id)",
        "orphans_released = 0", T_M4_BILL,
    ),
    MutantSpec(
        "M4_02_invert_meter_charge_sign", "m4_billing", "app/billing_sql.py",
        "Credits meter_charge instead of debiting it.",
        "return -int(amount_cents)", "return int(amount_cents)", T_M4_BILL,
    ),
    MutantSpec(
        "M4_03_non_idempotent_key_on_replay", "m4_billing", "app/billing_reconciler.py",
        "Varies idempotency_key by cursor so checkpoint rewind double-charges.",
        'f"evt:{ev[\'event_id\']}",', 'f"evt:{ev[\'event_id\']}:{cursor}",', T_M4_BILL,
    ),
    MutantSpec(
        "M4_04_skip_downgrade_finalization", "m4_billing", "app/billing_reconciler.py",
        "Leaves downgrade_pending=TRUE after reconciling all usage events.",
        "await conn.execute(SQL_FINALIZE_DOWNGRADE, tenant_id)", "pass", T_M4_BILL,
    ),
    MutantSpec(
        "M4_05_skip_stream_hold_release", "m4_billing", "app/billing_reconciler.py",
        "Fails to mark in-stream billing_holds as released on hold_release.",
        "await conn.execute(SQL_RELEASE_HOLD, hold_ref)", "pass", T_M4_BILL,
    ),
    MutantSpec(
        "M4_06_skip_mark_events_reconciled", "m4_billing", "app/billing_reconciler.py",
        "Leaves usage_events.reconciled=FALSE after ledger insertion.",
        '"UPDATE usage_events SET reconciled = TRUE WHERE seq_no > $1 AND seq_no <= $2",',
        '"UPDATE usage_events SET reconciled = FALSE WHERE seq_no > $1 AND seq_no <= $2",',
        T_M4_BILL,
    ),
    MutantSpec(
        "M4_07_bypass_dlq_gate", "m4_recovery", "app/recovery_gates.py",
        "Hardcodes dlq_drained=True even when DLQ rows remain pending.",
        "dlq_drained = dlq_pending == 0", "dlq_drained = True", T_M4_REC,
    ),
    MutantSpec(
        "M4_08_bypass_quota_parity_gate", "m4_recovery", "app/recovery_gates.py",
        "Ignores billing drift and unreconciled events in quota_parity gate.",
        "and drift_cents == 0", "or True", T_M4_REC,
    ),
    MutantSpec(
        "M4_09_bypass_rls_gate", "m4_recovery", "app/recovery_gates.py",
        "Hardcodes rls_isolated=True even when FORCE RLS is disabled.",
        'rls_isolated = bool(catalog["all_enforced"] and cross_leaks == 0 and hygiene["clean"])',
        "rls_isolated = True", T_AC_RLS,
    ),
    MutantSpec(
        "M4_10_return_200_on_failed_gates", "m4_recovery", "app/recovery_api.py",
        "Returns HTTP 200 instead of 409 Conflict when safety gates fail.",
        "return JSONResponse(status_code=409, content=resp.model_dump())",
        "return JSONResponse(status_code=200, content=resp.model_dump())", T_M4_REC,
    ),
    MutantSpec(
        "M4_11_skip_tenant_reactivation", "m4_recovery", "app/recovery_api.py",
        "Returns 200 without updating tenants.status back to active.",
        "SET status = 'active', quarantine_reason = NULL, updated_at = NOW()",
        "SET quarantine_reason = NULL, updated_at = NOW()", T_M4_REC,
    ),
    MutantSpec(
        "M4_12_skip_dlq_drain_timestamp", "m4_recovery", "app/recovery_api.py",
        "Fails to stamp drained_at during POST /dlq/drain.",
        "SET drained_at = NOW(), drain_disposition = 'archived_acknowledged'",
        "SET drain_disposition = 'archived_acknowledged'", T_M4_REC,
    ),
)
