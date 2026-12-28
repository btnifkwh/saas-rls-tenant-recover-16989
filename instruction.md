# Task: Multi-Tenant SaaS RLS Isolation, Fair Dispatch, Billing Replay & Quarantine Recovery (`saas_rls_tenant_recover_16989`)

## Incident Summary

You are diagnosing and recovering a multi-tenant B2B webhook delivery and usage-metering control plane (`environment/app/` + `environment/db/schema.sql`, PostgreSQL 16 + FastAPI + `asyncpg`). The production cluster serves 40 tenants (`seed=516989`, 15,000 usage events, 11,200 webhook events including a 10,000-event retry flood from a degraded tenant endpoint).

Four coupled operational failures are currently active across the codebase:

1. **Pooled PostgreSQL RLS tenant context bleed (`environment/db/schema.sql`, `environment/app/tenant_pool.py`)**:
   - The six tenant-scoped tables (`webhook_events`, `dlq_entries`, `usage_events`, `billing_holds`, `billing_ledger`, `reconcile_checkpoints`) are owned by the non-superuser runtime role `saas_app` (`NOBYPASSRLS`) and have `ENABLE ROW LEVEL SECURITY` policies matching `current_setting('app.tenant_id', true)`, **but omit `FORCE ROW LEVEL SECURITY`**. Because `saas_app` owns the tables, PostgreSQL bypasses RLS for the owner until `FORCE ROW LEVEL SECURITY` is applied on all six tables.
   - `TenantPool.tenant_transaction(tenant_id)` currently executes session-scoped `set_config('app.tenant_id', $1, false)` outside a transaction and without resetting session state on release or rollback. Reused connections bleed the previous tenant's GUC setting to subsequent callers.

2. **Noisy-neighbor webhook retry starvation (`environment/app/dispatch_worker.py`)**:
   - `DispatchWorker.run_cycle()` pulls queued events in a single global FIFO query without per-tenant fairness, retry bounds, or dead-letter quarantine.
   - Once `FORCE ROW LEVEL SECURITY` is enforced, cross-tenant global scans on `webhook_events` fail closed; meanwhile, a failing tenant's 10,000-event retry flood (`offline://fail-503/...`) monopolizes dispatch workers and starves healthy peer tenants past the `120 ms` p95 delivery SLO.

3. **Crash-inconsistent billing & quota-downgrade reconciliation (`environment/db/schema.sql`, `environment/app/billing_reconciler.py`)**:
   - Four tenants experienced a mid-batch plan downgrade crash leaving `billing_holds` with `status = 'held'` and `is_orphaned = TRUE` (their pre-crash debit entries `pre_crash_hold:{hold_id}` are already in `billing_ledger` and deducted from `tenants.credit_balance_cents`).
   - `BillingReconciler.reconcile_tenant()` lacks `SELECT ... FOR UPDATE` row locking, `reconcile_checkpoints` cursor resumption, a unique `(tenant_id, idempotency_key)` constraint on `billing_ledger`, idempotent `ON CONFLICT DO NOTHING` application, orphan hold release, and downgrade finalization. Mid-batch crashes or replays double-charge tenants, leave orphaned holds open, drift from the ledger, and drive starter balances negative.

4. **Ungated tenant quarantine restore (`environment/app/recovery_api.py`)**:
   - `POST /api/v1/admin/tenants/{tenant_id}/recover` currently updates `tenants.status = 'active'` and returns HTTP `200` without verifying tenant isolation, DLQ drain state, or billing parity.

## Required Engineering Fixes & Invariants

### 1. Enforced PostgreSQL RLS & Clean Pooled Context (`schema.sql`, `tenant_pool.py`)
- Apply `ALTER TABLE <table> FORCE ROW LEVEL SECURITY;` on all six tenant-scoped tables (`webhook_events`, `dlq_entries`, `usage_events`, `billing_holds`, `billing_ledger`, `reconcile_checkpoints`).
- Refactor `TenantPool.tenant_transaction(tenant_id)` to validate `tenant_id`, open an explicit database transaction, set transaction-local context (`SET LOCAL app.tenant_id` / `set_config('app.tenant_id', $1, true)`), and guarantee `app.tenant_id` is reset/cleared when returning the connection to the pool (including after exceptions or rollbacks).
- Preserve RLS-only tenant queries in `fetch_tenant_webhooks` and `fetch_tenant_usage` (do not disable RLS or bypass PostgreSQL row policies).
- **SLO**: `0` cross-tenant reads across `2,400` concurrent probes across all 40 tenants; `probe_raw_connection_hygiene()` returns `leaked_tenant_setting is None` and `visible_webhooks_without_context == 0`; `verify_rls_catalog()["all_enforced"]` is `True`.

### 2. Weighted Token-Bucket Fair Dispatch & Lossless DLQ Quarantine (`dispatch_worker.py`)
- Refactor `DispatchWorker` to iterate active tenants (`tenants.status = 'active'`) and query/update each tenant's `webhook_events` and `dlq_entries` strictly inside `TenantPool.tenant_transaction(tenant_id)`. Drop the global non-tenant-prefixed `idx_webhook_status_created` index in `schema.sql` so PostgreSQL uses the tenant-prefixed `idx_webhook_tenant_status_created (tenant_id, status, created_at ASC, id ASC)` index rather than scanning the noisy tenant's backlog under RLS.
- Enforce per-tenant weighted token-bucket (or deficit-weighted fair) rate limiting proportional to `tenants.tier_weight` (`enterprise=4`, `growth=2`, `starter=1`) so a single noisy tenant cannot monopolize worker slots and higher-tier healthy tenants receive proportionally greater dispatch share under contention.
- Cap webhook retries at `settings.dispatch_max_retries` (default `3`). Once an event reaches `max_retries` failures, mark `webhook_events.status = 'dead_lettered'` and insert an audit record into `dlq_entries` (`ON CONFLICT (event_id) DO NOTHING`). **Never delete or silently drop `webhook_events` or `dlq_entries` rows.**
- Once a tenant accumulates `>= settings.quarantine_dlq_threshold` (default `10`) undrained DLQ entries, atomically transition `tenants.status = 'quarantined'` (`quarantine_reason = 'retry_storm_dlq_threshold'`) and route all remaining queued storm events for that tenant into `dlq_entries` (marking `webhook_events.status = 'dead_lettered'`) with zero dropped events.
- **SLO**: Under active 10,000-event retry flood from `tnt_0007`, live healthy peer webhooks deliver at `100%` completion with end-to-end **p95 latency < 120 ms**, noisy tenant is quarantined, and all `10,000` storm events are preserved in `dlq_entries` (`drained_at IS NULL`).

### 3. Crash-Consistent Idempotent Billing Reconciliation (`schema.sql`, `billing_reconciler.py`)
- Add a unique index `uq_billing_ledger_tenant_idem` on `billing_ledger (tenant_id, idempotency_key)` in `schema.sql`.
- Refactor `BillingReconciler.reconcile_tenant(tenant_id, batch_size)` to run in checkpointed RLS-scoped transactions using `SELECT ... FOR UPDATE` on `tenants`, `billing_holds`, and `reconcile_checkpoints`:
  1. Release any orphaned holds (`billing_holds.status = 'held' AND is_orphaned = TRUE`) idempotently with `idempotency_key = f"release_orphan:{hold_id}"` (`delta_cents = +amount_cents`, `status = 'released'`, `released_at = NOW()`).
  2. Process `usage_events` in ordered batches (`seq_no > last_seq_no ORDER BY seq_no ASC LIMIT batch_size`), applying each event at most once via `idempotency_key = f"evt:{event_id}"` and `ON CONFLICT (tenant_id, idempotency_key) DO NOTHING RETURNING delta_cents`:
     - `meter_charge`: `-amount_cents`
     - `plan_downgrade_hold`: `-amount_cents` (record held row in `billing_holds` if `hold_ref` present)
     - `hold_release`: `+amount_cents` (mark referenced `hold_ref` row in `billing_holds` as `released`)
     - `credit_adjustment`: `+amount_cents`
  3. Update `tenants.credit_balance_cents` strictly by the sum of newly inserted `RETURNING delta_cents`, mark batch `usage_events.reconciled = TRUE`, and advance `reconcile_checkpoints.last_seq_no` atomically in the same transaction.
  4. Once all events for a tenant are reconciled and 0 orphaned holds remain, finalize any pending downgrade (`tier = target_tier`, `monthly_quota_units = target_quota_units`, `downgrade_pending = FALSE`).
- **SLO**: Across all 40 tenants and 15,000 usage events, even after mid-batch hard process termination (`SIGKILL`), restart replay, concurrent per-tenant runs, and full re-runs: `$0.00` (`0` cents) drift against both `opening_balance_cents + SUM(billing_ledger.delta_cents)` and `opening_balance_cents + SUM(usage_events signed deltas)`, `0` orphaned holds, `0` unreconciled events, `0` pending downgrades, and `0` negative tenant balances.

### 4. Gated Tenant Quarantine Restore (`recovery_api.py`)
- Refactor `POST /api/v1/admin/tenants/{tenant_id}/recover` to return HTTP `404` for unknown tenants, and otherwise evaluate all three live safety gates before lifting quarantine:
  1. `rls_isolated`: all 6 tenant tables have `ENABLE` + `FORCE ROW LEVEL SECURITY` in `pg_class`, a live tenant-scoped probe sees `0` cross-tenant rows, and `probe_raw_connection_hygiene()["clean"]` is `True`.
  2. `dlq_drained`: `COUNT(*) FROM dlq_entries WHERE drained_at IS NULL` for `tenant_id` equals `0` (operators drain via `POST /api/v1/admin/tenants/{tenant_id}/dlq/drain`, which marks `drained_at = NOW()` without deleting records).
  3. `quota_parity`: `0` unreconciled `usage_events`, `0` open orphaned `billing_holds`, `downgrade_pending = FALSE`, `credit_balance_cents >= 0`, and `0` cents drift against both `billing_ledger` and `usage_events`.
- If any gate fails, keep `tenants.status` unchanged and return **HTTP `409 Conflict`** with `RecoveryResponse` (`recovered: false`, `failed_gates: [...]`, `gates: {...}`).
- Only when all three gates pass, set `tenants.status = 'active', quarantine_reason = NULL` and return **HTTP `200 OK`** (`recovered: true`, `failed_gates: []`).

## Environment & Constraints

- Offline runtime (`python:3.12-slim` + `postgres:16-alpine`), zero external network egress, `<= 1.5 GB` total RAM.
- Do not add external packages; use only the pre-installed zero-copyleft environment dependencies (`fastapi`, `uvicorn`, `pydantic`, `asyncpg`, `pyyaml`, `pytest`, `ruff`, and Python 3.12 stdlib).
- Code must pass `ruff check --config pyproject.toml environment`.
