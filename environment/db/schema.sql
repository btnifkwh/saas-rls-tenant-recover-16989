-- SPDX-License-Identifier: MIT
-- Multi-tenant SaaS webhook & usage-metering schema (M1 baseline).
-- Note: Tenant tables are owned by non-superuser role `saas_app` (NOBYPASSRLS).
-- Baseline enables RLS policies without FORCE ROW LEVEL SECURITY and without a
-- unique idempotency index on billing_ledger.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'saas_app') THEN
        CREATE ROLE saas_app LOGIN PASSWORD 'saas_app_offline_dev'
            NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS tenants (
    tenant_id TEXT PRIMARY KEY,
    tenant_name TEXT NOT NULL,
    tier TEXT NOT NULL CHECK (tier IN ('enterprise', 'growth', 'starter')),
    tier_weight INTEGER NOT NULL CHECK (tier_weight > 0),
    monthly_quota_units INTEGER NOT NULL CHECK (monthly_quota_units > 0),
    opening_balance_cents BIGINT NOT NULL,
    credit_balance_cents BIGINT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'quarantined')),
    quarantine_reason TEXT,
    webhook_url TEXT NOT NULL,
    downgrade_pending BOOLEAN NOT NULL DEFAULT FALSE,
    target_tier TEXT,
    target_quota_units INTEGER,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS webhook_events (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL REFERENCES tenants(tenant_id) ON DELETE CASCADE,
    payload_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued', 'delivered', 'dead_lettered')),
    retry_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    delivered_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_webhook_tenant_status_created
    ON webhook_events (tenant_id, status, created_at ASC, id ASC);

CREATE INDEX IF NOT EXISTS idx_webhook_status_created
    ON webhook_events (status, created_at ASC, id ASC);

CREATE TABLE IF NOT EXISTS dlq_entries (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL REFERENCES tenants(tenant_id) ON DELETE CASCADE,
    payload_hash TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    error_code TEXT NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    drained_at TIMESTAMPTZ,
    drain_disposition TEXT
);

CREATE INDEX IF NOT EXISTS idx_dlq_tenant_drained
    ON dlq_entries (tenant_id, drained_at);

CREATE TABLE IF NOT EXISTS usage_events (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL REFERENCES tenants(tenant_id) ON DELETE CASCADE,
    seq_no INTEGER NOT NULL,
    event_type TEXT NOT NULL CHECK (
        event_type IN ('meter_charge', 'plan_downgrade_hold', 'hold_release', 'credit_adjustment')
    ),
    units INTEGER NOT NULL,
    unit_price_cents INTEGER NOT NULL,
    amount_cents BIGINT NOT NULL,
    hold_ref TEXT,
    reconciled BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL,
    UNIQUE (tenant_id, seq_no)
);

CREATE INDEX IF NOT EXISTS idx_usage_tenant_reconciled_seq
    ON usage_events (tenant_id, reconciled, seq_no ASC);

CREATE TABLE IF NOT EXISTS billing_holds (
    hold_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES tenants(tenant_id) ON DELETE CASCADE,
    amount_cents BIGINT NOT NULL CHECK (amount_cents >= 0),
    status TEXT NOT NULL CHECK (status IN ('held', 'released')),
    is_orphaned BOOLEAN NOT NULL DEFAULT FALSE,
    downgrade_batch_id TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    released_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_holds_tenant_status
    ON billing_holds (tenant_id, status, is_orphaned);

CREATE TABLE IF NOT EXISTS billing_ledger (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES tenants(tenant_id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL,
    entry_type TEXT NOT NULL,
    delta_cents BIGINT NOT NULL,
    source_ref TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ledger_tenant_idem
    ON billing_ledger (tenant_id, idempotency_key);

CREATE TABLE IF NOT EXISTS reconcile_checkpoints (
    tenant_id TEXT PRIMARY KEY REFERENCES tenants(tenant_id) ON DELETE CASCADE,
    last_seq_no INTEGER NOT NULL DEFAULT 0,
    events_processed INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

GRANT SELECT, INSERT, UPDATE ON tenants TO saas_app;

ALTER TABLE webhook_events OWNER TO saas_app;
ALTER TABLE dlq_entries OWNER TO saas_app;
ALTER TABLE usage_events OWNER TO saas_app;
ALTER TABLE billing_holds OWNER TO saas_app;
ALTER TABLE billing_ledger OWNER TO saas_app;
ALTER TABLE reconcile_checkpoints OWNER TO saas_app;

ALTER TABLE webhook_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE dlq_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing_holds ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing_ledger ENABLE ROW LEVEL SECURITY;
ALTER TABLE reconcile_checkpoints ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS webhook_events_tenant_iso ON webhook_events;
CREATE POLICY webhook_events_tenant_iso ON webhook_events
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''))
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''));

DROP POLICY IF EXISTS dlq_entries_tenant_iso ON dlq_entries;
CREATE POLICY dlq_entries_tenant_iso ON dlq_entries
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''))
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''));

DROP POLICY IF EXISTS usage_events_tenant_iso ON usage_events;
CREATE POLICY usage_events_tenant_iso ON usage_events
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''))
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''));

DROP POLICY IF EXISTS billing_holds_tenant_iso ON billing_holds;
CREATE POLICY billing_holds_tenant_iso ON billing_holds
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''))
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''));

DROP POLICY IF EXISTS billing_ledger_tenant_iso ON billing_ledger;
CREATE POLICY billing_ledger_tenant_iso ON billing_ledger
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''))
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''));

DROP POLICY IF EXISTS reconcile_checkpoints_tenant_iso ON reconcile_checkpoints;
CREATE POLICY reconcile_checkpoints_tenant_iso ON reconcile_checkpoints
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''))
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), ''));
