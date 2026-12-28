-- SPDX-License-Identifier: MIT
-- Checkpoint M4 SQL migration: unique ledger idempotency key for crash-safe billing replay.

CREATE UNIQUE INDEX IF NOT EXISTS uq_billing_ledger_tenant_idem
    ON billing_ledger (tenant_id, idempotency_key);
