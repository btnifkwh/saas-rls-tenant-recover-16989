# Checkpoint M1: Broken Multi-Tenant Baseline & Deterministic Seed=516989

Verifies that `seed=516989` deterministically populates 40 tenants, 15,000 `usage_events`, 11,200 `webhook_events` (10,000 noisy storm retries), and 8 orphaned downgrade holds, and confirms the baseline reproduces pooled RLS context bleed (missing `FORCE ROW LEVEL SECURITY` and dirty session `app.tenant_id`).
