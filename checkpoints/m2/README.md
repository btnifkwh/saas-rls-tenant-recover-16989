# Checkpoint M2: FORCE ROW LEVEL SECURITY & Transaction-Local `TenantPool`

Applies `m2.patch` (with `m2_rls.sql` DDL) in an isolated workspace copy and verifies M1 determinism plus M2 RLS catalog enforcement, 2,400 concurrent cross-tenant probes with 0 leaks, recycled pool connection hygiene, and rollback safety.
