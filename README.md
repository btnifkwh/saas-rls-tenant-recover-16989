# saas_rls_tenant_recover_16989

Offline Harbor Ultra Long Horizon benchmark environment (B4 Multi-Tenant SaaS Fault Diagnosis & Recovery, Expert) reproducing and verifying four coupled operational failures in a 2-container FastAPI + PostgreSQL 16 webhook delivery and usage-metering control plane (`seed=516989`, 40 tenants, 15,000 usage events, 11,200 webhook events including a 10,000-event noisy-neighbor retry flood).

## Coupled Faults & Recovery Invariants

1. Pooled PostgreSQL RLS bleed (`environment/db/schema.sql`, `environment/app/tenant_pool.py`): enforce `FORCE ROW LEVEL SECURITY` on all 6 tenant tables owned by `saas_app` (`NOBYPASSRLS`) and transaction-local `SET LOCAL` context with clean connection reset (`0` cross-tenant reads across `2,400` concurrent probes).
2. Noisy-neighbor webhook starvation (`environment/app/fair_scheduler.py`, `environment/app/dispatch_worker.py`): enforce weighted token-bucket or DRR tier fairness + retry cap + lossless DLQ quarantine (`<120ms` healthy peer p95 under 10k storm, `10,000/10,000` storm events preserved in `dlq_entries`).
3. Crash-consistent billing reconciliation (`environment/app/billing_sql.py`, `environment/app/billing_reconciler.py`): add unique ledger idempotency key, `SELECT ... FOR UPDATE` checkpointing, and orphan hold release (`$0.00` drift across `15,000` events after mid-batch process termination and replay, `0` negative balances).
4. Gated quarantine restore (`environment/app/recovery_gates.py`, `environment/app/recovery_api.py`): `POST /api/v1/admin/tenants/{id}/recover` verifies live RLS isolation, drained DLQ, and `$0.00` quota parity before lifting quarantine (`HTTP 409` otherwise, `HTTP 200` when all three gates clear).

## Quick Verification

Lightweight repository self-check (no Docker required):

```bash
sha256sum -c audit/SHA256SUMS
git apply --check solution/reference.patch
git apply --check solution/alt_impl.patch
python3 audit/verify_milestones.py . --require-all-milestones-traced
```

Full offline Docker Compose verification (AC1-AC6):

```bash
bash audit/verify_all.sh
```

## Layout

- `task.yaml`, `task.toml`, `instruction.md`: Harbor task metadata and self-contained specification.
- `Dockerfile`, `docker-compose.yml`, `requirements.txt`, `requirements.lock`, `pyproject.toml`: offline 2-container build (`python:3.12-slim` + `postgres:16-alpine`, internal bridge only, `<=1.5 GB` RAM, zero copyleft).
- `environment/`: broken baseline control plane (`db/schema.sql`, `seed_tenants.py`, `app/`).
- `solution/`: `solve.sh`, `reference.patch` (Oracle #1), and `alt_impl.patch` (Oracle #2).
- `tests/`: `test_outputs.py`, `test_anti_cheat.py`, `conftest.py`, `golden_oracle.py`, `storm_billing_helpers.py`.
- `milestones/`, `checkpoints/m1..m4/`, `trace.jsonl`: acyclic DAG, live-replayed checkpoints, and trace log.
- `audit/`: reproducibility, nop/oracle/alt/negative-control logs, 24-mutant report, isolated trial log, anti-cheat audit, SPDX inventory, compliance scan, and `SHA256SUMS`.
