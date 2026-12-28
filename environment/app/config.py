# SPDX-License-Identifier: MIT
"""Runtime configuration for multi-tenant SaaS recovery control plane."""

from __future__ import annotations

import os
from dataclasses import dataclass

RLS_TENANT_TABLES: tuple[str, ...] = (
    "webhook_events",
    "dlq_entries",
    "usage_events",
    "billing_holds",
    "billing_ledger",
    "reconcile_checkpoints",
)


@dataclass(frozen=True)
class Settings:
    app_dsn: str
    admin_dsn: str
    pool_min_size: int
    pool_max_size: int
    dispatch_max_retries: int
    quarantine_dlq_threshold: int
    dispatch_workers: int
    token_refill_per_sec: float
    reconcile_batch_size: int

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            app_dsn=os.environ.get(
                "DATABASE_URL",
                "postgresql://saas_app:saas_app_offline_dev@db:5432/saas_rls_lab",
            ),
            admin_dsn=os.environ.get(
                "ADMIN_DATABASE_URL",
                "postgresql://saas_admin:saas_admin_offline_dev@db:5432/saas_rls_lab",
            ),
            pool_min_size=int(os.environ.get("POOL_MIN_SIZE", "12")),
            pool_max_size=int(os.environ.get("POOL_MAX_SIZE", "24")),
            dispatch_max_retries=int(os.environ.get("DISPATCH_MAX_RETRIES", "3")),
            quarantine_dlq_threshold=int(os.environ.get("QUARANTINE_DLQ_THRESHOLD", "10")),
            dispatch_workers=int(os.environ.get("DISPATCH_WORKERS", "12")),
            token_refill_per_sec=float(os.environ.get("TOKEN_REFILL_PER_SEC", "40.0")),
            reconcile_batch_size=int(os.environ.get("RECONCILE_BATCH_SIZE", "100")),
        )
