# SPDX-License-Identifier: MIT
"""Pydantic API schemas and domain records for multi-tenant SaaS recovery."""

from __future__ import annotations

from pydantic import BaseModel, Field


class WebhookEnqueueRequest(BaseModel):
    event_id: str = Field(..., min_length=3, max_length=128)
    payload_hash: str = Field(..., min_length=4, max_length=128)


class WebhookRecord(BaseModel):
    event_id: str
    tenant_id: str
    payload_hash: str
    status: str
    retry_count: int


class UsageRecord(BaseModel):
    event_id: str
    tenant_id: str
    seq_no: int
    event_type: str
    amount_cents: int
    reconciled: bool


class TenantSummary(BaseModel):
    tenant_id: str
    tier: str
    tier_weight: int
    monthly_quota_units: int
    opening_balance_cents: int
    credit_balance_cents: int
    status: str
    quarantine_reason: str | None = None
    downgrade_pending: bool


class DispatchStats(BaseModel):
    delivered: int
    retried: int
    dead_lettered: int
    quarantined_tenants: list[str]
    per_tenant_delivered: dict[str, int]


class ReconcileResult(BaseModel):
    tenants_processed: int
    events_applied: int
    orphans_released: int
    total_drift_cents: int
    negative_balance_tenants: list[str]


class GateCheckResult(BaseModel):
    rls_isolated: bool
    dlq_drained: bool
    quota_parity: bool
    rls_details: dict[str, object]
    dlq_pending_count: int
    billing_drift_cents: int
    unreconciled_events: int
    orphaned_holds: int


class RecoveryResponse(BaseModel):
    tenant_id: str
    status: str
    recovered: bool
    failed_gates: list[str]
    gates: GateCheckResult
