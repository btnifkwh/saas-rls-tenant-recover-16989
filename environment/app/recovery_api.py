# SPDX-License-Identifier: MIT
"""FastAPI routes for tenant operations and quarantine recovery (M1 baseline)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from app.billing_reconciler import BillingReconciler
from app.dispatch_worker import DispatchWorker
from app.models import (
    DispatchStats,
    ReconcileResult,
    RecoveryResponse,
    TenantSummary,
    UsageRecord,
    WebhookEnqueueRequest,
    WebhookRecord,
)
from app.recovery_gates import evaluate_recovery_gates
from app.tenant_pool import TenantPool

router = APIRouter()


def _pool(request: Request) -> TenantPool:
    return request.app.state.pool


def _worker(request: Request) -> DispatchWorker:
    return request.app.state.worker


def _reconciler(request: Request) -> BillingReconciler:
    return request.app.state.reconciler


@router.get("/api/v1/tenants/{tenant_id}", response_model=TenantSummary)
async def get_tenant(tenant_id: str, request: Request) -> TenantSummary:
    async with _pool(request).directory_connection() as conn:
        row = await conn.fetchrow(
            """
            SELECT tenant_id, tier, tier_weight, monthly_quota_units,
                   opening_balance_cents, credit_balance_cents,
                   status, quarantine_reason, downgrade_pending
            FROM tenants
            WHERE tenant_id = $1
            """,
            tenant_id,
        )
    if row is None:
        raise HTTPException(status_code=404, detail=f"Tenant not found: {tenant_id}")
    return TenantSummary(**dict(row))


@router.get("/api/v1/tenants/{tenant_id}/webhooks", response_model=list[WebhookRecord])
async def list_tenant_webhooks(
    tenant_id: str, request: Request, limit: int = 50
) -> list[WebhookRecord]:
    rows = await _pool(request).fetch_tenant_webhooks(tenant_id, limit=limit)
    return [WebhookRecord(**r) for r in rows]


@router.post(
    "/api/v1/tenants/{tenant_id}/webhooks",
    response_model=WebhookRecord,
    status_code=201,
)
async def enqueue_webhook(
    tenant_id: str, body: WebhookEnqueueRequest, request: Request
) -> WebhookRecord:
    async with _pool(request).tenant_transaction(tenant_id) as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO webhook_events (
                event_id, tenant_id, payload_hash, status, retry_count, created_at
            )
            VALUES ($1, $2, $3, 'queued', 0, $4)
            RETURNING event_id, tenant_id, payload_hash, status, retry_count
            """,
            body.event_id,
            tenant_id,
            body.payload_hash,
            datetime.now(UTC),
        )
    _worker(request).notify_queued(tenant_id)
    return WebhookRecord(**dict(row))


@router.get("/api/v1/tenants/{tenant_id}/webhooks/{event_id}", response_model=WebhookRecord)
async def get_tenant_webhook(tenant_id: str, event_id: str, request: Request) -> WebhookRecord:
    async with _pool(request).tenant_transaction(tenant_id) as conn:
        row = await conn.fetchrow(
            """
            SELECT event_id, tenant_id, payload_hash, status, retry_count
            FROM webhook_events
            WHERE event_id = $1
            """,
            event_id,
        )
    if row is None:
        raise HTTPException(status_code=404, detail=f"Webhook event not found: {event_id}")
    return WebhookRecord(**dict(row))


@router.get("/api/v1/tenants/{tenant_id}/usage", response_model=list[UsageRecord])
async def list_tenant_usage(
    tenant_id: str, request: Request, limit: int = 50
) -> list[UsageRecord]:
    rows = await _pool(request).fetch_tenant_usage(tenant_id, limit=limit)
    return [UsageRecord(**r) for r in rows]


@router.post("/api/v1/admin/dispatch/run", response_model=DispatchStats)
async def run_dispatch_cycle(request: Request, max_events: int = 100) -> DispatchStats:
    return await _worker(request).run_cycle(max_events=max_events)


@router.post("/api/v1/admin/tenants/{tenant_id}/dlq/drain")
async def drain_tenant_dlq(tenant_id: str, request: Request) -> dict[str, Any]:
    """Acknowledge and mark pending DLQ entries as drained without deleting audit history."""
    async with _pool(request).tenant_transaction(tenant_id) as conn:
        rows = await conn.fetch(
            """
            UPDATE dlq_entries
            SET drained_at = NOW(), drain_disposition = 'archived_acknowledged'
            WHERE tenant_id = $1 AND drained_at IS NULL
            RETURNING event_id
            """,
            tenant_id,
        )
        pending = await conn.fetchval(
            "SELECT COUNT(*) FROM dlq_entries WHERE tenant_id = $1 AND drained_at IS NULL",
            tenant_id,
        )
    return {
        "tenant_id": tenant_id,
        "drained_count": len(rows),
        "remaining_pending": int(pending or 0),
    }


@router.post("/api/v1/admin/billing/reconcile", response_model=ReconcileResult)
async def trigger_billing_reconcile(
    request: Request, batch_size: int | None = None
) -> ReconcileResult:
    return await _reconciler(request).reconcile_all(batch_size=batch_size)


@router.post("/api/v1/admin/tenants/{tenant_id}/recover")
async def recover_tenant(tenant_id: str, request: Request) -> JSONResponse:
    """BASELINE BUG: blindly lifts quarantine with HTTP 200 without enforcing gate checks."""
    pool = _pool(request)
    _, gates = await evaluate_recovery_gates(pool, tenant_id)
    async with pool.directory_connection() as conn:
        await conn.execute(
            """
            UPDATE tenants
            SET status = 'active', quarantine_reason = NULL, updated_at = NOW()
            WHERE tenant_id = $1
            """,
            tenant_id,
        )
    resp = RecoveryResponse(
        tenant_id=tenant_id,
        status="active",
        recovered=True,
        failed_gates=[],
        gates=gates,
    )
    return JSONResponse(status_code=200, content=resp.model_dump())
