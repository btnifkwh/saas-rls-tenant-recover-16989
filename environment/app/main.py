# SPDX-License-Identifier: MIT
"""FastAPI entrypoint wiring multi-tenant RLS pool, dispatcher, reconciler, and recovery API."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.billing_reconciler import BillingReconciler
from app.config import Settings
from app.dispatch_worker import DispatchWorker
from app.recovery_api import router as recovery_router
from app.tenant_pool import TenantPool
from app.webhook_sink import OfflineWebhookSink


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or Settings.from_env()
    pool = TenantPool(cfg)
    sink = OfflineWebhookSink()
    worker = DispatchWorker(pool, sink, cfg)
    reconciler = BillingReconciler(pool, cfg)
    autostart = os.environ.get("DISPATCH_AUTOSTART", "0") == "1"

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        await pool.start()
        app_instance.state.settings = cfg
        app_instance.state.pool = pool
        app_instance.state.sink = sink
        app_instance.state.worker = worker
        app_instance.state.reconciler = reconciler
        if autostart:
            await worker.start()
        try:
            yield
        finally:
            await worker.stop()
            await pool.close()

    app_instance = FastAPI(
        title="Multi-Tenant SaaS Recovery Control Plane",
        version="1.0.0",
        lifespan=lifespan,
    )
    app_instance.include_router(recovery_router)

    @app_instance.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return app_instance


app = create_app()
