# SPDX-License-Identifier: MIT
"""Webhook dispatch worker (M1 baseline: naive FIFO queue starved by noisy neighbor)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from app.config import Settings
from app.models import DispatchStats
from app.tenant_pool import TenantPool
from app.webhook_sink import OfflineWebhookSink


class DispatchWorker:
    """BASELINE BUG: global FIFO dispatch with unbounded retries and zero fairness/DLQ."""

    def __init__(
        self,
        pool: TenantPool,
        sink: OfflineWebhookSink,
        settings: Settings | None = None,
    ) -> None:
        self.pool = pool
        self.sink = sink
        self.settings = settings or pool.settings
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self.delivered_count = 0
        self.retried_count = 0
        self.dead_lettered_count = 0
        self.quarantined_tenants: set[str] = set()
        self.per_tenant_delivered: dict[str, int] = {}

    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop_event.clear()
            self._task = asyncio.create_task(self._background_loop())

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def notify_queued(self, tenant_id: str) -> None:
        """Hint hook for newly enqueued webhooks."""
        _ = tenant_id

    async def _background_loop(self) -> None:
        while not self._stop_event.is_set():
            stats = await self.run_cycle(max_events=25)
            if stats.delivered == 0 and stats.retried == 0 and stats.dead_lettered == 0:
                await asyncio.sleep(0.01)

    async def run_cycle(self, max_events: int = 50) -> DispatchStats:
        """Process queued webhooks in naive global FIFO order without per-tenant fairness."""
        delivered = 0
        retried = 0
        dead_lettered = 0
        per_tenant: dict[str, int] = {}

        async with self.pool.directory_connection() as conn:
            url_rows = await conn.fetch(
                "SELECT tenant_id, webhook_url FROM tenants WHERE status = 'active'"
            )
            urls = {r["tenant_id"]: r["webhook_url"] for r in url_rows}
            jobs = await conn.fetch(
                """
                SELECT id, event_id, tenant_id, payload_hash, retry_count
                FROM webhook_events
                WHERE status = 'queued'
                ORDER BY created_at ASC, id ASC
                LIMIT $1
                """,
                max_events,
            )

        for job in jobs:
            tid = job["tenant_id"]
            url = urls.get(tid)
            if not url:
                continue
            outcome = await self.sink.deliver(url, tid, job["event_id"], job["payload_hash"])
            async with self.pool.tenant_transaction(tid) as conn:
                if outcome.ok:
                    await conn.execute(
                        """
                        UPDATE webhook_events
                        SET status = 'delivered', delivered_at = $1, last_error = NULL
                        WHERE id = $2
                        """,
                        datetime.now(UTC),
                        job["id"],
                    )
                    delivered += 1
                    self.delivered_count += 1
                    per_tenant[tid] = per_tenant.get(tid, 0) + 1
                    self.per_tenant_delivered[tid] = self.per_tenant_delivered.get(tid, 0) + 1
                else:
                    await conn.execute(
                        """
                        UPDATE webhook_events
                        SET retry_count = retry_count + 1, last_error = $1
                        WHERE id = $2
                        """,
                        outcome.error,
                        job["id"],
                    )
                    retried += 1
                    self.retried_count += 1

        return DispatchStats(
            delivered=delivered,
            retried=retried,
            dead_lettered=dead_lettered,
            quarantined_tenants=sorted(self.quarantined_tenants),
            per_tenant_delivered=per_tenant,
        )
