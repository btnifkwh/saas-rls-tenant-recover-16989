# SPDX-License-Identifier: MIT
"""Multi-tenant PostgreSQL connection pool (M1 baseline with pooled RLS context bleed)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import asyncpg

from app.config import RLS_TENANT_TABLES, Settings


class TenantPool:
    """Pooled asyncpg wrapper for non-superuser role `saas_app`."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or Settings.from_env()
        self._pool: asyncpg.Pool | None = None

    @property
    def pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("TenantPool has not been started")
        return self._pool

    async def start(self) -> None:
        if self._pool is None:
            self._pool = await asyncpg.create_pool(
                dsn=self.settings.app_dsn,
                min_size=self.settings.pool_min_size,
                max_size=self.settings.pool_max_size,
                command_timeout=15.0,
            )

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    @asynccontextmanager
    async def directory_connection(self) -> AsyncIterator[asyncpg.Connection]:
        """Acquire a pooled connection for non-RLS catalog/directory lookups."""
        async with self.pool.acquire() as conn:
            yield conn

    @asynccontextmanager
    async def tenant_transaction(self, tenant_id: str) -> AsyncIterator[asyncpg.Connection]:
        """BASELINE BUG: uses session-level set_config(..., false) with no transaction or reset."""
        async with self.pool.acquire() as conn:
            await conn.execute("SELECT set_config('app.tenant_id', $1, false)", tenant_id)
            yield conn

    async def probe_raw_connection_hygiene(self) -> dict[str, Any]:
        """Acquire a pooled connection without setting tenant_id and inspect session bleed."""
        async with self.pool.acquire() as conn:
            leaked_setting = await conn.fetchval(
                "SELECT NULLIF(current_setting('app.tenant_id', true), '')"
            )
            visible_webhooks = await conn.fetchval("SELECT COUNT(*) FROM webhook_events")
            return {
                "leaked_tenant_setting": leaked_setting,
                "visible_webhooks_without_context": int(visible_webhooks or 0),
                "clean": leaked_setting is None and int(visible_webhooks or 0) == 0,
            }

    async def verify_rls_catalog(self) -> dict[str, Any]:
        """Inspect pg_class to verify ENABLE + FORCE ROW LEVEL SECURITY on all tenant tables."""
        async with self.directory_connection() as conn:
            rows = await conn.fetch(
                """
                SELECT relname, relrowsecurity, relforcerowsecurity
                FROM pg_class
                WHERE relname = ANY($1::text[])
                ORDER BY relname ASC
                """,
                list(RLS_TENANT_TABLES),
            )
        tables = {
            row["relname"]: {
                "rls_enabled": bool(row["relrowsecurity"]),
                "rls_forced": bool(row["relforcerowsecurity"]),
            }
            for row in rows
        }
        all_enforced = len(tables) == len(RLS_TENANT_TABLES) and all(
            info["rls_enabled"] and info["rls_forced"] for info in tables.values()
        )
        return {"all_enforced": all_enforced, "tables": tables}

    async def fetch_tenant_webhooks(self, tenant_id: str, limit: int = 50) -> list[dict[str, Any]]:
        """Read tenant webhooks relying strictly on PostgreSQL RLS enforcement."""
        async with self.tenant_transaction(tenant_id) as conn:
            rows = await conn.fetch(
                """
                SELECT event_id, tenant_id, payload_hash, status, retry_count
                FROM webhook_events
                ORDER BY id ASC
                LIMIT $1
                """,
                limit,
            )
        return [dict(row) for row in rows]

    async def fetch_tenant_usage(self, tenant_id: str, limit: int = 50) -> list[dict[str, Any]]:
        """Read tenant usage events relying strictly on PostgreSQL RLS enforcement."""
        async with self.tenant_transaction(tenant_id) as conn:
            rows = await conn.fetch(
                """
                SELECT event_id, tenant_id, seq_no, event_type, amount_cents, reconciled
                FROM usage_events
                ORDER BY seq_no ASC
                LIMIT $1
                """,
                limit,
            )
        return [dict(row) for row in rows]
