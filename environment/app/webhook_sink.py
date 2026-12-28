# SPDX-License-Identifier: MIT
"""Deterministic offline webhook sink simulating healthy and failing tenant endpoints."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass


@dataclass(frozen=True)
class DeliveryOutcome:
    status_code: int
    ok: bool
    error: str | None
    latency_ms: float


class OfflineWebhookSink:
    """Pure in-process async webhook endpoint simulator (zero external network)."""

    def __init__(
        self,
        healthy_delay_ms: float = 2.0,
        failing_delay_ms: float = 8.0,
    ) -> None:
        self.healthy_delay_ms = healthy_delay_ms
        self.failing_delay_ms = failing_delay_ms
        self.total_attempts = 0
        self.healthy_deliveries = 0
        self.failed_attempts = 0

    async def deliver(
        self,
        webhook_url: str,
        tenant_id: str,
        event_id: str,
        payload_hash: str,
    ) -> DeliveryOutcome:
        """Simulate deterministic HTTP webhook POST based on offline:// URL scheme."""
        _ = (tenant_id, event_id, payload_hash)
        self.total_attempts += 1
        if webhook_url.startswith("offline://fail-503/"):
            await asyncio.sleep(self.failing_delay_ms / 1000.0)
            self.failed_attempts += 1
            return DeliveryOutcome(
                status_code=503,
                ok=False,
                error="upstream_503_timeout",
                latency_ms=self.failing_delay_ms,
            )
        if webhook_url.startswith("offline://ok-200/"):
            await asyncio.sleep(self.healthy_delay_ms / 1000.0)
            self.healthy_deliveries += 1
            return DeliveryOutcome(
                status_code=200,
                ok=True,
                error=None,
                latency_ms=self.healthy_delay_ms,
            )
        await asyncio.sleep(self.failing_delay_ms / 1000.0)
        self.failed_attempts += 1
        return DeliveryOutcome(
            status_code=502,
            ok=False,
            error="unsupported_offline_scheme",
            latency_ms=self.failing_delay_ms,
        )
