# SPDX-License-Identifier: MIT
"""Fairness scheduler abstractions for webhook dispatch (M1 baseline: naive FIFO passthrough)."""

from __future__ import annotations

from typing import Any


class FairScheduler:
    """BASELINE BUG: grants unbounded slots without per-tenant token buckets or weights."""

    def __init__(self, base_refill_per_sec: float = 40.0) -> None:
        self.base_refill_per_sec = base_refill_per_sec

    def slots_for_tenant(self, tenant_id: str, weight: int, now: float) -> int:
        _ = (tenant_id, weight, now)
        return 50

    def select_round(
        self,
        queues: dict[str, list[dict[str, Any]]],
        tenant_urls: dict[str, str],
        max_events: int,
    ) -> list[tuple[dict[str, Any], str]]:
        selected: list[tuple[dict[str, Any], str]] = []
        for tid, jobs in queues.items():
            for job in jobs:
                if len(selected) >= max_events:
                    return selected
                selected.append((job, tenant_urls[tid]))
        return selected
