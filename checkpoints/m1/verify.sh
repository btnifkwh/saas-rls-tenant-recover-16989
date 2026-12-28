#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Checkpoint M1 verifier: validates seed=516989 determinism and reproduces baseline RLS bleed.

set -euo pipefail

PROJECT="${COMPOSE_PROJECT_NAME:-ch16989}"
docker compose -p "${PROJECT}" up -d --wait db >/dev/null
docker compose -p "${PROJECT}" run --rm -T grader bash -c '
set -euo pipefail
pytest -q -o cache_dir=/tmp/pytest_cache /tests/test_outputs.py -k "test_m1_"
python3 - <<PY
import asyncio
from app.tenant_pool import TenantPool

async def _check() -> None:
    pool = TenantPool()
    await pool.start()
    try:
        cat = await pool.verify_rls_catalog()
        assert cat["all_enforced"] is False, "M1 baseline must start without FORCE RLS"
        rows = await pool.fetch_tenant_webhooks("tnt_0001", limit=50)
        foreign = [r for r in rows if r["tenant_id"] != "tnt_0001"]
        hygiene = await pool.probe_raw_connection_hygiene()
        assert foreign or not hygiene["clean"], "M1 baseline must reproduce pooled RLS bleed"
        print("M1 boundary check OK: seed=516989 deterministic + pooled RLS bleed reproduced")
    finally:
        await pool.close()

asyncio.run(_check())
PY
'
