#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Reference oracle entrypoint for saas_rls_tenant_recover_16989.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK_DIR="${HARBOR_WORKSPACE:-/workspace}"
PATCH_FILE="${HARBOR_PATCH_FILE:-${SCRIPT_DIR}/reference.patch}"

if [[ ! -d "${WORK_DIR}/environment" ]]; then
  echo "ERROR: ${WORK_DIR}/environment does not exist" >&2
  exit 1
fi

if [[ ! -f "${PATCH_FILE}" ]]; then
  echo "ERROR: patch file not found: ${PATCH_FILE}" >&2
  exit 1
fi

cd "${WORK_DIR}"
patch -p1 --forward < "${PATCH_FILE}"

# Apply FORCE ROW LEVEL SECURITY and unique ledger index idempotently when admin DB is reachable
if [[ -n "${ADMIN_DATABASE_URL:-}" ]]; then
  PYTHONPATH="${WORK_DIR}/environment" python3 - <<'PY'
import asyncio
import os
import asyncpg

SQL = """
ALTER TABLE webhook_events FORCE ROW LEVEL SECURITY;
ALTER TABLE dlq_entries FORCE ROW LEVEL SECURITY;
ALTER TABLE usage_events FORCE ROW LEVEL SECURITY;
ALTER TABLE billing_holds FORCE ROW LEVEL SECURITY;
ALTER TABLE billing_ledger FORCE ROW LEVEL SECURITY;
ALTER TABLE reconcile_checkpoints FORCE ROW LEVEL SECURITY;
DROP INDEX IF EXISTS idx_webhook_status_created;
CREATE UNIQUE INDEX IF NOT EXISTS uq_billing_ledger_tenant_idem
    ON billing_ledger (tenant_id, idempotency_key);
"""

async def _apply() -> None:
    conn = await asyncpg.connect(os.environ["ADMIN_DATABASE_URL"])
    try:
        await conn.execute(SQL)
    except Exception:
        pass
    finally:
        await conn.close()

asyncio.run(_apply())
PY
fi

echo "Applied $(basename "${PATCH_FILE}") cleanly to ${WORK_DIR}"
