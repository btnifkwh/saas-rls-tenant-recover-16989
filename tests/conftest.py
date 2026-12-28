# SPDX-License-Identifier: MIT
"""Shared pytest fixtures, DB reset/seed=516989 helper, stdlib HTTP client, and live server."""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import asyncpg
import pytest

ENV_DIR = Path(os.environ.get("HARBOR_ENV_DIR", "/workspace/environment")).resolve()
if str(ENV_DIR) not in sys.path:
    sys.path.insert(0, str(ENV_DIR))

from seed_tenants import DEFAULT_ADMIN_DSN, seed_database  # noqa: E402

DEFAULT_APP_DSN = "postgresql://saas_app:saas_app_offline_dev@db:5432/saas_rls_lab"


def get_admin_dsn() -> str:
    return os.environ.get("ADMIN_DATABASE_URL", DEFAULT_ADMIN_DSN)


def get_app_dsn() -> str:
    return os.environ.get("DATABASE_URL", DEFAULT_APP_DSN)


def http_json(
    base_url: str,
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 10.0,
) -> tuple[int, Any, float]:
    """Perform a zero-dependency stdlib HTTP JSON call returning (status, body, latency_ms)."""
    parsed = urlparse(base_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 80
    body_bytes = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if body_bytes is not None:
        headers["Content-Type"] = "application/json"

    t0 = time.perf_counter()
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request(method, path, body=body_bytes, headers=headers)
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8")
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        parsed_body = json.loads(raw) if raw else None
        return resp.status, parsed_body, elapsed_ms
    finally:
        conn.close()


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


async def reset_and_seed_database(admin_dsn: str | None = None) -> dict[str, Any]:
    """Drop all tables cleanly, apply candidate ENV_DIR/db/schema.sql, and load seed=516989."""
    dsn = admin_dsn or get_admin_dsn()
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(
            "DROP TABLE IF EXISTS dlq_entries, webhook_events, usage_events, "
            "billing_holds, billing_ledger, reconcile_checkpoints, tenants CASCADE"
        )
    finally:
        await conn.close()
    schema_path = ENV_DIR / "db" / "schema.sql"
    return await seed_database(admin_dsn=dsn, reset=False, schema_path=schema_path)


@pytest.fixture()
def seeded_db() -> dict[str, Any]:
    """Provide a freshly seeded Postgres 16 database using the active candidate schema."""
    return asyncio.run(reset_and_seed_database())


@contextmanager
def live_server(
    env_overrides: dict[str, str] | None = None,
) -> Iterator[tuple[str, subprocess.Popen[str]]]:
    """Launch uvicorn for ENV_DIR on an ephemeral localhost port with clean shutdown."""
    port = _find_free_port()
    base_url = f"http://127.0.0.1:{port}"
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ENV_DIR)
    env["DATABASE_URL"] = get_app_dsn()
    env["ADMIN_DATABASE_URL"] = get_admin_dsn()
    env.setdefault("DISPATCH_AUTOSTART", "0")
    if env_overrides:
        env.update(env_overrides)

    cmd = [
        sys.executable,
        "-m",
        "uvicorn",
        "app.main:app",
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--log-level",
        "warning",
    ]
    log_fh = tempfile.TemporaryFile(mode="w+", encoding="utf-8")
    proc = subprocess.Popen(
        cmd,
        cwd=str(ENV_DIR),
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        text=True,
    )
    deadline = time.monotonic() + 15.0
    ready = False
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            log_fh.seek(0)
            out = log_fh.read()
            log_fh.close()
            raise RuntimeError(f"uvicorn exited early ({proc.returncode}):\n{out}")
        try:
            status, _, _ = http_json(base_url, "GET", "/health", timeout=1.0)
            if status == 200:
                ready = True
                break
        except OSError:
            time.sleep(0.08)

    if not ready:
        proc.terminate()
        proc.wait(timeout=5)
        log_fh.seek(0)
        out = log_fh.read()
        log_fh.close()
        raise RuntimeError(f"uvicorn failed health check within 15s:\n{out}")

    try:
        yield base_url, proc
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        log_fh.close()
