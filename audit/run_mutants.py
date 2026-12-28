#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""AC3 fast parallel domain/AST mutation harness running 24 mutants across M2-M4 (<2 min)."""

from __future__ import annotations

import argparse
import asyncio
import difflib
import json
import os
import queue
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse

import asyncpg

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from mutant_catalog import MUTANTS, MutantSpec  # noqa: E402

DEFAULT_ADMIN_DSN = "postgresql://saas_admin:saas_admin_offline_dev@db:5432/saas_rls_lab"
DEFAULT_APP_DSN = "postgresql://saas_app:saas_app_offline_dev@db:5432/saas_rls_lab"


def _swap_db(dsn: str, db_name: str) -> str:
    return urlunparse(urlparse(dsn)._replace(path=f"/{db_name}"))


async def _manage_worker_dbs(admin_dsn: str, db_names: list[str], create: bool) -> None:
    conn = await asyncpg.connect(_swap_db(admin_dsn, "postgres"))
    try:
        for name in db_names:
            await conn.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
            if create:
                await conn.execute(f"CREATE DATABASE {name}")
    finally:
        await conn.close()


def _prepare_oracle_dir(src_env: Path, patch_path: Path, dst_root: Path) -> Path:
    env_dst = dst_root / "environment"
    shutil.copytree(src_env, env_dst)
    proc = subprocess.run(
        ["patch", "-p1", "--forward"],
        input=patch_path.read_text(encoding="utf-8"),
        cwd=str(dst_root),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Failed applying reference.patch:\n{proc.stdout}\n{proc.stderr}")
    return env_dst


def _run_pytest(
    env_dir: Path, tests_dir: Path, admin_dsn: str, app_dsn: str, expr: str | None = None
) -> tuple[int, str]:
    env = os.environ.copy()
    env.update({
        "HARBOR_ENV_DIR": str(env_dir),
        "PYTHONPATH": str(env_dir),
        "ADMIN_DATABASE_URL": admin_dsn,
        "DATABASE_URL": app_dsn,
        "PYTHONDONTWRITEBYTECODE": "1",
    })
    env.setdefault("POOL_MIN_SIZE", "4")
    env.setdefault("POOL_MAX_SIZE", "16")
    target = "test_anti_cheat.py" if expr and "anti_cheat" in expr else "test_outputs.py"
    cmd = [
        sys.executable, "-m", "pytest", "-q", "-x", "--tb=line",
        "-p", "no:cacheprovider", str(tests_dir / target),
    ]
    if expr:
        cmd.extend(["-k", expr])
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
    return proc.returncode, (proc.stdout + "\n" + proc.stderr).strip()


def _interleave_mutants(specs: tuple[MutantSpec, ...]) -> list[MutantSpec]:
    buckets: dict[str, list[MutantSpec]] = {}
    for spec in specs:
        buckets.setdefault(spec.module, []).append(spec)
    ordered: list[MutantSpec] = []
    while any(buckets.values()):
        ordered.extend(b.pop(0) for b in buckets.values() if b)
    return ordered


def _run_one_mutant(
    spec: MutantSpec,
    oracle_env: Path,
    td_path: Path,
    tests_dir: Path,
    slot_queue: queue.Queue[str],
    base_admin_dsn: str,
    base_app_dsn: str,
) -> dict[str, Any]:
    db_name = slot_queue.get()
    run_env = td_path / f"run_{spec.mutant_id}"
    try:
        m_start = time.monotonic()
        shutil.copytree(oracle_env, run_env)
        target_file = run_env / spec.rel_path
        original = target_file.read_text(encoding="utf-8")
        if spec.old_snippet not in original:
            raise RuntimeError(f"Mutant {spec.mutant_id}: snippet not found in {spec.rel_path}")
        mutated = original.replace(spec.old_snippet, spec.new_snippet, 1)
        if mutated == original:
            raise RuntimeError(f"Mutant {spec.mutant_id} produced no-op mutation")
        target_file.write_text(mutated, encoding="utf-8")
        diff_lines = list(difflib.unified_diff(
            original.splitlines(), mutated.splitlines(),
            fromfile=f"a/{spec.rel_path}", tofile=f"b/{spec.rel_path}", lineterm="", n=1,
        ))
        rc, out = _run_pytest(
            run_env, tests_dir,
            _swap_db(base_admin_dsn, db_name), _swap_db(base_app_dsn, db_name),
            expr=spec.pytest_expr,
        )
        dur_ms = round((time.monotonic() - m_start) * 1000.0, 2)
        first_fail = next(
            (ln for ln in out.splitlines() if ln.startswith("FAILED ") or "Error" in ln),
            out.splitlines()[-1] if out.splitlines() else "",
        )
        return {
            "mutant_id": spec.mutant_id, "module": spec.module, "file": spec.rel_path,
            "description": spec.description, "status": "KILLED" if rc != 0 else "SURVIVED",
            "exit_code": rc, "duration_ms": dur_ms,
            "evidence_line": first_fail[:240], "diff": "\n".join(diff_lines),
        }
    finally:
        shutil.rmtree(run_env, ignore_errors=True)
        slot_queue.put(db_name)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run fast domain/AST mutation audit (<2 min).")
    parser.add_argument("--env-dir", default="/workspace/environment")
    parser.add_argument("--patch", default="/solution/reference.patch")
    parser.add_argument("--tests-dir", default="/tests")
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--min-kill-rate", type=float, default=0.90)
    parser.add_argument("--budget-seconds", type=float, default=120.0)
    parser.add_argument("--verify-baseline", action="store_true")
    parser.add_argument("--out", default=None)
    args = parser.parse_args()

    t_start = time.monotonic()
    admin_dsn = os.environ.get("ADMIN_DATABASE_URL", DEFAULT_ADMIN_DSN)
    app_dsn = os.environ.get("DATABASE_URL", DEFAULT_APP_DSN)
    worker_dbs = [f"saas_rls_mut_{idx}" for idx in range(max(1, args.workers))]

    with tempfile.TemporaryDirectory(prefix="ch16989_mut_") as td:
        td_path = Path(td)
        oracle_root = td_path / "oracle"
        oracle_root.mkdir()
        oracle_env = _prepare_oracle_dir(
            Path(args.env_dir).resolve(), Path(args.patch).resolve(), oracle_root
        )
        tests_dir = Path(args.tests_dir).resolve()
        if args.verify_baseline:
            base_rc, base_out = _run_pytest(oracle_env, tests_dir, admin_dsn, app_dsn)
            if base_rc != 0:
                sys.stderr.write(f"ERROR: unmutated oracle failed baseline tests:\n{base_out}\n")
                return 1
        asyncio.run(_manage_worker_dbs(admin_dsn, worker_dbs, create=True))
        try:
            slot_q: queue.Queue[str] = queue.Queue()
            for db_name in worker_dbs:
                slot_q.put(db_name)
            with ThreadPoolExecutor(max_workers=len(worker_dbs)) as pool:
                futs = [
                    pool.submit(
                        _run_one_mutant,
                        spec, oracle_env, td_path, tests_dir, slot_q, admin_dsn, app_dsn,
                    )
                    for spec in _interleave_mutants(MUTANTS)
                ]
                results_by_id = {r["mutant_id"]: r for r in (f.result() for f in futs)}
            results = [results_by_id[s.mutant_id] for s in MUTANTS]
        finally:
            asyncio.run(_manage_worker_dbs(admin_dsn, worker_dbs, create=False))

    killed = sum(1 for r in results if r["status"] == "KILLED")
    elapsed_s = round(time.monotonic() - t_start, 2)
    total = len(results)
    kill_rate = round(killed / total, 4) if total else 0.0
    passed = total >= 20 and kill_rate >= args.min_kill_rate and elapsed_s < args.budget_seconds
    report = {
        "schema_version": "1.0",
        "task_id": "saas_rls_tenant_recover_16989",
        "status": "PASS" if passed else "FAIL",
        "summary": {
            "total_mutants": total, "killed": killed, "survived": total - killed,
            "kill_rate": kill_rate, "min_kill_rate": args.min_kill_rate,
            "elapsed_seconds": elapsed_s, "budget_seconds": args.budget_seconds,
            "workers": len(worker_dbs),
        },
        "mutants": results,
    }
    payload = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(payload, encoding="utf-8")
    sys.stdout.write(payload)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
