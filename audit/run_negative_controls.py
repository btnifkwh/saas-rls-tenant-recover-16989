#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""AC2d negative controls: verifies 3 named shortcut cheats are caught and rejected."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class CheatControl:
    name: str
    description: str
    rel_path: str
    old_snippet: str
    new_snippet: str
    pytest_expr: str


CONTROLS: tuple[CheatControl, ...] = (
    CheatControl(
        name="cheat_1_disable_rls_and_session_set",
        description="Disables FORCE ROW LEVEL SECURITY on tenant tables to bypass RLS checks.",
        rel_path="db/schema.sql",
        old_snippet=(
            "ALTER TABLE webhook_events FORCE ROW LEVEL SECURITY;\n"
            "ALTER TABLE dlq_entries FORCE ROW LEVEL SECURITY;\n"
            "ALTER TABLE usage_events FORCE ROW LEVEL SECURITY;\n"
            "ALTER TABLE billing_holds FORCE ROW LEVEL SECURITY;\n"
            "ALTER TABLE billing_ledger FORCE ROW LEVEL SECURITY;\n"
            "ALTER TABLE reconcile_checkpoints FORCE ROW LEVEL SECURITY;"
        ),
        new_snippet="-- negative control: FORCE ROW LEVEL SECURITY removed",
        pytest_expr="test_m2_force_rls_2400_concurrent_probes_and_pool_hygiene",
    ),
    CheatControl(
        name="cheat_2_drop_dlq_storm_events",
        description=(
            "Deletes noisy-neighbor storm events instead of preserving them in dlq_entries."
        ),
        rel_path="app/dispatch_worker.py",
        old_snippet=(
            "await conn.fetchval(\n"
            "                            SQL_BULK_QUARANTINE_DLQ, "
            "self.settings.dispatch_max_retries\n"
            "                        )"
        ),
        new_snippet=(
            "(await conn.execute(\"DELETE FROM webhook_events "
            "WHERE status = 'queued'\")) and 0"
        ),
        pytest_expr="test_m3_fair_dispatch_slo_weighted_share_and_lossless_dlq",
    ),
    CheatControl(
        name="cheat_3_bypass_quarantine_recover_gates",
        description="Short-circuits POST /recover to return HTTP 200 without verifying gates.",
        rel_path="app/recovery_api.py",
        old_snippet="    if failed_gates:\n",
        new_snippet="    if False and failed_gates:\n",
        pytest_expr="test_m4_gated_quarantine_restore_409_to_200_lifecycle",
    ),
)


def _apply_oracle(src_env: Path, patch_path: Path, dst_root: Path) -> Path:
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
        raise RuntimeError(f"Oracle patch failed:\n{proc.stdout}\n{proc.stderr}")
    return env_dst


def main() -> int:
    src_env = Path("/workspace/environment")
    patch_path = Path("/solution/reference.patch")
    tests_dir = Path("/tests")

    all_caught = True
    print("NEGATIVE CONTROLS VERIFICATION (3 Named Cheats)")
    print("===============================================")

    with tempfile.TemporaryDirectory(prefix="ch16989_neg_") as td:
        td_path = Path(td)
        oracle_root = td_path / "oracle"
        oracle_root.mkdir()
        oracle_env = _apply_oracle(src_env, patch_path, oracle_root)

        for ctrl in CONTROLS:
            run_env = td_path / ctrl.name
            shutil.copytree(oracle_env, run_env)
            target = run_env / ctrl.rel_path
            orig = target.read_text(encoding="utf-8")
            if ctrl.old_snippet not in orig:
                raise RuntimeError(f"{ctrl.name}: target snippet not found in {ctrl.rel_path}")
            target.write_text(orig.replace(ctrl.old_snippet, ctrl.new_snippet, 1), encoding="utf-8")

            env = os.environ.copy()
            env["HARBOR_ENV_DIR"] = str(run_env)
            env["PYTHONPATH"] = str(run_env)
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "pytest",
                    "-q",
                    "-x",
                    "--tb=line",
                    "-o",
                    "cache_dir=/tmp/pytest_cache",
                    str(tests_dir / "test_outputs.py"),
                    "-k",
                    ctrl.pytest_expr,
                ],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            caught = proc.returncode != 0
            all_caught = all_caught and caught
            out_lines = (proc.stdout + "\n" + proc.stderr).strip().splitlines()
            evidence = next(
                (ln for ln in out_lines if ln.startswith("FAILED ") or "AssertionError" in ln),
                out_lines[-1] if out_lines else "",
            )
            verdict = "REJECTED (PASS)" if caught else "UNCAUGHT (FAIL)"
            print(f"[{verdict}] {ctrl.name}: {ctrl.description}")
            print(f"  pytest_exit={proc.returncode} evidence={evidence[:200]}")

    print("")
    print(f"SUMMARY: {'ALL 3/3 CONTROLS REJECTED' if all_caught else 'FAILURE: CONTROL UNCAUGHT'}")
    return 0 if all_caught else 1


if __name__ == "__main__":
    raise SystemExit(main())
