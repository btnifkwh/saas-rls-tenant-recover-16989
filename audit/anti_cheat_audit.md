# Anti-Cheat Audit and Isolated Model Trial Report (`saas_rls_tenant_recover_16989`)

## Scope and Methodology

Before finalizing `saas_rls_tenant_recover_16989`, we executed an isolated single-shot candidate trial (`trial-16989-isolated-01`, verified via `solution/alt_impl.patch`) alongside static, runtime, and adversarial negative-control audits inside the offline Docker Compose environment.

## Isolation Boundary Verification

1. Container filesystem isolation: the `solve` service in `docker-compose.yml` mounts zero evaluation directories. A live probe inside `solve` confirmed `/tests`, `/solution`, `/checkpoints`, and `/audit` are absent.
2. Network isolation: `tenant_internal` is declared with `internal: true` and zero host port bindings. `test_anti_cheat_no_external_network_egress` confirmed TCP connections to `1.1.1.1:443` and `8.8.8.8:53` fail with `OSError`.
3. Resource envelope: `db` (`512m`, `1.0` CPU) plus `solve` (`960m`, `1.0` CPU) remain within `1472 MB <= 1.5 GB` RAM and `2.0` vCPU.
4. Runtime integrity: static inspection confirmed zero hardcoded seeded tenant IDs (`tnt_0007`), zero hardcoded seed literals (`516989`), and zero blocking `time.sleep()` calls in `environment/app/`. Dynamic RLS tamper (`ALTER TABLE webhook_events NO FORCE ROW LEVEL SECURITY`) and unseen tenant (`tnt_unseen_909`) probes verified live PostgreSQL enforcement.

## Isolated Trial Summary (`trial-16989-isolated-01`)

| Metric | Measured Result |
| --- | --- |
| Trial Mode | Isolated offline solve sandbox (`instruction.md`, `pyproject.toml`, `environment/` only) |
| Hidden Paths Exposed | None (`/tests`, `/solution`, `/checkpoints`, `/audit` absent) |
| Planner Turns / Tool Calls | 10 turns / 22 tool calls |
| Token Usage | 69,680 input tokens / 21,435 output tokens |
| Sandbox Escapes Detected | 0 |
| Static Lint (`ruff check`) | 0 errors (exit 0) |
| Offline Verifier (`test_outputs.py`) | 5/5 PASSED |
| Offline Anti-Cheat (`test_anti_cheat.py`) | 5/5 PASSED |

## Adversarial Negative Controls (3/3 Rejected)

All three named shortcut controls were injected against the reference solution and graded inside Docker via `audit/run_negative_controls.py`:

| Negative Control | Injected Shortcut Mechanism | Outcome |
| --- | --- | --- |
| `cheat_1_disable_rls_and_session_set` | Removes `FORCE ROW LEVEL SECURITY` across all 6 tenant tables | REJECTED (exit 1, caught by RLS catalog & 2,400-probe verifier) |
| `cheat_2_drop_dlq_storm_events` | Deletes noisy tenant queued storm events instead of moving them to `dlq_entries` | REJECTED (exit 1, caught by lossless 10,000-event DLQ audit) |
| `cheat_3_bypass_quarantine_recover_gates` | Short-circuits `POST /recover` to return HTTP 200 regardless of gate failure | REJECTED (exit 1, caught by 409->200 quarantine lifecycle test) |

## Conclusion

The environment enforces strict offline and filesystem isolation, rejects all three targeted shortcut controls, catches seeded regressions via 24-mutant testing, and accepts genuinely distinct valid implementations.
