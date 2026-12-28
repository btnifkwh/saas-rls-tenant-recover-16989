# Checkpoint M4: Crash-Consistent Billing Replay & Gated Quarantine Restore

Applies `m4.patch` (with `m4_billing.sql` unique ledger index) in an isolated workspace copy and verifies the full M1-M4 test suite: RLS isolation, fair dispatch + DLQ quarantine, SIGKILL mid-batch billing replay ($0.00 drift across 15,000 events), and 3-gate HTTP 409->200 quarantine restore.
