# Checkpoint M3: Weighted Token-Bucket Fair Dispatch & Lossless DLQ Quarantine

Applies `m3.patch` in an isolated workspace copy and verifies M1, M2, and M3 invariants: healthy peer webhook p95 < 120ms under `tnt_0007`'s 10,000-event retry flood, weighted tier fairness, automatic tenant quarantine, and 10,000/10,000 lossless DLQ preservation.
