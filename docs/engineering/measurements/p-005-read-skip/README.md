# P-005 Consecutive Read-Skip Measurement Evidence (#757)

**State:** Active

These files retain the reproducible, like-for-like raw measurement evidence for
[#757](https://github.com/luceat-lux-vestra/oxide-batch/issues/757) under
workload **P-005** (retry/skip-heavy processing) of the
[performance and capacity plan](../../performance-plan.md).

## Reports

| File | Commit measured | Verdict | What it records |
| --- | --- | --- | --- |
| [`baseline.json`](baseline.json) | `main@903d83e89df9de8046901e6b1157aa78b94abdd1` | Failing-before (`bounded_chunks=false`, `peak_live_heap_bounded=false`) | Unbounded single-chunk pending read-skip accumulation and quadratic `projected_skips` folding across `S = 256, 512, 2048, 4096` (`CommitSafeSkip`) and `S = 256, 512` (`Rollback`) |
| [`fixed.json`](fixed.json) | `077cca38395881ef9f8bdbb1e3a9a347f68f0367` | Passing-after (4/4 correctness assertions `true`) | `O(1)` checked running fault totals and `ChunkSize(4)`-bounded pending read-skip chunks across the identical harness, compiler, profile, and host |

## Summary Comparison (`ChunkSize = 4`, `--release`)

Environment: `rustc 1.101.0 (4fe83d837 2026-12-22)`, LLVM `23.1.8`, Linux
`6.12.122+deb13-cloud-arm64` (`aarch64`, 4 cores), in-memory
`ChunkTransactionManager` and `InMemoryFaultState` (isolating framework chunk
and fault-accounting overhead from external database/storage I/O).

| Scenario | Baseline median | Fixed median | Baseline peak live heap | Fixed peak live heap | Baseline chunks | Fixed chunks |
| --- | --- | --- | --- | --- | --- | --- |
| `CommitSafeSkip`, `S = 256` | `159 µs` (`stddev 20.07`) | `142 µs` (`stddev 20.46`) | `24,747 B` | `2,475 B` | `1` | `65` |
| `CommitSafeSkip`, `S = 512` | `470 µs` (`2.96x` vs 256) | `276 µs` (`1.94x` vs 256) | `47,275 B` (`1.91x`) | `2,475 B` (`1.00x`, Δ`0 B`) | `1` | `129` |
| `CommitSafeSkip`, `S = 2048` | `6,179 µs` (`stddev 431.63`) | `1,140 µs` (`stddev 118.65`) | `182,443 B` | `2,475 B` | `1` | `513` |
| `CommitSafeSkip`, `S = 4096` | `24,544 µs` (`3.97x` vs 2048, `154.36x` vs 256) | `2,524 µs` (`2.21x` vs 2048, `17.77x` vs 256) | `362,667 B` (`14.65x` vs 256) | `2,475 B` (`1.00x`, Δ`0 B`) | `1` | `1025` |
| `Rollback`, `S = 256` | `227 µs` (`stddev 139.2`) | `203 µs` (`stddev 33.78`) | `24,747 B` | `2,475 B` | `1` | `65` |
| `Rollback`, `S = 512` | `610 µs` (`2.69x` vs 256) | `407 µs` (`2.00x` vs 256) | `47,275 B` (`1.91x`) | `2,475 B` (`1.00x`, Δ`0 B`) | `1` | `129` |

### Key takeaways

- **Elimination of quadratic scaling:** Under `CommitSafeSkip`, doubling skips
  from `S = 2048` to `4096` scaled median latency by `3.97x` on baseline
  (`O(S^2)`) versus `2.21x` on fixed (`O(S)`), cutting `S = 4096` median
  latency from `24,544 µs` to `2,524 µs` (`9.72x` faster).
- **Constant peak live heap:** Peak live heap bytes sampled during
  `ItemReader::read` grew linearly with `S` on baseline (`24,747 B` →
  `362,667 B`, `14.65x` for `CommitSafeSkip` through `S = 4096`; `24,747 B`
  → `47,275 B`, `1.91x` for `Rollback` through `S = 512`) and stayed
  constant at `2,475 B` (`Δ0 B`) on fixed for both dispositions (`146.5x`
  smaller at `S = 4096` for `CommitSafeSkip`, `19.1x` smaller at `S = 512`
  for `Rollback`).
- **Bounded-chunk trade-off disclosed:** Committing bounded `ChunkSize(4)` skip
  chunks increases cumulative per-run transaction/allocator churn (`65`..`1025`
  short-lived chunks instead of `1` unbounded chunk), which is expected and
  disclosed in `allocator.bytes_allocated` while keeping live heap retention
  strictly bounded.

## Reproducing

Run the fixed capture from the workspace root:

```bash
OXIDEBATCH_P005_MEASUREMENT_OUT=docs/engineering/measurements/p-005-read-skip/fixed.json \
  cargo test --release --locked -p oxide-batch --test p005_read_skip_measurements -- --test-threads=1
```

To reproduce the failing-before baseline against `main@903d83e8`, copy
`crates/oxide-batch/tests/p005_read_skip_measurements.rs` into a clean detached
worktree at `903d83e89df9de8046901e6b1157aa78b94abdd1` and run the same command
with `OXIDEBATCH_P005_MEASUREMENT_OUT` pointing to the desired baseline output
path (the test writes its raw JSON before asserting bounded chunks and bounded
live heap, so the baseline exits non-zero while retaining raw evidence).

Without `OXIDEBATCH_P005_MEASUREMENT_OUT`, the integration test writes to
`target/p005-measurements/p-005-read-skip.json` so ordinary `cargo test` runs
never modify tracked repository files.
