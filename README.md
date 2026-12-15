# OxideBatch

[![GitHub Stars](https://img.shields.io/github/stars/luceat-lux-vestra/oxide-batch?style=flat&label=Stars)](https://www.star-history.com/?repos=luceat-lux-vestra%2Foxide-batch&type=date)
[![CI](https://github.com/luceat-lux-vestra/oxide-batch/actions/workflows/ci.yml/badge.svg)](https://github.com/luceat-lux-vestra/oxide-batch/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

**Reliable, restartable batch processing for Rust.**

OxideBatch is a Rust-native batch-processing framework inspired by Spring Batch. It focuses on durable execution state, explicit transaction boundaries, restartability, fault tolerance, and operational evidence rather than treating batch jobs as one-shot background functions.

> **Current release** · [v0.7.0](https://github.com/luceat-lux-vestra/oxide-batch/releases/tag/v0.7.0), published 2026-11-15. This pre-1.0 release covers M7 on a single host with PostgreSQL as the durable metadata adapter. See the [versioned support matrix](https://github.com/luceat-lux-vestra/oxide-batch/blob/v0.7.0/docs/release/support-matrix.md) and [restart risks identified in review](docs/project/pre-m8-resumption-review.md).

## Why OxideBatch

OxideBatch is designed around batch workloads that must answer questions such as:

- What was committed before the process died?
- Can the job restart without duplicating already committed work?
- Which definition produced this execution?
- Where are retry, skip, rollback, and stop boundaries?
- Can operators inspect or recover durable execution state safely?
- Can compatibility claims be backed by repeatable evidence rather than implementation alone?

The project therefore treats job metadata, checkpoints, execution identity, restart semantics, and failure recovery as first-class framework concerns.

## Quick start

Add the public facade crate:

```toml
[dependencies]
oxide-batch = "0.7.0"
tokio = { version = "1", features = ["rt", "macros"] }
```

For PostgreSQL-backed durable metadata:

```toml
oxide-batch = { version = "0.7.0", features = ["postgres"] }
```

`oxide-batch` is the supported application entry point. The internal workspace crates are implementation details and carry no independent stability promise.

### Run the smallest complete job

The repository includes a tested single-tasklet example:

```console
cargo run -p oxide-batch --example first_job
```

A job follows the same basic shape whether it uses the in-memory reference repository or PostgreSQL:

1. construct a clock, ID generator, and job repository;
2. implement a `Tasklet`, or `ItemReader` / `ItemProcessor` / `ItemWriter` for chunk work;
3. define the job and its explicit component/definition revisions;
4. launch it through `JobLauncher`;
5. inspect the resulting launch/execution outcome.

See the [developer guide](https://github.com/luceat-lux-vestra/oxide-batch/blob/v0.7.0/docs/guides/developer-guide.md) for the complete path from dependency declaration to a working PostgreSQL-backed job.

## Core capabilities

- **Durable metadata and restartability** — job/step execution state, checkpoints, execution identity, and definition-drift protection.
- **Chunk-oriented processing** — explicit item reader/processor/writer contracts with atomic chunk transaction boundaries.
- **Fault tolerance** — typed retry, skip, rollback, backoff, and durable fault state.
- **Flow execution** — compiled multi-step flow graphs, conditional transitions, decisions, and start controls.
- **Operational recovery** — guarded inspection, stale-execution recovery, retention, diagnostics, and operator tooling.
- **Observability** — bounded structured logs, metrics, traces, listeners, and diagnostic bundles.
- **Local scale** — bounded tasklet parallel splits and local partition execution.
- **Application test support** — public `oxide-batch-test` utilities for exercising supported application-facing contracts.

## External validation and benchmark evidence

OxideBatch is validated from a separate external-consumer repository,
[`oxide-batch-workloads`](https://github.com/luceat-lux-vestra/oxide-batch-workloads),
using exact published crates.io releases. **Correctness gates performance
claims:** clean execution, transaction/checkpoint semantics, hard-death
recovery, and independent final-state verification must pass before a candidate
is accepted into a primary performance comparison.

The accepted PostgreSQL → PostgreSQL four-way campaign used the same GitHub
hosted runner and PostgreSQL 18 service for raw Rust/sqlx, OxideBatch `0.6.0`,
raw Java/JDBC, and Spring Batch `6.0.5`. The table below surfaces only the two
observations that include OxideBatch; the
[full matrix, provenance, artifact digests, and limitations](https://github.com/luceat-lux-vestra/oxide-batch-workloads#accepted-comparative-benchmark-evidence)
live with the external evidence.

| Comparison A → B | Cursor paired median elapsed `B/A` | Paging paired median elapsed `B/A` |
|---|---:|---:|
| raw Rust/sqlx → OxideBatch | `1.2455×` | `1.4052×` |
| OxideBatch → Spring Batch | `1.8692×` | `1.4669×` |

A value above `1.0×` means candidate B took longer than candidate A in the
accepted paired same-runner observation. These numbers are **hosted-runner
observational evidence**, not a protected threshold and not an unqualified
“X% faster/slower” claim; runtime/startup effects remain part of the
cross-language product observation.

The same evidence program also qualified JBeret `3.2.0.Final` before allowing
a benchmark stage. Its external after-write SIGKILL case exposed business
progress at `300` rows while the durable JBeret checkpoint remained at `200`;
public restart replayed already-committed rows. JBeret therefore failed the
selected `semantic-parity-minimal-durability` class for that workload and was
kept **reference-only**, with no primary performance number published.

## PostgreSQL

OxideBatch separates migration and runtime identities and fails closed when repository schema expectations are not met.

```rust,no_run
use std::sync::Arc;
use oxide_batch::{PostgresConfig, PostgresJobRepository, PostgresMigrator, SystemClock};

# async fn setup() -> Result<(), Box<dyn std::error::Error>> {
let migrator = PostgresConfig::new(std::env::var("MIGRATOR_DATABASE_URL")?)?;
PostgresMigrator::migrate(&migrator).await?;

let runtime = PostgresConfig::new(std::env::var("RUNTIME_DATABASE_URL")?)?;
let repository = PostgresJobRepository::connect(runtime, Arc::new(SystemClock)).await?;
# repository.close().await?;
# Ok(())
# }
```

Production role separation, TLS, pool/timeout configuration, migrations, and startup behavior are documented in [PostgreSQL setup](docs/operations/postgres-setup.md).

## Execution model

```text
Job definition
     │
     ▼
Compiled execution plan
     │
     ▼
JobLauncher ──────► JobRepository
     │                  │
     ▼                  ▼
step / chunk       durable metadata
execution          checkpoints / state
     │                  │
     └──── restart / recovery ────┘
```

Multi-step jobs use a compiled `FlowGraph`. For an atomic chunk, business writes must join the same transaction as the framework checkpoint, context and counters. See the [transaction guarantees](docs/operations/transaction-guarantees.md) for other delivery modes.

## Current status

Completed implementation milestones:

- **M0 — Foundation**
- **M1 — Executable Kernel**
- **M2 — Durable Chunk and Restart**
- **M3 — Fault Tolerance and Flow**
- **M4 — Operations and Local Scale**
- **M5 — Embedded Core Production Preview** (`0.5.0`)
- **M6 — Complete Item Processing and User Test Kit** (`0.6.0`)
- **M7 — Advanced Flow, Repeat, Scope, and Composition** ([exit evidence](docs/project/m7-exit-evidence.md), `0.7.0`)

**M8 is in development.** [Repository portability, adapter capabilities and
durable effects](docs/roadmap.md#m8--repository-portability-and-capability-model)
have separate evidence requirements. Use the tagged release guides for deployed
systems. The development workspace identifies M8 as `0.8.0-dev`, an
unreleased development line targeting `0.8.0`. It does not inherit the
published release's support claims or imply M8 exit qualification.

Start with:

- [Documentation index](docs/README.md)
- [Developer guide](https://github.com/luceat-lux-vestra/oxide-batch/blob/v0.7.0/docs/guides/developer-guide.md)
- [M7 upgrade and rollback guide](https://github.com/luceat-lux-vestra/oxide-batch/blob/v0.7.0/docs/guides/upgrade-and-rollback.md)
- [Crash, restart, and recovery](docs/operations/crash-restart-and-recovery.md)
- [Capacity and resource budgets](docs/operations/capacity-and-resource-budgets.md)
- [Roadmap](docs/roadmap.md)

## Repository layout

```text
crates/
├── oxide-batch/            Public facade crate
├── oxide-batch-core/       Internal domain model and durable values
├── oxide-batch-plan/       Internal flow graph / plan compiler
├── oxide-batch-repository/ Internal metadata ports and durable values
├── oxide-batch-cli/        Public operator CLI
└── oxide-batch-test/       Public application-facing test kit
spikes/                     Reproducible architecture/performance evidence
xtask/                      Repository development commands
```

The shipped `oxide-batch` command is a guarded repository operator, not a standalone Rust job-definition loader. Launching or restarting application work requires a host application that supplies its compiled definition catalog.

## Compatibility and release claims

OxideBatch separates **implemented** behavior from **verified** behavior. A feature is not promoted to a release-backed compatibility claim merely because code or a test exists; compatibility promotion is governed separately by the project's evidence ledger.

The [feature ledger](docs/compatibility/conformance-matrix.md) records the scope of each claim. Full Spring Batch compatibility and production GA remain future goals.

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md) before opening an issue or pull request. Security vulnerabilities must be reported according to [SECURITY.md](SECURITY.md).

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
