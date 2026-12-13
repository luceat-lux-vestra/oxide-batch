# Repository and Transaction Model

**State:** Accepted

**Governing decisions:**
[RFC-0007](../rfcs/0007-repository-services-and-capabilities.md) and
[ADR-0006](decisions/0006-repository-capability-model.md)

This document is the canonical target architecture for repository services,
adapter capabilities, metadata transactions, and business-effect delivery.

PostgreSQL remains the reference, capability-rich, release-backed supported
durable adapter. Development builds include runnable-core implementations
and contract tests for [MySQL and MariaDB](../../crates/oxide-batch/tests/mysql_repository_core.rs),
[SQLite](../../crates/oxide-batch/tests/sqlite_repository_core.rs) and
[SQL Server](../../crates/oxide-batch/tests/sqlserver_repository_core.rs).
MySQL and MariaDB require separate evidence. The [MongoDB candidate](../project/m8-mongodb-certification-evidence.md)
has support-level core evidence for schema 3 on 8.0.38 and 8.2.12.
Optional capabilities and [release support](../release/support-matrix.md)
require their own evidence for each adapter.

## Adapter ownership and driver boundary

The repository ports are the portability boundary; database client libraries
are not. Rust has no JDBC-equivalent standard SPI that can carry every
supported backend without introducing a new lowest-common-denominator database
API. OxideBatch therefore keeps concrete database clients inside first-party
adapters:

- PostgreSQL, MySQL/MariaDB, and SQLite may use their SQLx backends privately;
- SQL Server may use a TDS client and adapter-private pool privately;
- the MongoDB adapter uses its native client privately;
- driver, pool, connection, row, transaction, TLS, migration-library, and raw
  database-error types remain outside portable public signatures.

The application supplies OxideBatch-owned validated configuration rather than a
portable driver object. Framework-owned adapter construction and pool lifecycle
are deliberate first-party behavior, not an attempt to reproduce JDBC.
Application-provided driver/pool injection is not required by the repository
contract.

Adapter packaging is independent of this semantic rule. Implementations may
remain behind `oxide-batch` facade features or move to implementation crates
when there is concrete dependency-isolation or ecosystem value. M8 does not
force a crate split, and it does not create generic `Database`,
`DataSource`, connection, row, transaction, or pool traits merely to make
backends look alike.

## Service boundaries

| Port/service | Responsibility |
| --- | --- |
| `JobRepository` | durable execution commands, identity creation, lifecycle compare-and-swap, and checkpoint writes |
| `JobExplorer` | read-only, bounded, paginated or streaming queries |
| `JobOperator` | launch, stop, restart, abandon, recover, and idempotent application services |
| `DefinitionRegistry` | revision, manifest, fingerprint, artifact, and upgrade resolution |
| `ExecutionTransaction` | atomic metadata changes for one bounded operation |
| `ChunkTransaction` | enlisted business writes plus checkpoint, context, counters, and version |
| `RepositoryCapabilities` | adapter dialect, isolation, locking, schema, transaction, query, and migration features |
| `RetentionRepository` | optional durable holds and bounded two-phase purge primitives; archive/export is a higher-level operational service/profile |

Command and query interfaces are separate. Unbounded list APIs and
implementation-driver types are prohibited at the facade boundary.

## Lifecycle authority and concurrency

The repository is authoritative for instance uniqueness, execution state,
definition identity, checkpoints, ownership, and recovery audit. Database
constraints protect identity and referential invariants. Mutable rows use
compare-and-swap versions. Distributed ownership additionally uses a durable
lease and monotonically changing fencing token.

A stale version or fencing token cannot update checkpoint, context, counters,
assignment, or terminal status. Telemetry, process memory, and message
delivery never override repository state.

## Portable repository outcome taxonomy

Portable transaction failures preserve what the adapter actually knows about
durable state:

- `ConcurrentModification` means a committed competing change invalidated the
  caller's snapshot or compare-and-swap authority. The caller must refresh
  repository authority before retrying.
- `TransactionAborted` means the adapter can prove the current transaction did
  not commit. No durable mutation from that transaction is visible; retry starts
  from a fresh unit of work rather than entering unknown-outcome recovery.
- `CommitOutcomeUnknown` means `COMMIT` may have reached durable storage but
  its acknowledgement was not reliable. The caller must inspect durable state
  through a healthy connection and must not infer rollback.
- `Unavailable` means the repository or its infrastructure could not satisfy
  the operation and no more specific portable outcome applies.

An adapter must never collapse a possibly committed operation into
`TransactionAborted` or `Unavailable`. Conversely, a transaction that is
provably aborted must not be reported as an optimistic conflict or ambiguous
commit merely to fit an existing backend error class.

## Capability negotiation

Adapters publish a versioned descriptor covering:

- schema and migration version;
- uniqueness, compare-and-swap, locking, isolation, and transaction support;
- maximum parameter, context, checkpoint, page, batch, and identifier sizes;
- same-resource enlistment and unknown-commit classification;
- pagination and streaming forms;
- lease/fencing and server-time behavior;
- backup, restore, retention, and rolling-upgrade support.

Plan/definition compilation validates static requirement shape and executable
binding only; it is deployment-independent and does not inspect a live
repository descriptor. Launch/restart negotiation validates actual deployed
capabilities before lifecycle mutation. A missing requirement fails explicitly;
it does not degrade the delivery guarantee.

The mandatory runnable core is below optional capability negotiation. A
repository described as runnable core must execute an ordinary one-step tasklet
flow with zero optional capability declarations, including execution-bound
definition records, manifest-digest-authoritative failed/stopped restart,
revision-label compatibility, logical flow-step/start-limit authority, and
durable flow-decision authority. Per ADR-0004, the application revision is an
audit label; the canonical manifest digest is the machine compatibility value. The richer named registry/artifact/compatible-upgrade/fork surface
remains the optional `DefinitionRegistry` capability.

During the M8 migration, `run_core_repository_contract` names the earlier
primitive/bootstrap subset; `run_runnable_core_repository_contract` is the
portable execution contract. Neither contract alone is a release support
badge: checkpoint/context payload restart and the applicable operational
evidence remain additional support requirements.

Retention is additive to runnable core. `InstanceHolds` and `RetentionPurge`
are optional repository capabilities, and a purge profile necessarily includes
holds because held-history exclusion is part of purge correctness. Missing
retention capability fails explicitly rather than degrading to an unguarded
scan/delete path. Archive/export and retention scheduling are not inferred from
those repository capabilities; the [M8 Gate-C record](../project/m8-gate-c-retention-portability.md)
owns their separate operational-service boundary.


## Durable-effect persistence requirements

The canonical M8 local durable-effect semantics are frozen by
[ADR-0016](decisions/0016-durable-effect-definition-identity-and-runtime-boundary.md)
and the [Gate-B record](../project/m8-gate-b-durable-effect-delivery.md).

| Requirement | Required repository behavior |
| --- | --- |
| `EffectJournal` | the open chunk transaction can stage immutable logical effect intent |
| `Outbox` | the authorizing local mutation, protected progress, and outbound obligation commit together |
| `InboxDedup` | inbound identity, protected local mutation, and consumed progress commit together within the certified dedup window |

These are separate optional repository capabilities even when one adapter
stores them together. `ChunkDeliveryMode::AtomicSameResource` remains the
single same-resource business/progress atomicity authority.

For chunk execution, selected EffectJournal/Outbox/Inbox records participate in
the same `ChunkTransaction` as the protected work. An independent repository
write before or after that transaction does not satisfy the requirement.

The M8 EffectJournal floor owns durable local effect intent only. Remote
exposure, acknowledgement, provider query, replay/idempotency, broker-native
transactions, and unknown-outcome interpretation are M9 integration semantics.

A deployment-owned durable-effect persistence descriptor may certify:

- EffectJournal persistence profile version;
- Outbox persistence profile version;
- InboxDedup persistence profile version;
- effective InboxDedup window; and
- bounded per-chunk record/byte limits.

These profile versions are independent from both
`durable_effects.contract_version` and
`effect_identity.contract_version`. Equal numeric values across those
families have no compatibility meaning. A descriptor-wide envelope version, if
present, versions the descriptor shape only and must not be compared to the
manifest grammar as proof of semantic support.

Definition construction does not inspect this deployment descriptor. Launcher
and compatible-entry paths negotiate it before lifecycle mutation. Equivalent
pre-lifecycle checking is required for FlowLauncher and standalone chunk
JobLauncher paths.

The existence of the descriptor type or direct descriptor unit tests is not
support evidence. Support requires the actual launcher wiring plus certified
adapter persistence/crash evidence.

There is no universal transaction manager and no generic cross-resource
exactly-once claim.

## Same-resource path

For PostgreSQL metadata and PostgreSQL business writes, the adapter owns one
connection and transaction. Business writes, checkpoint, execution context,
counters, and optimistic version commit or roll back together. The facade
lends a bounded OxideBatch-owned transaction port; SQLx types remain private.

The launched runtime supplies job/step execution identity when beginning this
transaction. A state provider prepares bounded checkpoint/context values at
the commit boundary from the prior durable counters and the open chunk; a
missing execution identity or state-preparation failure is a known
not-committed outcome. Standalone/non-enlisted execution cannot infer or claim
the PostgreSQL atomic mode.

After an ambiguous commit response, the physical connection is discarded and
the outcome is `UNKNOWN` until a healthy connection reads durable state.

## M3 fault and flow transactions

The [M3 fault-tolerance contract](fault-tolerance.md) adds one metadata-only
retry-reservation transaction after a known rollback and before backoff. Its
step compare-and-swap increments exactly one phase retry counter plus the
durably acknowledged rollback count and replaces the bounded checksummed
fault-state envelope. A stale reservation cannot spend the same retry ordinal
twice.

An accepted skip commits its phase count, retry-key removal, checkpoint,
context, business writes, listener work, ordinary counters, and optimistic
version in the existing chunk transaction. Known rollback changes none of
those values except `rollback_count` in the subsequent authoritative metadata
update. An unknown commit changes no inferred counter and enters `UNKNOWN`.

The [M3 basic-flow contract](basic-flow.md) appends a selected transition after
the source step result is durable and before the target starts. Decider result
and target selection share one transaction. Step start-limit comparison and
step-execution creation also share one transaction across the job instance and
logical step ID.

## M4 operator, explorer, retention, and partition transactions

The [M4 operator, explorer, and retention contract](operator-and-explorer-services.md)
fixes the observable behavior of the `JobExplorer`, `JobOperator`, and
`RetentionRepository` ports for this milestone.

Each mutating operator action commits one append-only operator request row in
the same transaction as its lifecycle compare-and-swap, so idempotency, audit,
and effect cannot diverge. A durable stop request is a compare-and-swap on the
execution row; it does not transition an execution whose owner is gone.
Recovery keeps its accepted M2 shape of one appended decision plus one
compare-and-swap, and additionally requires a matching evidence digest and
observed version. Each purge batch is one transaction that contains its own
retention audit row and deletes in instance-owned order.

The [M4 bounded local-scale contract](local-scale.md) adds three metadata
boundaries: the complete partition plan for one parent step commits before any
worker starts; each partition result is one compare-and-swap on its own row; and
parent aggregation shares one transaction with the parent step's terminal
lifecycle update. A stale partition writer loses its compare-and-swap rather
than publishing a result twice.

Explorer reads are single-statement, keyset paginated, ordered by immutable
keys, and bounded by page size, response size, and the configured statement
timeout. They take no lock and never participate in a chunk transaction.

## M5 context-codec and transaction-capability direction

M5 fixes the direction of the durable state envelope and the capability
surface. It moves no durable format and adds no capability.

**Codec identity.** The framework envelope is versioned JSON at format version
`1`, carrying a mandatory framework format version and a mandatory application
schema identifier and version. The schema identifier is bounded at `128` bytes.
Framework format compatibility and application payload compatibility are
separate concerns and are versioned separately.

**Schema lifecycle.** An application codec declares its current version and the
directed upgrades it can apply. Decoding accepts an equal or older recorded
version and applies one bounded, deterministic upgrade chain. A recorded
version newer than the codec's current version is rejected; it is never
truncated, defaulted, or reinterpreted.

**Bounds and corruption.** Encoded state obeys a configured byte and JSON-depth
limit, defaulting to `64 KiB` and depth `16`, with hard ceilings of `1 MiB` and
depth `64`. Oversized, over-deep, malformed, wrong-type, unknown-format, and
newer-version payloads produce typed, value-redacted failures. A corrupt
payload is a known not-committed outcome; it never advances a checkpoint and
never degrades to an empty context.

**Upgrade and rollback.** A durable-format move requires a direct compatibility
edge, migration evidence from every supported prior version, and a documented
restore-based rollback. Rollback means restoring a compatible backup unless a
tested downgrade is explicitly supplied. A schema migration never rewrites
manifest or state identity by itself.

**Transaction capability.** An adapter declares its capabilities in the
versioned descriptor above. A requirement the deployed adapter does not declare
fails explicitly at compilation or launch negotiation with a typed rejection;
it never degrades the delivery guarantee silently. The borrowed adapter-owned
transaction path stays as accepted: the facade lends a bounded
OxideBatch-owned transaction port, driver types remain private, and the atomic
checkpoint and unknown-outcome semantics are unchanged.

**Fingerprint participation.** Only capabilities that change durable meaning
participate in the definition fingerprint: the declared transaction and
delivery mode, checkpoint and context codec versions, and the enlistment class.
Pool sizes, statement timeouts, connection counts, and other throughput
settings do not participate and MUST NOT change a fingerprint.

**Boundary.** M5 stabilizes direction only. Repository portability, additional
Tier-1 adapters, archive and export portability remain M8, and Spring metadata
migration remains M12.

## Adapter certification

Every adapter runs the same logical contract suite plus adapter-specific
evidence for:

- duplicate launch and concurrent execution creation;
- optimistic conflicts, transaction isolation, and stale fencing;
- crash and disconnect at each commit phase;
- schema initialization, upgrade, newer-version rejection, and restore;
- pagination consistency and bounded resource use;
- retention safety and audit;
- same-resource and cross-resource guarantees it claims.

Certification records product versions, configuration, evidence links,
limitations, and support tier. A lowest-common-denominator interface must not
disable a documented PostgreSQL fast path.

## Security and privacy

Credentials, endpoints, SQL, bound values, parameters, contexts, checkpoint
payloads, and driver diagnostics are excluded from public errors and telemetry.
Migration, runtime, explorer, and operator privileges are distinct. Recovery
and destructive retention operations are authenticated by the deployment,
guarded, bounded, and audited.
