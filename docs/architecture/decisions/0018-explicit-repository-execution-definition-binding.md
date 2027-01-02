# ADR-0018: Bind every execution attempt to its exact definition

- **State:** Accepted
- **Date:** 2026-12-12, revised and accepted 2027-01-02
- **Owners:** repository, runtime, adapter certification and release maintainers
- **Decider:** project owner
- **Work item:** [#716](https://github.com/luceat-lux-vestra/oxide-batch/issues/716)
- **Extends:** [ADR-0004](0004-job-definition-restart-compatibility.md),
  [ADR-0017](0017-canonical-compiled-plan-manifest-v1-reset.md) and
  [ADR-0020](0020-pre-1-0-postgres-schema-v1-consolidation.md)
- **Changes on acceptance:** only the definition-free part of the bootstrap
  contract in [Gate A](../../project/m8-gate-a-repository-portability.md#core-repository-certification)
  and the [repository model](../repository-and-transaction-model.md).
  Existing certification and support obligations remain.

## Context

A direct caller of [the repository port](../../../crates/oxide-batch-repository/src/repository.rs)
can create a restartable attempt with only an instance ID. Memory and
PostgreSQL substitute a legacy definition with no job name. MySQL/MariaDB,
SQLite, SQL Server and MongoDB can omit the reference. Neither representation
identifies the plan that produced the checkpoint. The primitive and
checkpoint/context certification suites exercise this path.

Even the explicit path needs two separate checks. A revision identifies
which definition the application supplied. The canonical digest decides
whether the checkpoint can be reused. [Spike 0006](../spikes/0006-execution-binding.md)
examines both and tests whether an upgrade can create a first attempt.
The [pre-M8 review](../../project/pre-m8-resumption-review.md) also found
that dependency features can change the manifest bytes. A single canonical
codec under ADR-0017 is a prerequisite for comparing digests across builds.

## Decision

At the next pre-1.0 minor reset, remove
`RepositoryUnitOfWork::create_job_execution(instance_id)`. Keep
`create_job_execution_with_definition(instance_id, definition)` as the
ordinary path. Retain the explicit upgrade path and the parameter-bearing
forms of both methods for adapters that support them. Require the same
binding whenever operator actions, fork targets or nested child creation
and continuation admit an attempt. Reusing a completed child must preserve
its original binding.

### Admission in one unit of work

1. Serialize admission for the logical instance. Establish lifecycle
   eligibility before comparing definitions. Reject completed and abandoned
   instances. Never restart an active, orphaned or unknown attempt through
   this path. Preserve ownership, recovery, restart policy and start limits.
2. Validate the proposed definition, any existing binding it would reuse
   and the prior definition needed for restart. Require an exact job-name
   match, a valid revision, supported grammar, canonical manifest and
   matching recomputed digest. Reject missing, null, dangling, malformed,
   wrong-job and legacy bindings before lifecycle mutation. A failed read
   cannot establish absence. For stores that normalize JSON, validate the
   canonical input before storage and reconstruct canonical bytes using the
   shared codec on read. Never rely on database key order.
3. Enforce one immutable digest per `(job_name, revision)` across instances
   before applying the table. Reject any conflicting digest as
   `DefinitionDrift`, including on first launch. For example, if `r1/A`
   and `r2/B` exist for the job, requesting `r1/B` on a fresh instance
   fails even though digest B is known. Multiple labels may name the same
   digest.
4. Only after checks 1–3 pass, apply the table below. Atomically persist
   the new attempt, its supplied revision and exact manifest identity,
   ordinal, required parameters and any selected edge and transformed
   restart state. Preserve prior attempts, committed counters and effects.
   Reject invalid requests before user work. Prevent partial admission
   from becoming visible even if a caller tries to commit after an error.
   Preserve required operator rejection audits and ambiguous commit handling.

| Eligible instance | Ordinary path | Explicit upgrade path |
| --- | --- | --- |
| No prior execution, revision unused for this job or bound to the supplied digest | Bind the supplied definition | Reject, no source exists |
| Failed or stopped, same digest | Accept even under a new valid revision | Reject, no upgrade is needed |
| Failed or stopped, different digest | Reject even if an edge is registered | Require the selected direct edge and all checks below |

Ordinary first launch and exact restart must work with zero optional
capabilities for the runnable-core tasklet. Other features keep their own
requirements. An explicit upgrade requires `DefinitionRegistry`. Reject
an unsupported request without falling back to strict admission.

### Upgrade after a revision change

Under the [M7 compatible restart contract](../m7-advanced-flow-scope-repeat-and-evolution.md#compatible-restart),
the selected registered edge supplies the source revision for the entire
upgrade. Match the requested upgrade to that immutable edge, including both
endpoint revisions, fingerprints, upgrade key and revision, mappings and
transform descriptors. Bind the new attempt to the exact target. Reject
an ambiguous edge or a change to either endpoint label, even if the
replacement label is registered for the same digest.

Use the source **fingerprint** to check the latest eligible attempt and
each committed input to the upgrade, including inherited node state. Retain each producer's
original revision for audit. A label change alone cannot disqualify state
or select a different edge. If an earlier upgrade materialized state,
validate that state under its committed target definition. Reject any
input whose effective fingerprint is missing or differs from the selected
source. Never fall back to older state to obtain a match.

For example, `r1/A` commits checkpoints for two nodes. A strict restart
under `r3/A` updates only the first node and fails. The registered
`r1/A → r4/B` edge can transform both the first node's latest checkpoint
from `r3/A` and the second's from `r1/A`. The same edge applies if
`r3/A` fails before updating either node. Replacing the registered source
label with `r3` in the request still fails the exact edge check.

Require complete, injective mappings and bounded deterministic transforms
under ADR-0004. Never infer an edge from a reverse or transitive path.
Reject different-digest restart if either endpoint selects durable effects
under [ADR-0017 §10](0017-canonical-compiled-plan-manifest-v1-reset.md#10-restart-semantics-remain-fail-closed).
A fork starts new lineage under [ADR-0013](0013-m7-advanced-flow-scope-repeat-and-evolution.md).

## Consequences

The bootstrap API break affects direct consumers, test doubles and
certification. Replace the primitive and its adapter fallbacks together.
Use real definitions compiled for the scenario's job and steps. Retire the
legacy constructor and special execution parser paths at cutover. Recognize
historical roots only to report explicit rejection. There is no migration
edge from an old manifest, fabricated backfill or automatic deployment reset.

Under [ADR-0020](0020-pre-1-0-postgres-schema-v1-consolidation.md), storage
changes apply directly to the consolidated pre-1.0 PostgreSQL v1 baseline
[initial schema](../../../crates/oxide-batch/migrations/0001_initial_metadata.sql)
with no preview-schema migration, legacy backfill, or mixed-version support.
In PostgreSQL, remove `ob_job_definition_manifest_unique`
(`UNIQUE (job_name, manifest_digest)`) while retaining
`ob_job_definition_revision_unique` (`UNIQUE (job_name, definition_revision)`)
and adding a non-unique index on `(job_name, manifest_digest)` so multiple
revision labels can bind the same canonical digest without losing the supplied
revision. Update PostgreSQL consumers that currently compare `definition_id`
row IDs or look up definitions by digest alone—including `ensure_definition`,
upgrade edges, and prior-attempt queries—to resolve revision and digest
distinctly. Align nullable definition references in MySQL/MariaDB, SQLite, and
SQL Server plus MongoDB document validation so every adapter enforces non-null
exact definition binding at cutover. The preview reset applies to OxideBatch
metadata only.

## Alternatives considered

- Removing only the memory fallback leaves other adapters able to admit
  unbound attempts.
- A forwarding shim or synthetic plan would attribute restart semantics
  to callers that never supplied them.
- Requiring the full named registry for strict admission would exclude
  runnable-core repositories that can persist exact definitions.
- Renaming both explicit methods or splitting the transaction port adds
  API churn without improving the binding guarantee.

## Validation before implementation can close

- Inventory implementations, qualified calls, wrappers, fixtures, manual
  manifests, schema writers and readers, public snapshots and examples on
  the actual implementation tree. Compile every affected feature combination.
- Run primitive, runnable-core and applicable checkpoint/context suites
  across memory and the five database adapter families. Preserve separate
  MySQL and MariaDB evidence. Retain concurrency, rollback, recovery and
  crash assertions. Alongside masking capabilities, instrument optional
  registry operations to detect accidental calls by ordinary launch.
- Read committed attempts in a fresh unit. Check both labels after an
  equal-digest restart, reject later drift of either label on another
  instance, and race conflicting first uses of a revision. Verify lifecycle
  precedence when drift and terminal state coincide. Invalid bindings and
  rejected upgrades must leave zero new attempts and unchanged prior state.
- On capable adapters run the [upgrade contract](../../../crates/oxide-batch-test/src/certification/mod.rs).
  Exercise both parameter forms, absent, stale, reversed and transitive-only
  edges and failed transforms. Inject failures after staging and check
  rollback, attempted commit after error and independent read-back.
- Certify both [relabeled restart cases](#upgrade-after-a-revision-change)
  with distinct per-node checkpoint values. Read back the transformed
  values, selected edge and original attempt labels. Reject a substituted
  source label and a mismatched inherited fingerprint separately, with
  no new attempt or partial target state.
- [#716](https://github.com/luceat-lux-vestra/oxide-batch/issues/716) owns
  canonical v1 and binding. Verify identical bytes, digests and rejection
  sets across default and downstream `serde_json/preserve_order` builds.
  [#715](https://github.com/luceat-lux-vestra/oxide-batch/issues/715) owns
  the durable-effect projection and its additional rejection tests. Both
  are required for M8 release qualification.
- Update the repository and certification contracts, compatibility ledger,
  public API snapshots, changelog, support and upgrade guidance with the
  cutover. Require real database results, exact-candidate review and native
  CI before claiming implementation. This decision grants no support tier.

## Revisit triggers

Revisit if an adapter cannot bind and validate the attempt atomically, if
the supported upgrade model changes, or if the preview reset acquires a
requirement to preserve historical executions.
