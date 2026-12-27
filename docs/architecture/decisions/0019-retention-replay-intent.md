# ADR-0019: Retain exact request identity for retention replay

- **State:** Proposed
- **Date:** 2026-12-26
- **Owners:** repository and operator maintainers
- **Decider:** project owner
- **Work item:** [#755](https://github.com/luceat-lux-vestra/oxide-batch/issues/755)
- **Related decisions:** [ADR-0006](0006-repository-capability-model.md),
  [ADR-0007](0007-control-plane-boundary.md) and
  [ADR-0011](0011-extraction-order-and-value-placement.md)

## Context

An operator can lose the response after a successful purge. Retrying with
the original operation ID must recover the committed result even if a new
survey would select different history. Reusing that key with a different
request must fail without disclosing the prior result or deleting again.
The [retention contract](../operator-and-explorer-services.md) and
[Gate C](../../project/m8-gate-c-retention-portability.md) require both.

The [service](../../../crates/oxide-batch/src/service/retention.rs) returns
any receipt found by action and operation ID. The [CLI](../../../crates/oxide-batch-cli/src/run.rs)
surveys first, so a successful deletion can make its own retry stale.
Moving this lookup earlier would still accept a different job, status set
or age paired with the original digest.

The [audit table](../../../crates/oxide-batch/migrations/0003_operations_and_local_scale.sql)
stores the plan digest and batch bound. The digest covers selected rows
that may no longer exist. It cannot be recomputed from the CLI arguments
alone. The [v1 encoding](../../../crates/oxide-batch-repository/src/retention.rs)
also uses whole seconds while the CLI accepts milliseconds.

For holds and releases, the audit table references the instance with
`ON DELETE RESTRICT`. A direct delete fails while a reference remains.
Within the purge transaction, the [PostgreSQL adapter](../../../crates/oxide-batch/src/repository/postgres.rs)
explicitly sets `ob_retention_action.job_instance_id` to `NULL` before
deleting the instance. The [reproduction](../spikes/0005-retention-replay.md)
shows which fields survive deletion in each repository.

## Proposed decision

Keep the existing unique key `(action, operation_id)`. Store a versioned
32-byte request digest on the same audit row, atomically with the effect.
Keep the plan digest as the independent deletion guard. Retain no extra
candidate IDs, user parameters, contexts, or payloads.

### Identity

Own the encoding in `oxide-batch-repository`. Use the existing
[CanonicalWriter](../../../crates/oxide-batch-repository/src/request.rs)
with tag `oxide-batch.retention-intent.v1`. Encode strings as length-prefixed
UTF-8, bytes with the same length prefix, and lengths and numbers as
big-endian u64. Hash the following ordered fields with SHA-256.

1. Write the tag, durable action code, operation ID, opaque actor reference
   and reason code as strings.
2. For `HOLD` and `RELEASE_HOLD`, write the original numeric instance ID.
3. For `APPLY_PURGE`, write the validated job name, the number of distinct
   statuses and their durable codes in ascending byte order, minimum age
   as seconds then subsecond nanoseconds, batch bound and the 32 decoded
   review digest bytes.

Use the same typed inputs for the CLI and embedded calls. Equivalent
duration spellings, status permutations, repeated statuses and hex case
must agree. Counts, clock readings, mutable hold state and order of CLI
flags do not participate.

### Reviewed minimum age

Preserve the v1 plan digest in the sealed plan and audit row. For review,
use the same canonical writer and SHA-256 with the tag
`oxide-batch.retention-review.v1`. Write the 32 bytes of the v1 plan
digest, then minimum age in seconds and subsecond nanoseconds.
Embedded callers derive this review digest from the sealed plan. On
replay, recompute it from the stored plan digest and the requested age
and verify it alongside the request digest.

Keep `plan_digest` as the v1 value in both CLI plans and audit records.
Add `minimum_age_ms` and `review_digest` to plan output, including dry-run.
For `retention apply`, including `--dry-run`, require the value of
`review_digest` via `--review-digest`. Reject the old `--plan-digest`
option even if both are supplied. Never accept the bare v1 digest as
review evidence.
Show the exact age and review digest at confirmation. This CLI change
requires updating scripts and reviewing unapplied plans again before use.
Publish the migration steps before rollout.

For a fresh operation ID, reviewing `1h` and applying `3600001ms` must
yield `PLAN_STALE` without deletion or audit append, even with identical
candidates and versions. Equivalent `3600000ms` passes the age check.
Changing the age on a committed operation ID is an intent conflict.

### Processing and races

1. For destructive CLI commands, enforce authorization, input validation
   and confirmation before any survey or receipt lookup. For purge apply,
   require exactly 64 ASCII hex digits for the review digest.
   Dry-run requires the same safeguards and checks the current survey
   and guard without a receipt lookup, mutation or audit append.
2. For a non-dry-run `retention apply`, the CLI must pass the validated
   selection, review digest, operation ID, actor and reason directly to
   the service **before any fresh survey or comparison with a live plan**.
   Embedded callers supply a sealed plan. The service first looks up the
   audit key. A hit bypasses the survey entirely, even when the purge has
   already removed the reviewed candidates. Every existing row reserves
   its key. Check request identity and all surviving audit fields before
   returning any result. Different intent yields `OperationIdConflict`
   without the prior record. For an exact match, return the original action
   ID, timestamp, counts and stored outcome. The initial service receipt
   and every exact replay must report the same `applied_at` as the stored
   audit row at the repository's durable precision. For PostgreSQL, use
   the persisted millisecond value even on the first response. Keep the
   CLI's whole-second projection identical on both paths.

   Report an applied action as `Replayed` without recreating a hold.
   For a verified exact match on an existing `REJECTED` row, return
   `Rejected` in the service and a guard rejection in the CLI.
   Neither replay may stage effects or append another row. Unknown
   durable outcomes fail as repository errors.

   This rejection rule covers reads only. The [retention service](../../../crates/oxide-batch/src/service/retention.rs)
   records successful actions through `RetentionRecordDraft::purge` or
   `instance_action`, both of which set `Applied`. A fresh purge guard
   failure writes no receipt and reserves no new key. This proposal
   adds no production writer for `REJECTED` retention rows.

   For `HOLD` and `RELEASE_HOLD`, project the instance ID from the audit
   row's nullable `job_instance_id`. While attached, the receipt includes
   the original ID. After detachment, an exact replay returns `None` from
   `RetentionRecord::job_instance_id()` and `null` in the
   [CLI receipt](../../../crates/oxide-batch-cli/src/project.rs) field
   `data.record.instance_id`. The request digest still binds the original
   ID. Never copy the retry's ID into the receipt. Detached legacy rows
   lack that digest and follow the conflict rule below.

3. Only a confirmed miss permits fresh work. For CLI purge, the service
   obtains a bounded plan and compares its recomputed review digest with
   the supplied one.
   A mismatch stops apply and follows the race check below. For both
   CLI and embedded purge, the adapter must revalidate the plan and
   eligibility in the transaction that deletes and appends. Preserve hold
   locks, lineage guards and the batch ceiling. A new ID cannot recover
   an old receipt.
4. Two callers can both observe absence. A losing request can see a stale
   survey, stale locked candidate, duplicate audit key or in-memory
   revision conflict. Treat `JobInstanceNotFound` on either `HOLD` or
   `RELEASE_HOLD` as a possible race. A purge can remove the target after
   the initial miss. Both writes must detect a missing target, including
   a release that updates zero rows after reading the instance.
   Release the losing unit first, rolling back all staged effects.
   On a pre-write survey mismatch or a known abort from one of these
   races, perform one fresh receipt lookup with the same identity rules.
   Apply step 2 to a hit, including recorded rejections and conflicts.
   If no receipt exists, return the original error (`PLAN_STALE` for a
   digest mismatch). Never loop or retry a mutation automatically.
5. For inserts into `oxide_batch.ob_retention_action`, classify a
   PostgreSQL error as a duplicate audit key only when SQLSTATE is
   `23505` and the constraint is `ob_retention_action_identity_unique`
   on `(action, operation_id)`. Map that violation to
   `RepositoryError::ConcurrentModification` for step 4. Replace the
   current blanket mapping in `append_retention_action`. Propagate
   other insert failures as the appropriate repository error, falling
   back to `RepositoryError::Unavailable` without a race lookup.
   Surface decode, timeout and rollback failures. Preserve
   an ambiguous commit as `OperationOutcomeUnknown` for explicit recovery
   with the same ID. A failed read never implies absence. Keep digests,
   request fields and prior counts out of conflict diagnostics and telemetry.

### Migration and compatibility

Use a forward PostgreSQL migration from the then-current schema (12 on the
examined base). Follow the [upgrade and rollback procedure](../../operations/persistence-and-migrations.md#backup-restore-and-rollback).
Quiesce all application and operator writers, drain in-flight work and
resolve uncertain commits before taking and verifying the pre-upgrade
backup. Keep writers stopped through migration, read-only checks and
upgrade acceptance. Reject incompatible schema versions at startup.
Preserve existing rows and unique keys.

Add `request_digest_version` and `request_digest` to
`oxide_batch.ob_retention_action`. Mark pre-upgrade rows explicitly as
legacy and leave their request digests absent. Require a supported version
and exactly 32 non-null digest bytes on every new insert. Enforce that
distinction at the database boundary, including direct adapter writes.
Restrict subsequent updates to the existing foreign key detachment.
Test grants without committing application changes.

Extend `RetentionRecordDraft::from_durable` to accept either a legacy
identity or a versioned request digest. Preserve that distinction in
`RetentionRecord` and both repository readers. The upgraded
`append_retention_action` must reject legacy drafts and persist the
version and digest together for new rows.

Before any writer resumes, including a canary, rollback may restore the
verified pre-upgrade backup while writers remain stopped. Reconcile the
migrated or restored state against the quiesced snapshot before reopening
writes. Check schema compatibility, reserved action keys, receipt IDs,
outcomes, counts, request digests where present, legacy classification
on the upgraded schema, and the effects of committed purges. Stop if a
receipt is missing, a deleted row reappears or any discrepancy remains.

Once writers resume, the pre-upgrade backup alone is no longer a valid
rollback target. If recovery is needed, stop writers again, preserve the
upgraded database and its audit evidence, and reconcile all post-upgrade
commits, uncertain outcomes, request digests, receipts and purge deletions.
Require a verified forward repair or a separately tested recovery that
preserves those commits and their operation keys before resuming writes.

For legacy holds and releases with a surviving target, compare the
action, operation ID, actor, reason and original instance ID directly.
Legacy purges retain `plan_digest` but lack the request digest needed to
verify intent. Return `OperationIdConflict` for both `APPLIED` and
`REJECTED` legacy purges. Only a verified exact match can return
`Rejected`. Detached legacy holds and releases also conflict. In all
these conflicts, withhold the receipt and perform no new action.
Never infer missing selectors from history or the retry.
Operators must reconcile against retained audit evidence
before considering a separately planned operation. This proposal gives up
automatic replay of those legacy receipts. **Owner acceptance of that
upgrade limitation is required.** Corrupt or unsupported encodings fail
as repository errors.

Mirror detachment and request comparison in memory. Review all draft
constructors, low-level writers, reader projections and the public facade
together before changing the API. No new destructive command, supported
adapter, ledger promotion or archive capability follows from this decision.

## Alternatives considered

- Comparing the stored plan digest and batch alone lets changed CLI
  selectors accompany an old digest and leaves detached holds ambiguous.
- Keeping the live foreign key prevents eligible instance deletion.
  Retaining full plans would duplicate potentially sensitive history.
- A process cache loses the receipt on restart and cannot coordinate
  concurrent clients. A separate receipt store would need another atomic
  write and its own retention rules.

## Validation required before implementation is complete

- Move the reproducer into the appropriate service and CLI suites.
  Verify canonical vectors, empty and nonempty purges, lost stdout,
  reconnect, actor/reason/target conflicts, declined confirmation, dry-run
  and redaction. Verify a completed CLI retry skips the survey, a dry-run
  still surveys, and first apply rejects a 1 ms age change with both
  unchanged and changed candidates. Test equivalent units and rejection
  of bare v1 digests and legacy flags. Verify that the reviewed plan and
  receipt share the same v1 `plan_digest` and that apply compares the
  separate `review_digest`. Test attached and detached legacy targets.
  Assert that replay cannot mutate a later hold or batch.
- Inject a clock with a nonzero submillisecond fraction for hold, release
  and purge. In memory and PostgreSQL, compare `applied_at` on the first
  service receipt, a fresh audit read and an exact replay. Check the CLI
  projection separately so it cannot mask a service timestamp mismatch.
- Verify that a fresh purge guard failure leaves no audit row or effect.
  Use test-only fixtures outside the service for both `REJECTED` cases
  below. Give each rejected row zero deletion counts and a valid batch bound.
- Before migration, seed `APPLIED` and `REJECTED` purges with v1 plan
  digests and no request digest. Use the pre-upgrade
  `RetentionRecordDraft::from_durable` and `append_retention_action`
  to commit the rejected row. After migration, verify both rows are
  legacy and that a new insert marked as legacy fails.
  Retry each key through the service and CLI with valid inputs. Both
  must yield `OperationIdConflict` without disclosing a receipt or
  changing state.
- After migration, use the extended `RetentionRecordDraft::from_durable`
  to build a `REJECTED` purge for a fresh operation ID. Supply the v1
  plan digest and compute the [request digest](#identity) with that ID,
  the matching review digest and the rest of the fixture request.
  Commit it through the upgraded `append_retention_action`. Read it
  back in a new transaction and verify the version and both digests.
  An exact retry must return `Rejected` in the service and a guard
  rejection in the CLI. Changed intent must yield `OperationIdConflict`
  without disclosing the receipt. Neither retry may change state.
- For rows with a request digest, replay a hold and its release before
  and after purging the target. Verify that only the receipt's instance
  ID becomes null. The action ID, timestamp, counts and stored outcome
  must stay unchanged. A different target must still conflict.
- Force both callers past the initial miss. Check exact and conflicting
  duplicates, transaction rollback, one audit row and one effect, including
  the stale-survey window and a single available database connection.
  For both hold actions, purge after the winner commits and before the
  loser writes (release a winning hold first). Verify detached replay
  for identical intent, conflict for changed intent and the original
  `JobInstanceNotFound` if no receipt exists.
  Exercise the audit identity violation alongside a different unique
  violation and a foreign-key failure. Only the identity violation may
  trigger the race lookup for these insert errors.
  Inject lookup, insert, rollback, deadline and ambiguous commit failures.
- Exercise PostgreSQL 15 and 18 migrations, legacy and malformed rows,
  least privilege, schema refusal, bounded queries and existing purge
  safety tests. Rehearse pre-resumption restore and reject a stale backup
  after a canary commits a purge. Reconcile operator recovery guidance,
  compatibility evidence and release notes before shipping.

## Revisit triggers

Revisit if the support policy requires automatic recovery of unverifiable
legacy receipts, the plan encoding changes, or a new adapter cannot commit
the effect and receipt together.
