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
   plan digest bytes.

Use the same typed inputs for the CLI and embedded calls. Equivalent
duration spellings, status permutations, repeated statuses and hex case
must agree. Counts, clock readings, mutable hold state and order of CLI
flags do not participate.

Preserve v1 plan bytes. The digest encodes whole seconds of minimum age.
Suppose an operator reviews a plan at `1h` and first applies it with
`3600001ms` under a new, uncontested operation ID. With other inputs
unchanged, the fresh survey can still select the same ordered candidates
and versions.
The digests then match and apply can succeed if all transactional guards
pass. The PostgreSQL adapter uses the supplied `3600001ms` for its
millisecond eligibility cutoff. If the candidates or versions differ,
the CLI returns `PLAN_STALE` without deleting anything. After a successful
apply, the request digest binds the actual age used. Retrying that ID
with `1h` conflicts even if the v1 plan digest is unchanged.

### Processing and races

1. For destructive CLI commands, enforce authorization, input validation
   and confirmation before any survey or receipt lookup. For purge apply,
   require exactly 64 ASCII hex digits for the reviewed digest.
   Dry-run requires the same safeguards and checks the current survey
   and guard without a receipt lookup, mutation or audit append.
2. For a non-dry-run `retention apply`, the CLI must pass the validated
   selection, reviewed digest, operation ID, actor and reason directly to
   the service **before any fresh survey or comparison with a live plan**.
   Embedded callers supply a sealed plan. The service first looks up the
   audit key. A hit bypasses the survey entirely, even when the purge has
   already removed the reviewed candidates. Every existing row reserves
   its key. Check request identity and all surviving audit fields before
   returning any result. Different intent yields `OperationIdConflict`
   without the prior record. For an exact match, return the original action
   ID, timestamp at durable precision, counts and stored outcome. Report
   an applied action as `Replayed` without recreating a hold. Preserve a
   recorded rejection as `Rejected` with a guard rejection in the CLI.
   Neither path may stage effects or append another row. Unknown durable
   outcomes fail as repository errors.

   For `HOLD` and `RELEASE_HOLD`, project the instance ID from the audit
   row's nullable `job_instance_id`. While attached, the receipt includes
   the original ID. After detachment, an exact replay returns `None` from
   `RetentionRecord::job_instance_id()` and `null` in the
   [CLI receipt](../../../crates/oxide-batch-cli/src/project.rs) field
   `data.record.instance_id`. The request digest still binds the original
   ID. Never copy the retry's ID into the receipt. Detached legacy rows
   lack that digest and follow the conflict rule below.

3. Only a confirmed miss permits fresh work. For CLI purge, the service
   obtains a bounded plan and compares its digest with the reviewed one.
   A mismatch stops apply and follows the race check below. For both
   CLI and embedded purge, the adapter must revalidate the plan and
   eligibility in the transaction that deletes and appends. Preserve hold
   locks, lineage guards and the batch ceiling. A new ID cannot recover
   an old receipt.
4. Two callers can both observe absence. A losing request can see a stale
   survey, stale locked candidate, duplicate audit key or in-memory
   revision conflict. Release the losing unit first, rolling back all staged
   effects. On a pre-write survey mismatch or a known abort from one of
   these races, perform one fresh lookup with the same identity rules.
   A matching winner supplies the recorded outcome. If absent, return
   the original error (`PLAN_STALE` for a digest mismatch). Never loop
   or retry a mutation automatically.
5. Only the named audit identity constraint identifies a duplicate insert.
   Surface other database, decode, timeout and rollback failures. Preserve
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
Mark pre-upgrade rows explicitly as legacy during migration. Afterward,
require a supported version and exactly 32 non-null digest bytes on every
new insert. Enforce that distinction at the database boundary, including
direct adapter writes. Restrict subsequent updates to the existing foreign
key detachment. Test grants without committing application changes.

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
A legacy purge or detached legacy hold or release lacks enough evidence.
Return `OperationIdConflict` without disclosing the receipt or performing
a new action. Never infer missing selectors from history or the retry.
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
  still surveys, and a first apply with a fractional age change covers
  both matching and changed candidate sets. Check recorded rejections
  and both attached and detached legacy targets. Assert that replay
  cannot mutate a later hold or batch.
- For rows with a request digest, replay a hold and its release before
  and after purging the target. Verify that only the receipt's instance
  ID becomes null. The action ID, timestamp, counts and stored outcome
  must stay unchanged. A different target must still conflict.
- Force both callers past the initial miss. Check exact and conflicting
  duplicates, transaction rollback, one audit row and one effect, including
  the stale-survey window and a single available database connection.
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
