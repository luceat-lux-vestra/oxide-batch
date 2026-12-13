# ADR-0018: Explicit Repository Execution Definition Binding

- **State:** Proposed
- **Date:** 2026-12-12
- **Owners:** repository, runtime, adapter certification and release maintainers
- **Deciders:** project owner
- **Work item:** [#716](https://github.com/luceat-lux-vestra/oxide-batch/issues/716)
- **Extends:** [ADR-0004](0004-job-definition-restart-compatibility.md), [ADR-0017](0017-canonical-compiled-plan-manifest-v1-reset.md)
- **Partially supersedes on acceptance:** the definition-free primitive/bootstrap execution creation contract in the M8 Gate-A and repository model; preserves all lifecycle, durability and support evidence obligations.

## Context

The pre-v1 repository port permits a definition-free execution creation method alongside explicit definition binding and upgrade methods. At #716 topic head `deb57f47b7b1fa44a46c49ac245584ce9d418660`, memory and PostgreSQL route the plain method through `DefinitionIdentity::legacy()`; MySQL, SQLite, SQL Server and MongoDB create a row/document without a definition reference. The legacy value has no job name and encodes a format-1 repository-port sentinel, not the semantics of an executable plan. PostgreSQL already requires a non-null definition foreign key; the other relational runnable-core schemas permit a nullable reference and MongoDB permits omission.

The earlier primitive certification and checkpoint/context certification call the plain method for genuine lifecycle and restart scenarios. Runtime and flow launch paths already supply explicit definitions or selected upgrades. The old primitive is therefore not a harmless unused alias. Removing only one adapter's fallback would neither preserve parity nor enforce ADR-0004's per-attempt definition identity. ADR-0017 permits retirement of historical preview encodings, not weakening of restart correctness.

The [pre-M8 review in #749](https://github.com/luceat-lux-vestra/oxide-batch/blob/37605a1c9ca51a1c3de02f1b0c00ec2bc6292441/docs/project/pre-m8-resumption-review.md) further identifies dependency-feature-dependent definition bytes and the need to verify exact-definition admission separately from optional registry capabilities. The canonical codec belongs to #716 under ADR-0017; this proposal does not change that grammar or invent a new identity.

## Proposed decision

1. Retire the public definition-free `RepositoryUnitOfWork::create_job_execution(instance_id)` entry point at the 0.8 preview reset. Keep the existing `create_job_execution_with_definition(instance_id, definition)` name/signature as the ordinary admission path and preserve explicit compatible-upgrade admission. Do not retain a forwarding compatibility shim, invent a canonical sentinel, or add a test-only production capability. Internal adapter helpers may share mechanics without allowing definition-free persisted attempts.
2. Every newly admitted attempt, including those created directly by repository consumers and certification, binds to a validated, job-name-matching, exact definition in the same unit of work. Preserve lifecycle/ownership/attempt numbering, transaction and error precedence contracts as applicable. On failed/stopped restart, require the existing manifest-digest comparison or explicitly selected permitted upgrade; revision labels alone never establish compatibility. No upgrade to or from a historical sentinel. First launch and exact-digest restart do not require an upgrade edge or optional definition-registry capability; mandatory exact binding is not optional registry support. Different-digest restart requires an explicitly selected, permitted direct edge under ADR-0004/0017; reject it if either definition selects durable-effect semantics under ADR-0017 section 10. A fork or synthetic definition is not an implicit upgrade.
3. Convert primitive and checkpoint/context certification and all direct test consumers to explicitly supplied genuine definitions. Use normal validated definitions matching the scenario's job and step declarations; do not build an unrelated fake manifest to bypass validation. Preserve every existing lifecycle, concurrency, crash, recovery, rollback and context assertion and its independent oracle. An adapter implementing only the earlier definition-free bootstrap subset is no longer sufficient for this release's repository port; runnable and support-level distinctions and all operational evidence remain.
4. Ensure the repository cannot create an unbound execution through any public admission path. Inspect all schema/document writers, reads and bypass paths. PostgreSQL's existing non-null reference remains. For other adapters, determine the minimal governed schema/validator transition needed to enforce the invariant, with explicit handling of null, missing, dangling, malformed or historical definition data before lifecycle mutation. Do not edit released migration bytes or claim a schema bump is implied by ADR-0017; if required, propose and validate a separately scoped migration decision. Never backfill fabricated definitions. The already-approved preview metadata reset is the upgrade boundary; business data is outside it.
5. Retire the legacy constructor, special parser handling for execution semantics and sentinel references when the canonical manifest cutover eliminates their remaining legitimate diagnostic/migration dependencies. Old preview manifests may only be recognized for explicit rejection under ADR-0017.

## Alternatives

- Remove only the in-memory fallback: rejected; PostgreSQL uses the same sentinel and other adapters permit unbound attempts.
- Preserve a public definition-free bootstrap path: rejected; it creates real restartable metadata without the definition needed for the portable restart contract.
- Replace the sentinel with a canonical-looking synthetic plan: rejected; falsely identifies an execution with semantics that were never supplied.
- Rename both admission methods or redesign the entire repository SPI: deferred; unnecessary public churn for this reset.

## Acceptance and bounded implementation

- Inventory all production and test callers, trait implementations, fixtures, public API snapshots and documented examples against the actual composition. Default-branch code search is only a discovery aid, not exhaustive topic evidence.
- Remove the plain primitive and adapter fallback paths together; migrate certification/direct callers without weakening assertions. Preserve explicit strict and upgrade paths. Validate that all six adapter families reject incompatible definition admission and retain restart, drift, rollback and checkpoint/context behavior. Verify supported same-digest revision-label behavior.
- Exercise first launch and exact-digest restart with optional registry/upgrade capability masked; demonstrate permitted direct-edge restart and rejection of absent/reversed/transitive-only edges and durable-effect changes (the latter in #715 integration evidence). Missing, null, dangling, malformed, wrong-job and legacy bindings must create zero attempts and leave lifecycle state unchanged. Preserve the same-digest revision-label contract.
- Prove the persisted binding invariant across SQL and MongoDB, including invalid/missing historical metadata rejection and failed-operation transaction behavior. Verify exact schemas and migration dispositions separately; no new unsupported support claims.
- Complete the single canonical manifest projection and explicit legacy rejection under ADR-0017, not another wrapper format. Record the breaking public API and preview metadata reset in release/support/upgrade guidance, update current normative repository and certification docs, affected ledger/evidence and facade snapshots.
- Run focused contract/regression checks and required exact-candidate CI before merge, including enabled adapter feature combinations and affected real database suites. No claimed completion from source inspection alone.

#716 owns the base canonical codec and admission cutover (S1); #715 owns local durable-effect projection and integration (S2), including the durable-effect negative admission cases once that model is wired. #201/#758 require both before release. This division does not relax any acceptance criterion for the final composition.

This decision is proposed, not implementation or release authorization. M9 remote semantics and unrelated capability expansion remain outside scope.
