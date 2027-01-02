# ADR-0020: Pre-1.0 PostgreSQL Metadata Schema v1 Consolidation

- **State:** Accepted
- **Date:** 2027-01-02
- **Owners:** repository, PostgreSQL, CI, and release maintainers
- **Decider:** project owner
- **Work items:** #201, #716, #755, #784, #715
- **Extends:** [ADR-0017](0017-canonical-compiled-plan-manifest-v1-reset.md)
  (resolving §13 metadata schema disposition for the pre-1.0 reset) and
  [ADR-0006](0006-repository-capability-model.md)
- **Related decisions:**
  [ADR-0018](0018-explicit-repository-execution-definition-binding.md) and
  [ADR-0019](0019-retention-replay-intent.md)

## Context

Preview development across M2 through M7 accumulated 13 sequential PostgreSQL
SQLx migration files (`0001_initial_metadata.sql` through
`0013_operator_fork_action.sql`, advancing `SUPPORTED_SCHEMA_VERSION` to `12`)
together with the M5 historical upgrade campaign (`m5-upgrade.yml`,
`m5_upgrade_campaign.rs`, `tests/fixtures/upgrade/schema-1..3`, and
historical-commit runtime probes pinned to schemas 2 and 3).

OxideBatch is still pre-1.0 and has no external users or production metadata
stores that require in-place upgrades from `v0.7.0` or earlier previews.
[ADR-0017](0017-canonical-compiled-plan-manifest-v1-reset.md) already adopted a
clean pre-1.0 metadata reset for the next minor line (`v0.8.0`) so unused
preview manifest formats 1–4 do not constrain future architecture.

Remaining M8 work requires multiple PostgreSQL schema changes:

- `#784`: partial index on `ob_flow_decision(source_step_execution_id)` for
  windowed purge surveys;
- `#755` ([ADR-0019](0019-retention-replay-intent.md)): mandatory
  `request_digest_version` and `request_digest` columns on
  `ob_retention_action`;
- `#716` ([ADR-0018](0018-explicit-repository-execution-definition-binding.md)):
  removing `ob_job_definition_manifest_unique` (`UNIQUE (job_name, manifest_digest)`)
  so multiple revision labels can bind the same canonical digest; and
- `#715` (S2): local durable-effect persistence tables.

Stacking additional forward migrations and legacy-row compatibility branches
onto 13 preview migrations—while maintaining M5 schema-1/2/3 upgrade fixtures
for metadata that [ADR-0017](0017-canonical-compiled-plan-manifest-v1-reset.md)
already resets—imposes unnecessary code, test, and CI complexity before
adoption.

## Decision

1. **Consolidate to a single baseline schema v1 with runtime-readable baseline
   identity:** Replace the 13 preview PostgreSQL migration files
   (`0001`–`0013`) with one consolidated
   [initial schema](../../../crates/oxide-batch/migrations/0001_initial_metadata.sql)
   and reset PostgreSQL `SUPPORTED_SCHEMA_VERSION` to `1`
   (`ob_schema_version.version = 1`). Add a runtime-readable
   `baseline_id varchar(64) COLLATE "C" NOT NULL CHECK (octet_length(baseline_id) BETWEEN 1 AND 64)`
   column to `oxide_batch.ob_schema_version` populated directly by
   `0001_initial_metadata.sql` and matched against a compiled
   `SUPPORTED_BASELINE_ID` constant in
   [the PostgreSQL adapter](../../../crates/oxide-batch/src/repository/postgres.rs).
   Both `PostgresJobRepository::connect` (under the least-privilege runtime
   role, without touching `_sqlx_migrations`) and `PostgresMigrator::migrate`
   read `(version, baseline_id)` from `oxide_batch.ob_schema_version` and fail
   closed unless `version == SUPPORTED_SCHEMA_VERSION (1)` and
   `baseline_id == SUPPORTED_BASELINE_ID`.
2. **In-place M8 evolution until `v0.8.0` freeze:** Until `v0.8.0` is tagged
   and published, M8 schema changes (`#784`, `#755`, `#716`, `#715`) apply
   directly to `0001_initial_metadata.sql` while keeping
   `SUPPORTED_SCHEMA_VERSION = 1`. Every PR that modifies
   `0001_initial_metadata.sql` must advance `baseline_id` and
   `SUPPORTED_BASELINE_ID` together (e.g., `v0.8.0-m8-r1`, `v0.8.0-m8-r2`, ...,
   freezing to `v0.8.0-v1` for release), enforced by a test pinning the
   migration file digest to the current `SUPPORTED_BASELINE_ID`. Each feature
   PR introduces its schema changes together with its runtime code and tests so
   every PR stays independently buildable and green. Because editing
   `0001_initial_metadata.sql` also changes its SQLx checksum in
   `_sqlx_migrations`, any pre-`v0.8.0` development or workload database
   initialized from an earlier consolidated v1 revision cannot be migrated in
   place and must be reset using the procedure in §3. Once `v0.8.0` is
   released, `0001_initial_metadata.sql` and `SUPPORTED_BASELINE_ID` are frozen
   and subsequent schema changes follow immutable forward migrations under
   [ADR-0006](0006-repository-capability-model.md) and
   [Persistence and Migration Operations](../../operations/persistence-and-migrations.md).
3. **No in-place upgrade or legacy-row compatibility from `v0.7.0` previews or
   earlier M8 baselines:** `v0.8.0` requires a fresh or reset `oxide_batch`
   metadata schema; business tables outside OxideBatch metadata are unaffected.
   Runtime code, repository adapters, and durable record types do not keep
   legacy-row compatibility branches (such as nullable `request_digest` legacy
   retention rows or preview-manifest backfills). Startup detection is enforced
   mechanically before any repository mutation:
   - pre-reset databases at preview schema `1` lack the `baseline_id` column on
     `ob_schema_version` (`SQLSTATE 42703`) and fail closed in both
     `PostgresJobRepository::connect` and `PostgresMigrator::migrate`;
   - pre-reset databases at preview schemas `2..12` fail closed because they
     both lack `baseline_id` and report `current > SUPPORTED_SCHEMA_VERSION (1)`;
   - pre-`v0.8.0` development databases at an earlier consolidated v1
     `baseline_id` fail closed on `baseline_id != SUPPORTED_BASELINE_ID` in
     `PostgresJobRepository::connect` and on baseline/SQLx checksum mismatch in
     `PostgresMigrator::migrate`.

   **Reset and reprovisioning procedure:** stop all writers against the target
   database, then choose the reset scope matching the deployment topology:
   - **Shared databases hosting application business tables** (including atomic
     same-resource deployments): **do not** drop or recreate the database.
     Reset only the OxideBatch metadata schema (`DROP SCHEMA oxide_batch CASCADE;`
     after confirming no business object depends on `oxide_batch`, followed by
     recreating `oxide_batch` and reapplying role grants when using separated
     roles) so all application business schemas, objects, and committed data
     remain preserved.
   - **Disposable or metadata-only databases** (containing no application
     business data): recreating the entire database is also permitted.

   Finally, run `PostgresMigrator::migrate` (and post-migration role hardening
   where used) to install the current `0001_initial_metadata.sql` and
   `_sqlx_migrations` cleanly.
4. **Retire the M5 preview-schema 1/2/3 upgrade campaign:** In a dedicated
   schema-consolidation PR, retire the M5 historical schema-1/2/3 upgrade
   campaign workflow and fixtures (`.github/workflows/m5-upgrade.yml`,
   `crates/oxide-batch/tests/m5_upgrade_campaign.rs`,
   `crates/oxide-batch/tests/postgres_schema_upgrade.rs`,
   `crates/oxide-batch/tests/postgres_upgrade_rollback.rs`,
   `crates/oxide-batch/tests/upgrade/`, `tests/fixtures/upgrade/`, and the
   corresponding `xtask upgrade` historical-path checks), reconciling CI
   policies and operational documentation consistently. Previously retained M5
   campaign evidence under [M5 campaign evidence](../../engineering/campaigns/m5/README.md)
   remains preserved as immutable historical evidence of its original release
   date and is not rewritten.
5. **Preserve active PostgreSQL operational verification:** Retiring the
   preview-schema 1/2/3 upgrade chain does not weaken active durability or
   operational checks. Clean installation of `0001_initial_metadata.sql`,
   idempotent re-application of `PostgresMigrator::migrate`, fail-closed
   schema-incompatibility rejection (`version > 1`, missing or mismatched
   `baseline_id`, and SQLx checksum mismatch in `PostgresMigrator::migrate`),
   least-privilege role enforcement
   (`tests/fixtures/postgres/design-gate/roles.sql`), and real
   `pg_dump`/`pg_restore` backup-and-restore verification remain mandatory for
   the consolidated v1 schema.

## Consequences

- PostgreSQL metadata aligns with
  [ADR-0017](0017-canonical-compiled-plan-manifest-v1-reset.md): one canonical
  manifest v1 and one consolidated PostgreSQL schema v1 for `v0.8.0`.
- [ADR-0018](0018-explicit-repository-execution-definition-binding.md) (`#716`)
  and [ADR-0019](0019-retention-replay-intent.md) (`#755`) implement directly
  against `0001_initial_metadata.sql` without preview-schema migration paths,
  legacy-row enums, or data backfills.
- The dedicated schema-consolidation PR must reconcile active CI workflows,
  `xtask`, [Persistence and Migration Operations](../../operations/persistence-and-migrations.md),
  and the [PostgreSQL physical metadata model](../postgres-physical-metadata-model.md)
  so no active contract still references schema `12` or `m5-upgrade.yml`.
- Development and workload databases (`oxide-batch-workloads`) initialized with
  preview schemas `1..12`—or with an earlier pre-`v0.8.0` consolidated v1
  `baseline_id`—must reset the `oxide_batch` metadata schema per §3 before
  running a newer M8 build or `v0.8.0`.
- `CHANGELOG.md`, release notes, and upgrade guidance for `v0.8.0` (`#758`)
  must state this breaking pre-1.0 metadata schema reset explicitly.

## Alternatives considered

- **Appending `0014+` forward migrations on top of `0001`–`0013`:** Avoids
  updating the M5 upgrade campaign immediately, but keeps 14+ preview migration
  files, legacy-row runtime branches, and historical schema-2/3 build probes
  for zero external users even though ADR-0017 already requires a metadata
  reset.
- **Deferring consolidation until M14 (1.0 GA):** Forces `#755`, `#716`,
  `#784`, and `#715` to ship temporary forward migrations and legacy-row
  compatibility code that would later be deleted.

## Validation

- In the dedicated schema-consolidation PR: verify clean installation of
  consolidated `0001_initial_metadata.sql` on PostgreSQL 15 and 18, idempotent
  re-migration, fail-closed rejection in both `PostgresJobRepository::connect`
  (under the least-privilege runtime role) and `PostgresMigrator::migrate` for
  (a) `ob_schema_version.version > 1`, (b) a preview schema-1 `ob_schema_version`
  table missing `baseline_id`, and (c) a mismatched consolidated v1
  `baseline_id`, plus fail-closed rejection in `PostgresMigrator::migrate` for
  (d) a mismatched SQLx migration checksum in `_sqlx_migrations`; verify
  the automated test binding `0001_initial_metadata.sql` contents to
  `SUPPORTED_BASELINE_ID`, least-privilege role grants, `pg_dump`/`pg_restore`
  round-trip, the full PostgreSQL repository/fault/retention/flow integration
  suites, `xtask` evidence checks, and exact-HEAD required CI
  (`Direct Merge Gate`).
- Before `v0.8.0` release (`#758`): freeze `0001_initial_metadata.sql` and
  `SUPPORTED_BASELINE_ID`, reconcile support/upgrade guidance and
  `CHANGELOG.md`, and verify clean startup against a fresh v1 schema.

## Revisit triggers

Revisit if OxideBatch acquires external production users requiring in-place
migration before `v0.8.0` is published, or once `v0.8.0` is tagged (at which
point immutable forward migrations resume automatically under
[ADR-0006](0006-repository-capability-model.md)).
