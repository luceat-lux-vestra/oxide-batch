# Spike 0006 — Which definition does a restart keep?

One local reproduction for [#716](https://github.com/luceat-lux-vestra/oxide-batch/issues/716)
on 2026-12-27. The project owner decides [ADR-0018](../decisions/0018-explicit-repository-execution-definition-binding.md).
The [probe](0006-execution-binding.rs) uses existing public calls on
[80861fc](https://github.com/luceat-lux-vestra/oxide-batch/commit/80861fccc8db854c5fbc414bbefd3cacf66fb099).
It exercises the current preview format before the canonical v1 cutover.

## Findings

The same strict restart completed admission on both adapters. PostgreSQL
lost the supplied audit revision and accepted a conflicting revision on
another instance. Memory accepted an upgrade without a restart source.

| Case | Required result | Memory | PostgreSQL 15.20 and 18.7 |
| --- | --- | --- | --- |
| Restart failed `r1/A` with `r3/A` | Attempt 2 records `r3` | `r3` | `r1` |
| Supply `r1/B` when `r1/A` and `r2/B` exist | `DefinitionDrift` | Rejected | Staged as `r2` |
| Select registered A → B on a fresh instance | `IncompatibleDefinition` | Staged | Rejected |

The fixture uses four instances of one job. A and B differ in component
revision. It checks that their digests differ and that relabeling either
manifest preserves its bytes. The first two instances establish `r1/A` and
`r2/B`. The restart commits on the first instance. A new transaction reads
all three bindings and the restart ordinal. An independent SQL join also
returned `r1`, `r2`, `r1` in execution ID order on each server.

The last two cases use separate fresh instances. Each rolls back even
when admission succeeds. A fresh read found neither attempt after rollback.
These cases establish incorrect admission only. No user job ran.

### Why the current checks miss this

- [PostgreSQL](../../../crates/oxide-batch/src/repository/postgres.rs)
  uses `ON CONFLICT DO NOTHING` in `ensure_definition`. Either
  [unique constraint](../../../crates/oxide-batch/migrations/0001_initial_metadata.sql)
  can stop insertion. The subsequent lookup by job and digest alone
  returns the row for `r1/A` or `r2/B` respectively. Comparing definition
  row IDs cannot recover the requested revision.
- [Memory](../../../crates/oxide-batch/src/repository/memory.rs) checks
  the selected edge inside the prior-attempt branch. With no prior
  execution, `build_upgrade_seeds` skips absent step history and admission
  proceeds.
- The [runnable-core suite](../../../crates/oxide-batch-test/src/certification/mod.rs)
  checks successful restart, distinct attempts and tasklet calls for
  a label change. It does not read back the label. The existing harness
  and repository suites passed 9 and 21 tests respectively. The PostgreSQL
  runnable-core test passed once on each server.

### Cutover inventory

On this base the following discovery query finds 65 textual calls.

```sh
git grep -nF '.create_job_execution(' 80861fccc8db854c5fbc414bbefd3cacf66fb099 -- '*.rs'
```

Seven occur in primitive certification, two in
[checkpoint/context certification](../../../crates/oxide-batch-test/src/certification/checkpoint_context.rs),
eight inside memory and PostgreSQL, and 47 under facade tests. The remaining
[flow helper](../../../crates/oxide-batch/src/flow.rs) dispatches to explicit
methods. Review trait implementations, parameter variants, nested jobs,
fork targets, test doubles and schema writers independently. This search
does not establish complete coverage.

## Reproduction

Use a disposable checkout of the base above in a clone containing this
proposal. Run from its root. The observed environment was macOS arm64,
Rust 1.101.0 and the facade's `postgres` feature. The assertions intentionally
fail on this base. Only the final tuple mismatch reproduces the finding.
The fields are the committed restart revision, drift rejection and fresh
upgrade rejection. The required tuple is `("r3", true, true)`.

```sh
(
  set -euC
  test "$(git rev-parse HEAD)" = 80861fccc8db854c5fbc414bbefd3cacf66fb099
  probe=crates/oxide-batch/tests/binding_probe.rs
  test ! -e "$probe" && test ! -L "$probe" || exit 1
  git cat-file blob 6f5bc95e0debe50fdff9ba1206e3566ff078d52c > "$probe"
  cargo test --locked -p oxide-batch --features postgres --test harness --test repository
  cargo test --locked -p oxide-batch --features postgres --test binding_probe memory_binding -- --exact --nocapture
)
```

Memory returned `("r3", true, false)`. Leave the probe in place for the
next command. Use the server version's client tools and a new private
local cluster for each run. The probe creates schema objects and commits
fixture data. No existing server or credentials are needed.

```sh
(
  set -eu
  test "$(git rev-parse HEAD)" = 80861fccc8db854c5fbc414bbefd3cacf66fb099
  test "$(git hash-object crates/oxide-batch/tests/binding_probe.rs)" = 6f5bc95e0debe50fdff9ba1206e3566ff078d52c
  unset PGHOSTADDR PGSERVICE PGSERVICEFILE PGPORT PGDATABASE PGUSER
  socket=$(mktemp -d /tmp/ob716.XXXXXXXX)
  export PGHOST="$socket" OB_SPIKE_SOCKET="$socket" PGDATA="$socket/data"
  suffix=$(uuidgen | tr -d '-' | tr '[:upper:]' '[:lower:]')
  test "${#suffix}" = 32
  case "$suffix" in *[!0-9a-f]*) exit 1 ;; esac
  export OB_SPIKE_DB="ob_spike_$suffix"
  initdb --no-locale --encoding=UTF8 --auth-local=trust --auth-host=reject
  pg_ctl -l "$socket/server.log" -o "-k $socket -h ''" -w start
  trap 'pg_ctl -m fast -w stop && echo "Stopped disposable cluster in $socket"' EXIT
  createdb -T template0 "$OB_SPIKE_DB"
  rc=0
  cargo test --locked -p oxide-batch --features postgres --test binding_probe postgres_binding -- --exact --nocapture || rc=$?
  psql -X -v ON_ERROR_STOP=1 -d "$OB_SPIKE_DB" -c '
    SELECT e.attempt, e.status, d.definition_revision
    FROM oxide_batch.ob_job_execution e
    JOIN oxide_batch.ob_job_definition d ON e.definition_id = d.id
    ORDER BY e.id'
  export OXIDEBATCH_POSTGRES_TEST_URL="postgresql:///$OB_SPIKE_DB?host=$socket"
  cargo test --locked -p oxide-batch --features postgres --test postgres_repository shared_runnable_core_repository_contract_passes_on_postgres -- --exact --nocapture
  exit "$rc"
)
```

Both PostgreSQL versions returned `("r1", false, true)` and reported
`drift staged as r2`. Discard the stopped cluster and disposable checkout
after inspection. This experiment did not exercise other adapters, races,
crashes, migrations from older stores or any proposed fix. Move these
assertions into the applicable certification suites during implementation.
