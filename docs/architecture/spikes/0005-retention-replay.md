# Spike 0005 — Can a retention receipt identify a retry after deletion?

**Scope** — [#755](https://github.com/luceat-lux-vestra/oxide-batch/issues/755),
one local reproduction on 2026-12-26. The project owner decides
[ADR-0019](../decisions/0019-retention-replay-intent.md). This spike
tests the existing behavior only.

## Result

The current receipt cannot establish exact request identity in every case.
The service looks up only the key. The CLI checks a fresh plan before
reaching that lookup. Both paths fail the same end-to-end scenario for
different reasons.

| Observation after deleting one completed execution | In memory | PostgreSQL 18.7 |
| --- | --- | --- |
| Original sealed plan through the service | Original record, replayed | Original record, replayed |
| Same key, new empty plan with a different digest | Replayed, 1 deletion reported | Replayed, 1 deletion reported |
| Same key, different actor or reason | Replayed | Replayed |
| Same candidates, minimum age increased by 1 ms | Same v1 digest, replayed | Same v1 digest, replayed |
| Hold or release key reused for another instance | Replayed | Replayed |
| Exact hold and release retries after purge | Both replay with the original ID | Both replay with a null ID |
| Identical CLI apply after broken stdout | PLAN_STALE | PLAN_STALE |
| Fresh ID with the stale digest, or dry-run with that digest | Optimistic conflict | Optimistic conflict |

Before applying the purge, the probe asserts that `1h` and `3600001ms`
select identical candidates and produce the same v1 plan digest.

One execution was deleted in the first apply. Subsequent reports of one
deletion reflect the earlier receipt. A separate database query found one
row per action, with one execution counted only on the purge row. Both
hold and release rows survived with null instance references in PostgreSQL.

For each instance action, the probe captures the original receipt, reads
the stored row after purge and retries the original request. In both
repositories the result was `Replayed` with the stored post-purge record.
The action ID, timestamp, counts and stored outcome matched the original
receipt. The probe clock advances in whole seconds, so this comparison
does not exercise submillisecond inputs. Neither replay returned a live
hold or recreated the instance.
Only the in-memory adapter retained the instance IDs.

The [probe](0005-retention-replay.rs) drives CLI preparation and dispatch
through the injected host, creates new services over the same repository,
and independently checks the committed deletion and receipt. No process
restart, concurrent race, role isolation or crash was exercised.

## Reproduce

Use a clean disposable checkout of
[`2b563ad5`](https://github.com/luceat-lux-vestra/oxide-batch/commit/2b563ad5b835e60c23cdda9cc82f44fd7a40397c)
in a clone that includes the head of PR #785 or its squash merge.
The base lacks the probe. From the checkout root, extract the reviewed
file by its Git blob ID, which stays the same across rebases and squash
merges as long as the file is unchanged. Keep it at the path below for
both the copy and the database comparison.

```sh
(
  set -euC
  probe_blob=5af358258106d861fa3c40b60247527e63a6b948
  source_path=docs/architecture/spikes/0005-retention-replay.rs
  test ! -e "$source_path" && test ! -L "$source_path" || exit 1
  git cat-file -e "$probe_blob^{blob}"
  git cat-file blob "$probe_blob" > "$source_path"
)
```

The observed environment was macOS arm64, Rust 1.101.0, default CLI
features and a temporary database on a local PostgreSQL 18.7 server.
The existing operator CLI suite passed all 17 tests.
The two additional cases intentionally assert the desired contract and
fail on the examined base. A setup failure does not reproduce the finding.

From the checkout root, copy the probe to an unused integration test path.

```sh
(
  set -eu
  probe=crates/oxide-batch-cli/tests/receipt_probe.rs
  test ! -e "$probe" && test ! -L "$probe" || exit 1
  cp docs/architecture/spikes/0005-retention-replay.rs "$probe"
  cargo test --locked -p oxide-batch-cli --test operator_cli
  cargo test --locked -p oxide-batch-cli --test receipt_probe memory_receipt -- --exact --nocapture
)
```

For the database case, use an isolated local test server with the default
socket port and the same local user for the client tools and SQLx. Set
`OB_SPIKE_SOCKET` to the absolute Unix socket directory. The fixture runs
migrations and performs a real purge. Use a new, empty database every time.

```sh
(
  set -eu
  cmp docs/architecture/spikes/0005-retention-replay.rs crates/oxide-batch-cli/tests/receipt_probe.rs
  case "${OB_SPIKE_SOCKET:?set the local test socket directory}" in
    *[!a-zA-Z0-9_./-]*) exit 1 ;;
    /*) test -d "$OB_SPIKE_SOCKET" ;;
    *) exit 1 ;;
  esac
  unset PGHOSTADDR PGSERVICE PGSERVICEFILE PGPORT PGDATABASE PGUSER
  export OB_SPIKE_SOCKET
  export PGHOST="$OB_SPIKE_SOCKET"
  suffix=$(uuidgen | tr -d '-' | tr '[:upper:]' '[:lower:]')
  test "${#suffix}" -eq 32
  case "$suffix" in *[!0-9a-f]*) exit 1 ;; esac
  export OB_SPIKE_DB="ob_spike_$suffix"
  createdb -h "$PGHOST" -T template0 "$OB_SPIKE_DB"
  trap 'dropdb -h "$PGHOST" "$OB_SPIKE_DB"' EXIT
  rc=0
  cargo test --locked -p oxide-batch-cli --test receipt_probe postgres_receipt -- --exact --nocapture || rc=$?
  psql -X -h "$PGHOST" -d "$OB_SPIKE_DB" -c 'SELECT action, job_instance_id IS NULL AS detached,
    deleted_job_executions, count(*) FROM oxide_batch.ob_retention_action
    GROUP BY 1,2,3 ORDER BY 1'
  exit "$rc"
)
```

The final comparison checks four values together so the earlier purge
defects cannot mask the replayed target IDs. The required result is
`(true, Success, None, None)`. The first value checks for
`OperationIdConflict` on a different plan. The second covers the identical
CLI retry. The last two are the replayed hold and release instance IDs.

On this base, both repositories produced `false` and `OptimisticConflict`
for the first two values. PostgreSQL returned `None` for both targets.
Memory returned `Some(original ID)` for each. A future fix must also pass
the remaining checks for changed inputs, original receipt ID and deletion
count.

## Validation after implementation

Keep `--plan-digest` for the base reproduction above. If ADR-0019 is
implemented, follow its [validation plan](../decisions/0019-retention-replay-intent.md#validation-required-before-implementation-is-complete)
when moving the probe into the service and CLI suites. Before the first
apply, capture `review_digest` from `retention plan` and pass it via
`--review-digest` in place of `--plan-digest`. Reuse that value for the
lost-response retry, fresh-ID stale check and dry-run. Keep comparing
the receipt’s `plan_digest` with the original v1 plan digest.
