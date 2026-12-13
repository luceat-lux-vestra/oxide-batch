# Restart, delivery and repository review before resuming M8

**State** · Draft engineering assessment, 2026-12-13. For runtime, repository,
release and operations maintainers. Recommendations below leave accepted
contracts, support tiers and issue ownership unchanged.

**Recommendation** · Resolve the reproduced writer-uncertainty and lookahead
defects and the retention safety/replay findings before expanding M8 delivery.
Fold the feature-dependent fingerprint finding into #716. Review the binding
proposal in parallel. Keep destructive cleanup and M8 delivery claims gated
on their own evidence.

| Priority | Observed risk | First acceptance test | Owner |
| --- | --- | --- | --- |
| 1 | A writer reports an uncertain commit and the default path attempts rollback | Same unknown outcome with and without fault configuration and with failing error listeners; no retry, skip or rollback of the uncertain transaction | Chunk runtime |
| 1 | A checkpoint can skip an unconsumed lookahead | Reopen a new reader and obtain item 2 | Item components and test kit |
| 1 | A dependency feature changes a definition digest and accepted bytes | Cross-build write/read with the same digest and the same rejection set | Core and plan, [#716](https://github.com/luceat-lux-vestra/oxide-batch/issues/716) |
| 1 | A purge can apply after its minimum age ceases to hold | Regress the clock below minimum age; reject the stale plan with zero deletions. Separately keep age eligible and test both hold/purge serialization orders. | Retention and adapters |
| 2 | Retention replay can return an unrelated outcome or report a completed operation as stale | Distinguish exact retry, changed request and fresh stale plan | Service and CLI |
| 2 | Unknown persistence profiles pass negotiation | Reject an unsupported family version before creating an attempt | [#715](https://github.com/luceat-lux-vestra/oxide-batch/issues/715) |
| 2 | Retry lookup errors and long skip runs can distort policy or resource use | Inject a failed lookup and measure consecutive skips at fixed chunk size | Fault handling |

## What was compared

- [Development tree](https://github.com/luceat-lux-vestra/oxide-batch/tree/cb7b9f0021efb81f32d5fa7d6d1cf28191b6b8e3)
  at `cb7b9f0` is the base for paths, line numbers and tests below.
- [v0.7.0](https://github.com/luceat-lux-vestra/oxide-batch/releases/tag/v0.7.0)
  resolves to `dd662434899a0498c14dc6f1a2e35a59c58f7301`. It was published
  on 2026-11-15 from a separate lineage. Its [support matrix](https://github.com/luceat-lux-vestra/oxide-batch/blob/v0.7.0/docs/release/support-matrix.md)
  covers M7 and schema 12. The development workspace still declares `0.6.0`.
  Changing package versions belongs to release preparation.
- [#716 implementation](https://github.com/luceat-lux-vestra/oxide-batch/tree/deb57f47b7b1fa44a46c49ac245584ce9d418660)
  and [proposed ADR-0018](https://github.com/luceat-lux-vestra/oxide-batch/blob/4c164266cf2ccd36b47388866f03a4e25d183ccc/docs/architecture/decisions/0018-explicit-repository-execution-definition-binding.md)
  were inspected separately. Neither branch was combined with the tested tree.

The first three findings reproduced on **both** source revisions using
Rust 1.100.1 on macOS arm64. The tag comparison used `cargo +stable` because
the tagged 1.97.1 toolchain was unavailable. This tests source behavior under
a common compiler. It does not reproduce the release build or establish a
production incident. The other probes target the development tree only.

## Writer uncertainty

The [fault contract](../architecture/fault-tolerance.md) requires an unknown
outcome to survive classification. In [chunk_runtime.rs](../../crates/oxide-batch/src/chunk_runtime.rs)
the writer error path (2714–2749) reaches `classify`. Without a fault runtime
the fallback (3115–3117) returns `FailAndRollback` before policy evaluation.
The rollback path then treats the transaction as recoverable.

**Reproduction.** In a disposable checkout, copy
`unknown_commit_category_is_never_retried_or_skipped` from
[chunk_fault_runtime.rs](../../crates/oxide-batch/tests/chunk_fault_runtime.rs)
to a second test. Keep the single input, writer and transaction trace. End the
builder after `ChunkStep::new(...)`, omit the sleeper, and observe
`report.outcome()` and `trace.count("rollback")` before assertions. The
configured control returns `Unknown`. The default path produced
`Failed(Writer)`, one writer call, **one rollback**, and zero retries.
This is a writer-reported category with a test transaction. The separate
transaction-manager commit error has its own handling and control test.

Handle uncertainty before optional policy and listener decisions. Check
failing error listeners too. Require zero retries, skips and rollbacks,
preserved uncertainty in the terminal record and explicit reconciliation
before replay. A local rollback cannot establish the fate of an external write.

## Lookahead and checkpoints

The [Spring Batch 6.0.4 restart tests](https://github.com/spring-projects/spring-batch/blob/v6.0.4/spring-batch-infrastructure/src/test/java/org/springframework/batch/infrastructure/item/support/SingleItemPeekableItemReaderTests.java#L78-L109)
supply an independent oracle. They reopen after a peek and expect the peeked
item next. Its [implementation](https://github.com/spring-projects/spring-batch/blob/v6.0.4/spring-batch-infrastructure/src/main/java/org/springframework/batch/infrastructure/item/support/SingleItemPeekableItemReader.java#L89-L158)
retains the pre-peek stream state. This matters because [stream update precedes commit](https://docs.spring.io/spring-batch/reference/6.0/readers-and-writers/item-stream.html).

[PeekReader](../../crates/oxide-batch/src/item_components/peek.rs) buffers the
value after calling the delegate. The [JSON Lines stream](../../crates/oxide-batch/src/item_components/jsonl.rs)
saves the delegate position, which already includes the buffered item.
The [PostgreSQL fixture](../../crates/oxide-batch-test/tests/postgres_item_components_restart.rs)
peeks and immediately consumes inside one call. It leaves no pending item
across update.

| Input bytes `1\n2\n3\n` | Saved byte offset | First item after reopening |
| --- | ---: | ---: |
| Consume 1, update | 2 | 2 |
| Consume 1, peek 2, update | 4 | 3 |

Append this diagnostic to a disposable copy of
[item_components_jsonl.rs](../../crates/oxide-batch-test/tests/item_components_jsonl.rs).
Run `cargo test --locked -p oxide-batch-test --test item_components_jsonl review_peek -- --nocapture`.

```rust
#[tokio::test]
async fn review_peek() {
    use oxide_batch::item_components::PeekReader;
    let fixture = ComponentFixture::new();
    for peek in [false, true] {
        let make = || jsonl_reader::<Value, _>(
            Cursor::new(b"1\n2\n3\n".to_vec()), JsonLinesFormat::new(), identity()
        );
        let (reader, stream, _) = make();
        let mut reader = PeekReader::new(reader);
        stream.open(fixture.stream_open_context(None)).await.unwrap();
        assert_eq!(reader.read(fixture.read_context()).await.unwrap(), ReadOutcome::Item(json!(1)));
        if peek {
            println!("{:?}", reader.peek(fixture.read_context()).await.unwrap());
        }
        let state = stream.update(fixture.stream_update_context()).await.unwrap();
        drop(reader);
        let (mut next, fresh, _) = make();
        fresh.open(fixture.stream_open_context(Some(&state))).await.unwrap();
        let item = read_next(&mut next, fixture.read_context()).await.unwrap();
        println!("peek={peek} byte={} next={item:?}", reader_checkpoint_byte(&state));
    }
}
```

This isolates the real component envelope. No database commit or process kill
was simulated. For `ITEM-DECORATOR-001`, either pair the buffer with a stream
that can snapshot the consumed position, or reject an unsafe update before
commit. Prove the exact output sequence after a real commit and hard stop with
typed and erased readers. Include repeated peeks, end of input and rollback.
Audit other buffered compositions (including aggregation and resource rollover)
for the same consumed-position invariant. Do not infer that they have the
same defect without an independent reproduction.

## Definition bytes under dependency changes

Run the same two test binaries twice in an unmodified checkout.

```sh
cargo test --locked -p oxide-batch --test advanced_flow --test plan_manifest --no-fail-fast
cargo test --locked -p oxide-batch --test advanced_flow --test plan_manifest --no-fail-fast --features serde_json/preserve_order
```

Both revisions passed 26/26 by default. Both passed 24/26 with
`preserve_order`. The two failures expose different sides of the same contract.

- [Format 4 writer](../../crates/oxide-batch/tests/advanced_flow.rs#L214-L221)
  produced `352c2927b784e039ade88419336dd70092ae0086c77545126213f0abbc553f46`
  for `nested-format4` instead of
  `5588696b6bedc009b4da64689e4e9eb46adb10454c2ea2b91025850cdc68436f`.
- [Reader rejection](../../crates/oxide-batch/tests/plan_manifest.rs#L153-L170)
  accepted `{"job":"daily_import","format":1}` where the oracle requires
  `NonCanonicalEncoding`. The format 2 golden vector alone still passed.

[Cargo unifies features](https://doc.rust-lang.org/cargo/reference/features.html#feature-unification)
across normal uses of the same dependency. An application can enable
[serde_json insertion ordering](https://docs.rs/serde_json/latest/serde_json/map/index.html)
even if the facade avoids it. The [advanced compiler](../../crates/oxide-batch-plan/src/advanced.rs#L28-L46)
serializes a JSON value. The [reader](../../crates/oxide-batch-core/src/definition.rs#L1608-L1616)
re-encodes the parsed value. With insertion order, that round trip can
preserve the very input order it needs to reject.

Give one codec ownership of recursive object ordering on write and validation
on read. Preserve array order and reject duplicate keys. Compare
[recursive sorting](https://docs.rs/serde_json/latest/serde_json/enum.Value.html#method.sort_all_objects)
with explicit typed encoding using golden bytes, depth and size limits and
a downstream consumer that enables the feature. [RFC 8785 §3.2.3](https://www.rfc-editor.org/rfc/rfc8785.html#section-3.2.3)
is useful for nested-object cases. Adopting its entire number and key ordering
scheme would need separate compatibility review. Preserve the released oracle
when assessing that line. For canonical v1, repeat the cross-build test with
new vectors rather than carrying forward preview readers.

## Retention and operator recovery

[Gate C](m8-gate-c-retention-portability.md) requires eligibility at apply.
The following controlled variations used the memory backend in
[shared service certification](../../crates/oxide-batch-test/src/certification/services.rs#L1329-L1399).

1. In `purge_deletes_in_instance_owned_order_within_batch_bounds`, plan both
   completed executions at age two hours with a one-hour minimum. Before
   apply, move only the fixture clock back 90 minutes using
   `fixture.clock.millis.fetch_sub(5_400_000, Ordering::Relaxed)`. A fresh
   survey found **zero** eligible rows. Applying the old plan still deleted
   **two**. [Memory apply](../../crates/oxide-batch/src/repository/memory.rs#L3967-L4002)
   rechecks version, status, holds and siblings but omits age.
2. Reuse `purge-apply` with the fresh empty plan and the same actor and reason.
   The digest changed. The service returned `Replayed` with the original
   count of two. This was an unrelated receipt, without a second deletion.
   [Service replay](../../crates/oxide-batch/src/service/retention.rs#L250-L294)
   looks up action and operation ID alone.
3. **Static CLI trace.** [retention_apply](../../crates/oxide-batch-cli/src/run.rs#L1319-L1386)
   recomputes the plan before the service lookup. After a successful nonempty
   delete and lost response, an identical retry can hit `PLAN_STALE` before
   seeing the receipt. This conflicts with the [operator recovery guidance](../operations/operator-cli-reference.md).

Bind a recorded operation to the reviewed intent, including plan digest or
hold target and the applicable actor/reason contract. After authorization and
confirmation, return the receipt for an exact retry, reject mismatched reuse
and revalidate a new request atomically. Keep dry runs read-only. Test one
audit record under concurrent duplicate requests. Test age regression without
a hold. In the separate hold race, keep all other eligibility conditions valid:
hold-first must prevent deletion; purge-first may delete eligible history,
and the subsequent hold request must observe the resulting instance state.
Assert the resulting audit and referential invariants for each order. [AWS's retry guidance](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/)
explains why different parameters on an existing token need distinct handling.

**PostgreSQL hypotheses requiring real sessions.** In the
[reference adapter](../../crates/oxide-batch/src/repository/postgres.rs#L6578-L6775)
the survey filters on time and job. Apply counts matching rows and later
deletes by ID. Check job and instance binding, age, and a hold committed
between confirmation and deletion. [Read Committed](https://www.postgresql.org/docs/18/transaction-iso.html#XACT-READ-COMMITTED)
allows different statement snapshots. Prove a serial outcome using controlled
barriers and both commit orders. Also plan a batch of one with an old failed
attempt and a retained completed restart. The [self-reference](../../crates/oxide-batch/migrations/0001_initial_metadata.sql#L68-L69)
uses [RESTRICT](https://www.postgresql.org/docs/18/ddl-constraints.html#DDL-CONSTRAINTS-FK).
Check that a protected predecessor cannot block every subsequent eligible
batch. Preserve lineage and unresolved effects in every case.

## Architecture and the next implementation decisions

**Keep dependency direction.** `cargo metadata --locked --no-deps --format-version 1`
and `cargo xtask deps` confirm that core, plan and repository ports keep
Tokio and database drivers outside their direct dependencies. Keep the
[ADR-0011](../architecture/decisions/0011-extraction-order-and-value-placement.md)
split. The main maintenance pressure is coordination inside the facade.
For example, the PostgreSQL module spans 10,689 lines and flow spans 6,078.
Separate admission, retention and fault-state queries at existing transaction
boundaries when changing those paths. Preserve the borrowed transaction
and shared contract runners. File size alone does not justify new crates.

**Settle execution binding before removing the primitive.**
[ADR-0017](../architecture/decisions/0017-canonical-compiled-plan-manifest-v1-reset.md)
accepts one projection from the compiled plan and explicit rejection of old
preview encodings. The #716 topic removes several format-dependent execution
decisions. A remaining issue is what the [repository port](../../crates/oxide-batch-repository/src/repository.rs#L886-L953)
can persist without a definition. Memory and PostgreSQL use a sentinel.
MySQL, SQLite, SQL Server and MongoDB can omit a binding. A synthetic v1 plan
would assign semantics the caller never supplied.

At `deb57f4`, `git grep -nF '.create_job_execution(' deb57f47b7b1fa44a46c49ac245584ce9d418660 -- '*.rs'`
found 61 textual calls. Seven are in primitive certification, two in
checkpoint/context certification, eight inside memory and PostgreSQL, one
is a distinct flow helper and 43 are under facade tests. This discovery
query misses qualified calls and implementations. Before accepting a cutover,
compile every adapter and inspect schema writers, direct consumers and public
snapshots. Prefer the proposed explicit binding over an invented default.
Require matching job and an immutable digest in the admission transaction.
First launches and exact-digest restarts need no upgrade edge, including with
optional registry capabilities masked out. A different-digest restart requires
a permitted explicit direct edge; if either definition involves durable effects,
reject even that edge under ADR-0017 §10. Exercise missing, dangling, wrong-job
and legacy bindings with zero attempt creation. Any schema change needs its
own migration decision.
The eventual preview reset concerns framework metadata only. It is **not an
instruction to reset an existing deployment**.

**Separate local persistence from remote delivery.** The [Gate B contract](m8-gate-b-durable-effect-delivery.md)
recognizes v1 for each of EffectJournal, Outbox and InboxDedup independently.
In [repository_capabilities.rs](../../crates/oxide-batch/tests/repository_capabilities.rs#L205-L292),
reuse the three single-requirement definitions. Set the outer contract to 1,
advertise all three profiles at 1 with a 5,000 ms inbox window, then repeat
at 2. All six calls returned `Ok(())`. The [helper](../../crates/oxide-batch-repository/src/repository.rs#L1965-L2017)
checks the outer version and each required profile's presence. No production
launcher call to that helper was found. This is an unreleased negotiation gap.

For each family, vary only its version while holding the others valid. Reject
an unknown required version before standalone or flow launch and restart.
Exercise the inbox window one millisecond below and at its floor. Then prove
that business changes, local intent and progress commit or roll back together,
including an enlistment conflict and loss of the commit acknowledgement.
The [transaction fixture](../../crates/oxide-batch/tests/gate_b_transaction.rs)
and M6 typed/boxed equivalence exercise different questions from durable
effect storage. [Outbox publication can repeat](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html).
Keep provider acknowledgements and consumer deduplication evidence with the
actual M9 integration. [RFC-0009](../rfcs/0009-transport-neutral-worker-protocol.md)
still requires a separate protocol decision.

**Bound failure paths.** Two source findings merit targeted experiments.

- [Retry lookup](../../crates/oxide-batch/src/chunk_runtime.rs#L3170-L3195)
  collapses both storage error and missing key to the initial ordinal.
  [PostgreSQL lookup](../../crates/oxide-batch/src/repository/postgres.rs#L1143-L1150)
  uses the pool. Test a shared pool with one and two connections while a chunk
  holds a transaction. Separate `Err`, absent key and existing reservation.
  Report lookup failures explicitly and verify that reservation guards prevent
  an extra attempt. Budget overrun was not demonstrated.
- [Chunk buffering](../../crates/oxide-batch/src/chunk_runtime.rs#L1351-L1393)
  counts successful slots separately from pending skips. With chunk size one,
  S consecutive forward-progress read skips before a valid item retain S
  entries. Each [fault descriptor](../../crates/oxide-batch/src/chunk_runtime.rs#L3140-L3168)
  folds preceding skips, totaling S(S−1)/2 visits on this path. The step skip
  limit still applies. Measure S and 2S, peak retained entries, callback order,
  rollback and final counts. Evaluate checked running totals and an explicit
  pending-state budget before changing chunk semantics. This is a work-count
  analysis, without a throughput claim.

## Proposed follow-up ownership and release boundary

These are proposed work units, not new accepted scope or assigned child
issues. [#201](https://github.com/luceat-lux-vestra/oxide-batch/issues/201)
owns M8 coordination and must reconcile existing ownership before activating
new work. Reuse [#716](https://github.com/luceat-lux-vestra/oxide-batch/issues/716)
for the canonical codec and binding decision, and
[#715](https://github.com/luceat-lux-vestra/oxide-batch/issues/715)
for local persistence negotiation and enlistment.

| Proposed work unit | Acceptance boundary |
| --- | --- |
| Writer uncertainty and buffered-reader correctness | Preserve UNKNOWN across policy/listener paths; prove fresh reopen and committed output sequence. |
| Retention safety and replay | Independent age and hold tests, exact-intent replay, conflicting reuse, CLI lost-response recovery and real PostgreSQL serialization evidence. |
| Definition consolidation (#716) | One feature-independent codec, explicit binding decision and cross-build read/write/rejection tests. |
| Local durable effects (#715) | Independent required-profile version checks before admission; atomic persistence and crash/restart evidence. |
| Fault lookup and resource bounds | Distinguish storage failures from absent reservations; measure pending skips and work growth before choosing a fix. |
| Release qualification (#201) | Current-composition evidence for affected campaigns, exact release support and adapter dispositions. |

The first three reproduced defects affect both tested source revisions,
including the published v0.7.0 source under the common compiler described
above. Determine the maintenance-release or upgrade disposition explicitly
under the existing support policy; this assessment neither publishes a fix nor
withdraws a support tier. Preserve the historical reports and record the
regression probes and commands in the owning work items; convert them into
permanent failing-before/fixed-after tests in the product PRs. The reported
baseline and diagnostic results are from the recorded source revisions, not
a fresh qualification of later documentation or implementation heads.

## Validation and remaining evidence

**303 distinct baseline tests passed** in 23 integration binaries at the
development revision. The commands below group the same targets by feature
set. The feature experiment, tag checks and diagnostic probes above are
separate from this count.

```sh
cargo test --locked -p oxide-batch --no-default-features \
  --test repository_capabilities --test plan_manifest --test plan_fingerprint \
  --test plan_equivalence --test flow --test chunk_runtime --test item_stream \
  --test services --test telemetry --test local_partition_runtime \
  --test fault_policy --test definition --test tasklet
cargo test --locked -p oxide-batch --test chunk_fault_runtime --test gate_b_transaction \
  --test local_split_runtime --test fork_lineage --test lifecycle_property --test advanced_flow
cargo test --locked -p oxide-batch --features sqlite --test sqlite_repository_core
cargo test --locked -p oxide-batch-cli --no-default-features --test operator_cli
cargo test --locked -p oxide-batch-cli --test m5_redaction_sweep --test m5_resource_bound_shedding
```

| Area | Evidence and limit |
| --- | --- |
| Adapters | Seven SQLite tests exercised real files, migration, a competing writer and runnable core. MySQL and MariaDB need distinct runs. SQL Server and [MongoDB](m8-mongodb-certification-evidence.md) require their own versioned evidence. None inherits PostgreSQL support. |
| Physical recovery | PostgreSQL 18 initialization was blocked at shared-memory creation. The restart harness also rejected a TLS option in the test URL before connecting. No live PostgreSQL, other server database, process-kill, restore, soak or broker result is claimed. |
| Privacy and operations | CLI redaction canaries, bounded queue shedding, telemetry and operator tests passed. The Actions security script passed with a Python escape-sequence warning at line 199. These checks leave deployment credentials, TLS, privileges and live repository administration unverified. |
| Compatibility | The [ledger](../compatibility/conformance-matrix.md) has 85 distinct IDs against the 6.0.4 baseline. Counts are 28 Verified, 29 Implemented, 9 Partial, 18 Planned and 1 Unknown (`IO-MAILLDAP-001`). This inventory does not establish a parity percentage. Four moved service evidence links are repaired in this review. |
| Release evidence | `cargo xtask release-crates` matched six packages and workflow order. `cargo xtask evidence` validated all 21 retained M5/M6 reports. `cargo xtask evidence-freshness` **failed** with changed inputs across all 21, including campaign and verifier sources. [CI integrity](../../.github/workflows/evidence.yml) preserves historical evidence. Rerun the affected campaigns on the applicable current release composition before qualification; failed freshness cannot be resolved by updating hashes without new evidence. |
| Checkout portability | A case-folded inventory of tracked paths found one collision. The two PR templates in `.github` differ only by filename case and contain different instructions. A fresh macOS clone showed the uppercase path as modified. Reconcile both checklists in a separate governance change on a case-sensitive checkout. |

[Milestone 9](https://github.com/luceat-lux-vestra/oxide-batch/milestone/9)
is the M8 bucket. At review time [#201](https://github.com/luceat-lux-vestra/oxide-batch/issues/201)
was assigned and marked `status:needs-design`, while #715 and #716 had no
milestone assignment. The milestone count and filtered issue list disagreed.
Multiple checkpoint markers on #201 also described different stages. Resolve
ownership, native relationships, the applicable checkpoint and activation
status against the [development process](development-process.md) before
starting product changes. This review neither changes the trackers nor
authorizes those changes.
