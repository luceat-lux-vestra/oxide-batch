# Architecture Overview

**State:** Accepted

This document shows current and accepted target structure. Focused documents
own detailed contracts. Elements governed by RFC-0009 remain proposed and are
not implementation authority.

## Dependency rule

Dependencies point inward toward stable domain and plan contracts:

```text
public facade / application assembly
          |
          +--> CLI and operator/explorer interfaces
          +--> integration and observability adapters
          +--> local/distributed execution engines
                         |
                compiled execution plan
                         |
        item model + repository/transaction ports
                         |
          core domain, identities, and state rules
```

Core, plan, item, and repository contracts do not expose Tokio, SQLx,
PostgreSQL, Clap, broker clients, web frameworks, or OpenTelemetry SDK types.
Adapters depend inward. The facade curates supported APIs so workspace layout
does not become an accidental compatibility promise.

## Current state

The [workspace](../../Cargo.toml) has six publishable packages. Applications use
`oxide-batch`, which assembles the runtime, item components and repository
adapters. The core, plan and repository crates own domain values, compilation
and persistence contracts respectively. The CLI and public test kit consume
the facade. See [crate extraction](crate-extraction.md) and
[ADR-0011](decisions/0011-extraction-order-and-value-placement.md).

[Repository capabilities](repository-and-transaction-model.md) determine
which operations an adapter can provide. [ADR-0017](decisions/0017-canonical-compiled-plan-manifest-v1-reset.md)
defines the next preview manifest. The [implementation review](../project/pre-m8-resumption-review.md)
records which parts still use earlier encodings. The
[definition identity rules](decisions/0004-job-definition-restart-compatibility.md)
continue to govern digest comparisons and explicit upgrade edges.

## Target layers

| Layer | Responsibility | Canonical detail |
| --- | --- | --- |
| Public facade | ergonomic builders, curated re-exports, defaults, application assembly | [API guidelines](../api/design-guidelines.md) |
| Core domain/definitions | identities, parameters, statuses, state rules, immutable definitions | [Execution plan](execution-plan.md) |
| Compiled plan | graph normalization, capability validation, manifest, fingerprint, lowering | [Execution plan](execution-plan.md) |
| Execution engine | lifecycle orchestration, policies, structured concurrency, local runtime | [Execution semantics](../compatibility/execution-semantics.md) |
| Item model | reader/processor/writer/stream, chunks, checkpoints, composition | [Item-processing model](item-processing-model.md) |
| Repository ports/adapters | commands, queries, operator service, registry, retention, transactions | [Repository and transaction model](repository-and-transaction-model.md) |
| Capability/delivery model | same-resource, messaging, outbox/inbox, idempotency, at-least-once | [Repository model](repository-and-transaction-model.md) |
| Integrations | databases, files, object stores, HTTP, brokers, custom adapters | [Integration model](integration-model.md) |
| Observability | stable events, metrics, traces, redaction, exporter adapters | [Observability contract](../operations/observability-contract.md) |
| Test/conformance | user test kit, adapter contracts, Spring differential and failure fixtures | [Conformance strategy](../compatibility/conformance-strategy.md) |
| Distributed protocol | coordinator/worker, remote nodes, leases, fencing, protocol compatibility | [Distributed execution](distributed-execution.md) |
| Operator/explorer | portable launch/query/stop/recovery/retention semantics, CLI | [Control-plane boundary](../operations/control-plane-boundary.md) |
| External control plane | hosting, UI, auth/RBAC, scheduler, fleet, Kubernetes, SaaS | [Control-plane boundary](../operations/control-plane-boundary.md) |

## Static hot path and erased boundary

The accepted native item path is generic and monomorphizable, with no
item-per-item boxed future or trait-object lookup. Erased adapters
(`BoxedReader`/`BoxedProcessor`/`BoxedWriter`) are used for heterogeneous
plans, dynamic registration, ergonomic facade boundaries, and out-of-process
protocols. Allocation is limited to step, chunk, or registry boundaries where
a handle is explicitly constructed.

[ADR-0008](decisions/0008-item-component-contract.md) supersedes the item
representation in ADR-0002. The [item traits and boxed adapters](../../crates/oxide-batch/src/chunk.rs)
implement that boundary. The [M6 exit record](../project/m6-exit-evidence.md)
describes the evidence for typed and erased execution.

## Runtime boundary

Tokio remains the explicit default engine and no hidden global runtime is
created. The accepted target makes core/item/repository contracts
runtime-neutral and keeps spawn, cancellation, timer, and blocking integration
inside the engine boundary. OxideBatch does not invent a general runtime
abstraction.

This refinement is accepted by
[RFC-0006](../rfcs/0006-runtime-neutral-core-tokio-engine.md).

## Target workspace forecast

Potential boundaries include facade, core, plan, engine, item, repository
contracts and adapters, transaction, flow/fault-tolerance, distributed
protocol, observability, test, migration, integrations, and CLI crates.
Extraction is incremental and behavior-preserving. No crate is created or
published solely to reserve a name.

[RFC-0003](../rfcs/0003-target-workspace-boundaries.md) owns the accepted
staging direction and
[crate publishing policy](../governance/crate-publishing.md) owns publication.

## Correctness boundaries

- The repository is authoritative for execution identity, lifecycle, durable
  ownership, and checkpoint.
- Runtime state is reconstructible from durable metadata, an exact definition
  manifest/fingerprint, and declared external resources.
- Checkpoint advances only with its associated successful commit/delivery
  contract.
- Exactly-once effects are not promised across arbitrary resources.
- Blocking work, queues, concurrency, connections, and memory are bounded.
- Cancellation is cooperative and durable.
- Telemetry and transports observe/carry decisions but never determine them.
- A stale optimistic version or distributed fencing token cannot commit.

## Extension boundary

High-performance extensions use static linking and traits. Heterogeneous Rust
components use registered erased adapters. Dynamic/language-neutral extensions
use a versioned out-of-process protocol; untrusted components require an
explicit WASI sandbox. A stable Rust dynamic-library ABI is not promised.

## Architecture validation

Before a target layer is implemented, evidence must cover dependency
direction, facade compatibility, plan validation, static/erased equivalence,
allocation/performance budgets, transaction capability rejection, restart
definition drift, adapter contracts, and local/distributed trace equivalence as
applicable.
