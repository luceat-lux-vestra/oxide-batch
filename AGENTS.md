# Agent Instructions

OxideBatch is a Rust-native batch framework. Correctness, restart/recovery,
transaction and delivery semantics, bounded resources and executable evidence
take precedence over reproducing Spring-shaped implementation details.

## Shared policy reference

EG-AI-001 is the common execution authority. For owner-authorized governed
agent work, resolve this stable identifier through the approved maintainer
runtime's owner-provisioned, access-controlled policy configuration. Verify the
authenticated authoritative revision by immutable commit identity, load the
exact applicable shared policy and same-revision contracts in the actual runtime,
and retain that verified revision for the work unit. Re-resolve the current
authority for a new authorized unit. If the mapping, provenance, required content
or runtime loading cannot be established, stop governed work and obtain the
approved configuration from the owner; do not infer a source or duplicate common
policy text. Private locators, credentials and runtime profiles remain outside
this public repository.

This reference is not a copy of the shared policy. Public contributors follow
[CONTRIBUTING.md](CONTRIBUTING.md) and the local project contracts; review-only
tools assess the assigned target scope. Neither requires nor gains private
shared-policy access, owner execution, managed branch, checkpoint, merge or
release authority. The generic rolling-checkpoint, authoritative execution-state
reconciliation and crash-recovery procedure intentionally resides in the shared
policy for governed maintainer work. Public contributors and review-only tools
use public Issue/PR state and the local evidence rules; they do not administer
the maintainer's execution/checkpoint record. Governed maintainer work requires
the verified shared load.

## Required local authorities

Read these before non-trivial work:

1. [OxideBatch domain instructions](docs/engineering/oxidebatch-agent-policy.md) — Rust architecture, compatibility ledger, product/release contracts and risk-triggered validation.
2. [Documentation reading paths](docs/README.md) and [authority precedence](docs/documentation/strategy.md) — accepted ADRs, focused contracts and live milestone/issue ownership.

[Repository policy](docs/governance/repository-policy.md) and the live rulesets
govern PR and release operations. The required Direct Merge Gate is necessary,
not sufficient, for candidate merge approval. Keep existing product work
independent and do not infer new authorization from a checkpoint or a green CI.

Follow the repository-local [review and evidence contract](docs/governance/repository-policy.md#pull-requests)
for the required native gate, exact current candidate and product evidence.
A public review-only result is evidence for its stated scope, not maintainer
admission authority. The source reference alone does not prove runtime loading
or mechanical enforcement.
