# Agent Instructions

OxideBatch is a Rust-native batch framework. Correctness, restart/recovery,
transaction and delivery semantics, bounded resources and executable evidence
take precedence over reproducing Spring-shaped implementation details.

## Required local authorities

Read these before non-trivial work:

1. [Agent execution policy (EG-AI-001)](docs/engineering/agent-execution-policy.md) — authorization units, replacement-first engineering, verification and STOP.
2. [Crash-recovery contract](docs/engineering/agent-recovery.md) — one current checkpoint, authoritative reconciliation and exact-HEAD/current-composition evidence.
3. [OxideBatch domain instructions](docs/engineering/oxidebatch-agent-policy.md) — Rust architecture, compatibility ledger, product/release contracts and risk-triggered validation.
4. [Documentation reading paths](docs/README.md) and [authority precedence](docs/documentation/strategy.md) — accepted ADRs, focused contracts and live milestone/issue ownership.

[Repository policy](docs/governance/repository-policy.md) and the live rulesets
govern PR and release operations. The required Direct Merge Gate is necessary,
not sufficient, for exact-candidate approval. Keep existing product work
independent and do not infer new authorization from a checkpoint or a green CI.

The amended portable baseline is adopted locally; the central revision is
immutable provenance, not an execution dependency. Source adoption does not
prove agent instruction loading or mechanical enforcement.
