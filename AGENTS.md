# Agent Instructions

OxideBatch is a Rust-native batch framework. Correctness, restart/recovery,
transaction and delivery semantics, bounded resources and executable evidence
take precedence over reproducing Spring-shaped implementation details.

## Required local authorities

Read these before non-trivial work:

1. [Agent execution policy (EG-AI-001 v2)](docs/engineering/agent-execution-policy.md) — 3-layer model (Layer 1 + Layer 3 active; no local Layer 2 contract adopted), authorization, bounded work units, review isolation, replacement-first design, native CI observation, and anti-hardcoding.
2. [Crash-recovery contract](docs/engineering/agent-recovery.md) — one canonical rolling checkpoint, authoritative reconciliation, and same-HEAD/base-advancement evidence.
3. [OxideBatch domain instructions](docs/engineering/oxidebatch-agent-policy.md) — Rust architecture, compatibility ledger, product/release contracts and risk-triggered validation.
4. [Documentation reading paths](docs/README.md) and [authority precedence](docs/documentation/strategy.md) — accepted ADRs, focused contracts and live milestone/issue ownership.

[Repository policy](docs/governance/repository-policy.md) and the live rulesets
govern PR and release operations. The required Direct Merge Gate is necessary,
not sufficient, for candidate merge approval. Keep existing product work
independent and do not infer new authorization from a checkpoint or a green CI.

EG-AI-001 (v2) is adopted locally; the central revision is immutable provenance
only, with zero cross-repository runtime dependency. Source adoption does not
prove runtime instruction loading or mechanical enforcement.
