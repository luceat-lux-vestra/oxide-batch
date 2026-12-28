# GitHub Actions static security gate

The repository's `actions-security` check is the fail-closed static audit for checked-in GitHub Actions workflows. It is produced by the reusable `.github/workflows/dependency-review.yml` job inside the pull-request DAG and is intentionally not path-filtered.

The check combines three independent controls:

- actionlint for workflow syntax and structural validation;
- zizmor in auditor mode at low severity, with only narrowly scoped checked-in suppressions;
- `.github/scripts/validate_actions_security.py` for repository-specific invariants that must remain deterministic even if scanner behavior changes.

The deterministic policy requires immutable full-SHA external `uses:` references, disabled checkout credential persistence unless explicitly justified, job-scoped write permissions, safe `pull_request_target` boundaries, no direct untrusted-context interpolation into program text, and digest-pinned service/container images where practical. Its negative fixtures live in `.github/scripts/test_validate_actions_security.py`.

The gate uses normal Actions step failure propagation: a failed setup, build,
test, or scanner stops the job and cannot produce a successful gate. Routine
PRs scan the actual checked-in workflows without duplicate step-outcome
aggregation. Because actionlint is rebuilt using floating Go Stable, its build
step also verifies one deliberately invalid runner diagnostic from the newly
built executable. The hash-locked zizmor wheel does not repeat a synthetic
smoke fixture on ordinary PRs. When changing scanner versions, configuration
or invocation, qualify the affected tooling with a deliberately invalid
workflow and verify the expected diagnostic as part of that change's review
evidence. Retain negative tests of the
repository-owned validator and CodeQL scope classifier. Review the repository
settings inventory when it changes. Follow the [scoped live settings preflight](../governance/repository-policy.md#live-settings-preflight)
for actual live readback triggers and affected controls; ordinary PRs without
such a trigger do not require administrator-only readback. JSON syntax alone
is not a security proof.

`dependency-review` is the sibling dependency-diff check in the same reusable workflow. Both checks feed the single PR DAG in `.github/workflows/pr-ci.yml`. The final ruleset authority is `Direct Merge Gate`, which fails closed unless the trusted scope classification and every applicable Rust, dependency, evidence, supply-chain, and M5 conformance job completes with the expected result.

A scanner-maintenance-only PR may skip the Rust product/DB DAG only when the
trusted base classifies every change as a modification of an existing exact
scanner configuration or manifest listed in `.github/pr-scope-policy.json`,
there is no campaign impact, and an immutable base/head comparison confirms
the same changed-file records. Dependency review, real Actions security,
exact base-to-merge diff hygiene, supply-chain and evidence verification remain
mandatory. Once a non-documentation PR is ready for review, the existing
Actions security job checks diff hygiene; no Rust job is needed for that check. Mixed, added,
removed, renamed, unknown, workflow, product and campaign changes retain the
existing route. An older base or unconfirmed comparison runs full Rust CI.
This does not establish a fast path for release or workflow changes.

A detached architecture probe is deliberately **not** docs-only. Its separate,
compile-only route applies to same-repository pull requests to main only, with
one newly added regular `docs/architecture/spikes/NNNN-name.rs` and a matching
new Markdown description containing the exact line
`<!-- ci-architecture-probe: oxide-batch-cli-integration-test -->`. Any additional
changes must be regular, added or modified numbered architecture-decision/spike
Markdown or their indexes. The exact protected-base classifier verifies the
native merge commit parents (base and head), its complete merge-to-base file
inventory and blob modes, and source identity of both new files. Unexpected
paths or campaign impact, an older base, fork/recovery branch, incomplete
metadata, unavailable native objects, or uncertainty retain full Rust CI.
The native-object fetch uses the current public repository without persisted
credentials; a future private or inaccessible repository retains full Rust CI
rather than introducing another credential path.
The contract assumes these detached files are not product build inputs;
a future product coupling to the directory requires review of this route.

The route compiles the named copied CLI integration target with current Stable,
the locked dependencies and `cargo test --no-run`, in the disposable exact merge
checkout. A successful named test artifact is required by Direct Merge Gate.
No test is executed; a deliberately failing research behavior is not a
successful behavioral test, and no DB is provisioned or purged. Reviewed
behavioral reproduction remains separate evidence. Dependency review, real
Actions security and diff hygiene, supply-chain, evidence, existing campaign
and CodeQL applicability are unchanged. Product, workflow or combined changes
retain the complete product/DB DAG. Release and scheduled proofs are unchanged.

No separate `pull_request_target` merge authority, workflow-run polling layer, caller-run correlation protocol, or protected-workflow blob allowlist is part of the current design. Pull-request labels remain isolated in `.github/workflows/pr-labeler.yml` with job-scoped write permissions and do not participate in merge authorization.

Ordinary pushes to `main` do not repeat pull-request validation. The exact final pull-request HEAD is the validation surface; scheduled/manual security and campaign workflows retain their independent responsibilities.

## Selective CodeQL runtime compatibility on pull requests

Routine full pull-request CodeQL remains retired. For changes that can alter the
CodeQL runtime contract, `pr-ci.yml` has a narrow `codeql-runtime` compatibility
job instead of restoring the production Actions+Rust scan.

The applicability decision is made from the exact trusted PR base. The
base-owned classifier reconciles live base/head identity and the complete
paginated file list; unsupported `codeql.yml` edits fail closed. A base that
predates the classifier forces the runtime to execute, so bootstrap cannot skip
its own proof.

When applicable, the job checks out the exact PR-head repository/SHA with
credentials disabled, holds only `contents: read` and `pull-requests: read`,
and executes the same immutable production CodeQL `init` and `analyze` bundle
for the representative Actions language with `build-mode: none`.
`upload: never` keeps SARIF runner-local. The existing strict SARIF verifier
checks extraction coverage and High/Critical findings, and the release-evidence
predicate is exercised negatively to prove that a `pull_request` result cannot
become protected-main publication evidence.

`Direct Merge Gate` requires both a successful trusted-base applicability
classification and the expected success/skip state of this compatibility job.
The production `codeql.yml` remains weekly/manual, retains the full Actions+Rust
matrix and its isolated `security-events: write` release-evidence authority.
