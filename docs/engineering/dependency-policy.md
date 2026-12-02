# Dependency and License Policy

**State:** Accepted

## Admission

Every production dependency change states:

- the problem it solves and why the standard library/current graph is
  insufficient;
- public API exposure and replacement cost;
- direct and important transitive dependencies;
- required/default features;
- current Rust Stable and supported-platform compatibility (no numeric
  minimum compiler version is declared for future releases);
- maintenance, advisory, and release posture;
- license and source;
- owner and removal/upgrade plan.

Dev dependencies receive a lighter review unless they execute in CI, parse
untrusted artifacts, access release credentials, or affect generated outputs.

## Risk tiers

| Tier | Examples | Approval |
| --- | --- | --- |
| Critical | database driver, async runtime, serialization, crypto, release action | ADR or explicit architecture review |
| High | telemetry SDK, CLI/config parser, migration or code-generation tool | dependency review issue |
| Standard | focused utility with private implementation use | pull-request review |
| Development | test assertion or local developer helper | pull-request review |

## Version and feature rules

- At introduction, evaluate the latest stable crate release against the
  then-current Rust Stable compiler. Do not select an older release without a
  recorded compatibility, regression, maintenance, or licensing reason.
- Use a concrete default/caret Cargo requirement such as `"1.53.1"` or
  `"0.9.0"`. This names the tested lower bound while allowing SemVer-compatible
  updates.
- Do not use `latest`, bare `*`, wildcard, or open-ended comparison
  requirements.
- Commit `Cargo.lock`; CI and release commands use `--locked` where dependency
  resolution must be reproducible.
- Use exact `=version` only for a documented reason, such as coordinated
  published workspace crates or a pre-release compatibility constraint.
- Avoid unpublished Git dependencies in releases.
- Disable dependency default features when they add unnecessary capability, not
  as a ritual that creates an untested configuration.
- Centralize shared workspace dependencies after the second real consumer.
- Avoid duplicate major versions of security- or format-sensitive crates unless
  an exception explains why.
- Run the required tests on the then-current Rust Stable toolchain; no
  independent numeric MSRV compatibility claim is made.

`cargo add` is the default addition mechanism because it selects a current
compatible release and writes a concrete requirement. The pull request
records the version/features actually evaluated. The lockfile is updated
deliberately through reviewed dependency pull requests.

## License and source rules

Initially allowed SPDX licenses:

- Apache-2.0;
- MIT;
- Apache-2.0 WITH LLVM-exception;
- BSD-2-Clause and BSD-3-Clause;
- ISC;
- Unicode-3.0;
- Zlib.

Other licenses require documented review. Copyleft, source-available,
non-commercial, custom, missing, or ambiguous licenses are denied until
explicitly approved. Registry sources are the default; alternate registries and
Git sources require an allowlisted exception.

Automated license detection is supporting evidence, not legal certainty. A
maintainer reviews unusual packaging or generated/native components.

## Advisories and exceptions

- Critical/high exploitable advisories block release.
- Moderate advisories require triage of reachability and deployment exposure.
- Unmaintained or yanked crates require replacement or a time-bounded exception.
- Ignoring an advisory without an expiry is prohibited.
- Every active cargo-deny policy **waiver** must have one matching entry in
  `.github/supply-chain-exceptions.json` with a non-empty `owner`, `rationale`,
  and ISO `expires` date. Expired entries fail CI.
- The registry covers `advisories.ignore`, crate-specific
  `licenses.exceptions`, duplicate-version waivers in `bans.skip` and
  `bans.skip-tree`, build-scan waivers in `bans.build.bypass`, alternate
  registries, explicit Git source allowlisting, and organization-wide source
  allowlisting under `sources.allow-org`. A registry entry with no corresponding
  active waiver also fails CI so stale exceptions cannot linger silently.
- Restrictive policy entries are not temporary waivers. For example,
  `bans.deny` tightens policy and therefore does not require an expiry. Changes
  to the global accepted license baseline or other permanent policy belong in
  this document and `deny.toml` together and receive normal policy review;
  they must not be disguised as expiring exceptions.
- Exception targets use the canonical representation emitted by
  `.github/scripts/validate_supply_chain_exceptions.py`; the implementing PR
  must show the exact target string it is registering.
- Exceptions are temporary risk decisions, not a substitute for changing the
  accepted baseline. A permanent policy change belongs in this document and
  `deny.toml` together and must not be disguised as an indefinitely renewed
  exception.

The exception registry is expected to be empty in the steady state. Any active
entry is a temporary, owned risk decision and requires both the `deny.toml`
policy change and its structured registry entry in the same reviewed pull
request.

## Supply-chain control roles

The three dependency controls are intentionally different and none replaces the
others:

- **dependency-review** is PR-diff scoped. It examines dependency changes
  introduced by the pull request and blocks newly introduced dependency risk.
- **cargo-deny / supply-chain** is full-graph policy enforcement. It checks the
  resolved dependency graph for advisories, licenses, bans, sources, and the
  time-bounded exception registry on every PR/push and on its schedule.
- **Dependabot** is update automation. It proposes dependency/security updates;
  those pull requests still pass the normal review, dependency-review, and
  cargo-deny gates before merge.

## External tool and service-image update ownership

Fixed CI/release binaries and database service-image digests that are not
natively managed by Dependabot are recorded in
`.github/dependency-update-policy.json` under EG-DEP-001. For external tool
binaries, the registry's structured provenance is the runtime source of truth
for version, download URL, and SHA-256; workflows and installer scripts resolve
those values rather than duplicating them. The accompanying
validator runs in the supply-chain gate and rejects incomplete metadata,
missing source paths, duplicate ownership, expired freezes, or freeze review
windows longer than 90 days.

Use `UPDATE_PR` for external release tools when native Dependabot cannot
manage their release assets without weakening the installation contract.
Review the latest stable upstream release and its published asset digest in
the weekly dependency review; update version, URL, checksum and any coupled
cache or release-output identity together. An integrity pin, cache namespace
or tool output contract alone is not grounds to freeze a version.

A `REVIEWED_FREEZE` is reserved for a concrete COMPATIBILITY, EVIDENCE or
SECURITY constraint, with an owner, finite review date, and explicit unfreeze
trigger. The database certification exceptions are scoped to the exact
recorded test points, image digests and coupled execution/evidence contracts.
A new supported patch/security release triggers review; advancing a certified
point requires fresh qualification, not rewriting historical reports.
The PostgreSQL matrix ownership declaration must match the two literal
certified image digests and preserve its unsupported-value failure branch.
No generic expression or mutable image tag is accepted as that evidence.

Hosted-runner lifecycle follows the same separation of concerns. All
architecture-independent x64 jobs, including M5/M6 evidence campaigns, use
GitHub's supported `ubuntu-latest` channel instead of accumulating static
image-generation pins. Campaign execution contracts bind the selected channel
and exact workflow/script object identities; retained reports preserve the
resolved execution environment relevant to their claims. Historical evidence
is immutable and remains bound to its producer tree when the moving channel
advances.

ARM64 is different only because GitHub currently provides no equivalent moving
Ubuntu Arm64 alias. Active ARM64 jobs therefore use the current supported GA
versioned label under the EG-DEP-001 `UPDATE_PR` strategy. That explicit label
is a provider-gap workaround, not a compatibility or reproducibility freeze. No
bespoke updater is maintained: central drift review detects stale ownership,
and the repository moves to an official moving alias when GitHub provides one.

## Update policy

- Security and correctness updates are prioritized independently of the weekly
  Dependabot batch.
- Routine updates are grouped when that preserves diagnostic clarity.
- Major updates receive an issue and compatibility review.
- Dependency-update pull requests are never merged solely because CI is green;
  behavior, current-Stable compatibility, features, changelog, and supply-chain impact are reviewed.
- Historical retained campaign evidence binds the resolved package closure
  exercised by its recorded producer run, not the workspace's *current* graph.
  `Cargo.lock` remains the authoritative input for present builds/tests.
  A dependency update changing a campaign's reachable version/source/checksum
  may make historical evidence **stale for the new HEAD**, but does not corrupt
  those original reports or require changing all eleven retained sidecars.
- The required PR evidence-provenance gate verifies historical report integrity,
  source/producer identities, execution manifests, and retention policy. It does
  **not** require historical dependency closures to match current `Cargo.lock`.
  The exact-HEAD Rust, dependency-review and supply-chain gates remain required.
  In particular, native Cargo minor and patch discovery remains enabled for
  `syn`; historical evidence is not a reason to suppress its update PRs.
- Before a new campaign is promoted or existing evidence is claimed as current,
  run `cargo xtask evidence-freshness` (which validates campaign closures) or
  `cargo xtask dependency-closures` explicitly. A failed freshness check means
  the old report is historical only; run the affected campaign again and promote
  new verified evidence if a current-tree claim is needed.
- `cargo xtask dependency-closures-write` must only accompany an independently
  reviewed evidence refresh/promotion. Never rewrite historical closures merely
  to turn a routine Dependabot PR green or assert old tests ran with new versions.

Response objectives:

- actively exploited or Critical reachable advisory: contain/triage within 24
  hours where practical;
- High reachable advisory: remediation plan within 3 business days;
- Moderate advisory: reachability and exception/update decision within 7
  business days;
- routine updates: review in the weekly dependency cycle;
- every exception has an owner and expiry no longer than 90 days without
  renewed evidence.

## Release evidence

Stable releases include or link:

- dependency and license report;
- advisory status and approved exceptions;
- SBOM in the selected standard format;
- source revision and package checksum;
- build/release provenance.

## Release tooling record

`cargo-cyclonedx` is the release-only SBOM generator. Its exact reviewed
version, upstream download URL, and SHA-256 are sourced from
`.github/dependency-update-policy.json` by the protected release installer,
which verifies the archive and installed version rather than compiling via
`cargo install`. The installer lives at
`.github/scripts/install-cargo-cyclonedx-prebuilt.sh`; the tool does not enter
the runtime dependency graph. The workflow generates CycloneDX 1.5 JSON for each
published workspace crate with all features and target dependencies before
attesting the exact `.crate` artifacts. Upgrading the tool receives the same
workflow, license, output-format, and package-content review as an Action
upgrade.

## M2 PostgreSQL dependency record

The optional `postgres` feature admits two production dependencies reviewed by
issue #41:

- `sqlx 0.9` is the critical database driver and migration engine accepted by
  ADR-0003. Default features are disabled; only PostgreSQL, JSON, migrations,
  macros, the application-owned Tokio runtime, and Rustls with native roots are
  enabled. All SQLx types remain private to the adapter.
- `sha2 0.10` is the focused implementation of the accepted SHA-256
  job-instance identity algorithm. Digest bytes are persisted, while the
  implementation type and crate remain private.

Both follow the current Rust Stable, registry-source, license, advisory, lockfile,
and replacement-review rules above. Disabling `postgres` removes both from the
facade crate's active dependency graph.
