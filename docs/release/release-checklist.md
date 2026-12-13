# Release Checklist

**State:** Accepted

This checklist supplements the automated release workflow. The accepted M6
release set is six crates; the first `oxide-batch-test` publication remains a
one-time manual bootstrap and is never generalized by the workflow.

## Prepare

- [ ] Confirm target version/channel and milestone exit criteria.
- [ ] Before tagging, confirm the target package version and prospective tag
      name; neither exists yet at this point in the checklist, regardless of
      milestone. (This step is pre-publication guidance: for the completed
      M6 `0.6.0` release, it was satisfied before the `v0.6.0` tag and
      GitHub Release existed; both now exist — see
      [`v0.6.0-post-publish.md`](evidence/v0.6.0-post-publish.md).)
- [ ] Resolve release blockers and review open security/data-integrity issues.
- [ ] Update changelog, support matrix, compatibility matrix, and migration guide.
- [ ] Confirm every advertised compatibility claim names released `Verified`
      ledger rows, baseline version, and known divergences.
- [ ] Confirm preview, RC, stable, and readiness wording matches the approved
      milestone/release gate rather than a proposed roadmap label.
- [ ] Before creating the immutable tag, audit README/release-facing wording
      for **tag-stable facts only**. A tagged source snapshot must not say that
      the release is "not yet published", "awaiting publication", or make any
      other time-sensitive registry/GitHub-Release claim whose truth value can
      change after the tag is created. Keep the tag's README historical and
      immutable; point readers to the GitHub Release and crates.io for live
      publication state instead.
- [ ] Confirm public API and feature changes match SemVer.
- [ ] Confirm the compiler-support policy for the target release and the
      supported database/platform matrix. For the first eligible pre-1.0 minor
      release after ADR-0014, explicitly note removal of the previously
      declared Rust 1.95 MSRV; do not rewrite 0.6.0's published support promise.
- [ ] Review dependency advisories, licenses, sources, and exceptions.
- [ ] Test schema upgrade from every supported source version.
- [ ] Complete required crash/restart, recovery, and rollback exercises.
- [ ] Verify all examples and documentation against packaged crates.

## Exact-SHA CodeQL release security (R2A #105 / #558)

Before creating a **new** v* tag, public GitHub Release, or publishing crates:

- [ ] Identify the exact reviewed protected-`main` commit SHA to tag. Never substitute a PR, fork, moving branch, or a prior release's scan.
- [ ] Obtain a successful **full** Actions **and** Rust CodeQL analysis for **that same 40-hex commit** from the weekly protected-main run or manually:
      `gh workflow run codeql.yml --ref main -f candidate_sha="$(gh api repos/luceat-lux-vestra/oxide-batch/commits/main --jq .sha)"`
      (only valid when the returned SHA is the actual release candidate).
- [ ] Verify the run succeeded on first attempt, with successful trusted source/Actions/Rust jobs, two original SARIF artifacts within the repository's 30-day retention ceiling for the same SHA, validated SHA-256 digests, correct CodeQL query packs, the reviewed Rust security-query descriptor set, extraction diagnostics/coverage, successful scan invocation, and **zero High/Critical findings**. (A clean Rust SARIF does not enumerate every executed diagnostic query as a rule descriptor, so descriptor count is not used as a proxy for the 37-query execution seen in CodeQL logs.) The automated verifier checks these again before release-draft writes and registry publication.
- [ ] If the SHA changed after scanning, **rescan the new candidate**. A green scan of a different revision is not evidence. If any scan/verification fails or is absent, **NO NEW RELEASE**.
- [ ] The tag-push workflow can prevent new draft/attestation mutations but **cannot prevent tag creation itself**. Likewise, a `release: published` handler cannot undo a GitHub Release already made public via UI/API, and direct owner/admin or manual crates.io actions can bypass repository workflows. **The operator prepublication hold remains mandatory for these external actions**; do not claim a non-bypassable UI/API publication gate.
- [ ] `release-draft.yml` historical `workflow_dispatch` recovery is intentionally limited to already-existing reviewed draft assets/immutable evidence manifest and may restore missing SBOM attestations. `release.yml` historical verification-only recovery does not publish. Neither exception authorizes first publication without exact-SHA CodeQL.

## Build evidence

- [ ] Run required, deep, and release-candidate CI suites.
- [ ] Record source commit, resolved `rustc -Vv` and Cargo versions, package
      file list, and checksums. Floating `stable` alone is not an auditable
      compiler version.
- [ ] Generate SBOM, license report, and provenance/attestation.
- [ ] Run `cargo package --workspace --list` and inspect every package.
- [ ] Run `cargo publish --workspace --dry-run --locked`, which orders the
      dry run by dependency and resolves unpublished members locally.
- [ ] Install/test from generated package archives, not workspace paths.
- [ ] Verify no credential, private fixture, or unrelated file is packaged.
- [ ] Run `cargo xtask release-crates`; it must derive exactly the six
      publishable crates and their dependency order from Cargo metadata.

## Publish

- [ ] Merge the reviewed release PR.
- [ ] Before creating the tag or making any new publication, perform the
      [live settings preflight](../governance/repository-policy.md#live-settings-preflight)
      using authorized read-only access. Compare the applicable live main and
      release-tag rulesets against the checked-in settings inventory, including
      active enforcement, tag coverage, deletion/update protection, required
      main controls and explicit empty bypass lists. Record the candidate SHA,
      intended tag, ruleset IDs, readback time and evidence. Stop on drift or
      missing required fields; repeat if candidate or applicable settings change.
- [ ] Create the protected, signed `v<version>` tag from the reviewed commit.
- [ ] Review the tag-generated draft Release, `.crate`, checksum, SBOM, and
      package attestations.
- [ ] Record the reviewed tag object/commit/tree and every published crate's
      exact `.crate`/SBOM SHA-256 into `docs/release/evidence/<tag>.json` and
      merge it to `main` before any `workflow_dispatch` recovery run against
      this tag. This manifest is the recovery workflow's independent trust
      anchor: the draft Release it recovers evidence into is mutable, so a
      recovery that only cross-checks the draft's own SBOM against the
      draft's own checksum manifest proves nothing if both were tampered
      with together. A merged, reviewed manifest on `main` is a separate
      trust domain from that mutable draft.
- [ ] If this release introduces a crate name that does not yet exist on
      crates.io, follow a reviewed first-publication bootstrap from the exact
      release tag. For M5 `0.5.0`, follow
      [`m5-0.5.0-bootstrap.md`](m5-0.5.0-bootstrap.md).
- [ ] For M6, first use the explicitly confirmed `release.yml`
      `publish-registered` dispatch to publish the five already-registered
      crates in derived dependency order. Then manually publish only
      `oxide-batch-test 0.6.0`, configure its Trusted Publisher immediately,
      remove the local token, and only then publish the reviewed GitHub
      Release. Follow
      [`m6-oxide-batch-test-bootstrap.md`](m6-oxide-batch-test-bootstrap.md).
- [ ] Publish the GitHub Release with notes and migration warnings.
- [ ] Let Trusted Publishing release crates in dependency order:
      `oxide-batch-core`, `oxide-batch-repository`, `oxide-batch-plan`,
      `oxide-batch`, `oxide-batch-cli`, `oxide-batch-test`, as derived by
      `cargo xtask release-order`. Internal crates carry the facade version and
      are never released on their own. A reviewed first-publication bootstrap
      is the only exception; the release workflow must verify rather than
      re-publish an already bootstrapped exact version.
- [ ] Do not retry a partially successful multi-crate publish blindly; the
      workflow must recheck each crate immediately before upload, skip only an
      exact matching checksum, and fail closed on mismatch or unexpected state.

## Verify

- [ ] Confirm crates.io ownership, metadata, dependency versions, and checksum.
- [ ] Confirm docs.rs builds and public links resolve.
- [ ] Build a clean consumer project from crates.io with documented features.
- [ ] Run the release smoke job against a supported PostgreSQL version.
- [ ] Confirm GitHub artifacts, SBOM, provenance, and release notes.
- [ ] Confirm the tagged README contains no publication-state wording that
      became stale merely because the reviewed GitHub Release or crates.io
      publication completed. If such wording escaped review, preserve the tag,
      correct `main` prospectively, and record the discrepancy; never rewrite
      the published tag to make history match the later registry state.
- [ ] Announce known limitations and support window.
- [ ] Promote candidate compatibility rows only after the named released
      version and post-publication evidence exist; campaign PASS alone is not
      release-backed `Verified` evidence.

## Close

- [ ] Close the milestone only after evidence links are attached.
- [ ] Open follow-up issues for accepted residual risks and deferred work.
- [ ] Verify release credentials remain short-lived and no local token persists.
- [ ] Record release retrospective for any manual step or failure.

## Emergency handling

Published crates.io versions are immutable. If a release is defective:

1. stop dependent publishing;
2. document affected versions and safe mitigation;
3. yank only when it protects users and does not break valid builds;
4. publish a corrected version rather than replacing artifacts;
5. issue a security advisory when confidentiality/integrity is involved;
6. preserve the incident and release audit trail.
