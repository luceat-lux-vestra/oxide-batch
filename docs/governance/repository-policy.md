# Repository Policy

## Naming

- Product and prose name: `OxideBatch`
- GitHub repository and local directory: `oxide-batch`
- Cargo package prefix: `oxide-batch`
- Rust crate import prefix: `oxide_batch`

## Branching model

OxideBatch uses trunk-based GitHub Flow.

- `main` is the only permanent development branch.
- Work happens on short-lived branches created from `main`.
- There is no `develop` branch.
- Release branches are introduced only when supported backports require them.

Allowed branch prefixes are `feat/`, `fix/`, `docs/`, `refactor/`, `test/`,
`chore/`, `spike/`, and `release/`.

## Pull requests

- Every post-bootstrap change to `main` must use a pull request.
- Review conversations must be resolved.
- The required GitHub Actions `Direct Merge Gate` must pass.
- Exact-final-HEAD review/evidence and current-composition judgment remain
  mandatory; a green gate is necessary but never sufficient. The current
  native ruleset is non-strict; follow the local [recovery contract](../engineering/agent-recovery.md#same-head-evidence-after-base-advancement)
  rather than assuming base freshness or blanket evidence reuse.
- Reconcile the exact required context and GitHub Actions producer from the
  live ruleset and checked-in settings policy. Only a verified exact candidate
  may be squash-merged with the expected HEAD guard; read back merged main.
- The live main ruleset currently requires **0** approving reviews and does not
  require latest-push approval. Do not fabricate a human approval requirement
  that the repository has not adopted.
- If reviews are present, stale reviews are dismissed after new reviewable
  commits under the live ruleset configuration.
- Only squash merge is enabled.
- The live main ruleset has **no bypass actors**. Do not assume owner/admin
  bypass authority; read live enforcement before a consequential merge action.

The checked-in `.github/repository-settings-policy.json` records desired
repository controls, not proof of live enforcement. Reconcile known material
drift affecting the operation rather than choosing the more convenient state.
The recurring repository hardening drift audit and automated issue reporter
remain retired under #745. Existing Actions security, supply-chain, release
and retained-evidence checks continue to own their respective obligations.
Review SECURITY.md and CODE_OF_CONDUCT.md reporting paths when either changes;
no scheduled text scan.

### Live settings preflight

For ordinary PRs, use current native mergeability, the required check and
its producer, applicable review evidence, and readable live branch/ruleset
enforcement under the pull-request contract above. Do not require an
administrator-only settings inventory or a human-run readback solely because
a PR, commit, or workflow file changed.

Verify every affected control using its appropriate evidence method, whether
publicly readable or administrator-only, at initial adoption, when changing
a setting or materially changing the trust boundary it protects,
on concrete relevant drift or incident/recovery evidence, or when an explicit
release or external obligation requires it. Changes to required contexts,
bypass rights, privileged events or tokens, untrusted-code access, or
cache/artifact publication authority are examples of such triggers.
A source-only change inside an existing trusted workflow with those
boundaries unchanged is not by itself a trigger. Scope the readback to the
affected controls, not the entire inventory.

Use authorized targeted read-only access; require administrator readback only
when ordinary authorized access cannot verify an affected required control.
Record the relevant candidate, ruleset IDs where applicable, readback time,
observed values and evidence briefly in the owning work item. Missing or
inaccessible fields remain unverified, never PASS. Unrelated unreadable administrator fields do not block ordinary merges;
material known relevant drift or an unverified triggered required control
blocks the affected operation. Do not bypass native enforcement or weaken
actual security, product, supply-chain or release obligations.

Before creating a release tag or new publication, retain the explicit
[release checklist](../release/release-checklist.md#publish) and its applicable
live main/tag ruleset readback. Historical readback gaps (#740, #742) are not
proof of drift or of compliance. Do not revive retired audit execution to
resolve them. No recurring or blanket manual audit, replacement checker,
new required status context or dedicated privileged credential is needed.
Arbitrary out-of-band settings drift may not be detected immediately.

This local policy adopts the scoped verification contract from
[EG #59](https://github.com/luceat-lux-vestra/engineering-governance/issues/59);
the [central revision](https://github.com/luceat-lux-vestra/engineering-governance/blob/e9adde756f4eb183e14f8c5b89e5f7b7fad1ce3e/docs/engineering/ci-policy.md)
is decision provenance, not a runtime dependency.

The initial repository commit is the sole bootstrap exception because the
ruleset cannot exist until the repository and its default branch exist.

## Commit history

Pull request titles follow Conventional Commit syntax and become squash commit
subjects. Merge commits and rebase merges are disabled.

## Protected tags

Tags matching `v*` are immutable. Release tags must point to a reviewed commit
on a protected branch. Signed release tags become mandatory before the first
public runtime release.

## Repository features

- Issues: enabled
- Discussions: enabled
- Projects: enabled
- Wiki: disabled; documentation is version-controlled
- Branch deletion after merge: automatic
- Auto-merge: enabled

## Automation

- Pull requests receive bounded changed-file area labels. Priority, lifecycle
  status, and breaking-change disposition remain maintainer decisions.
- CODEOWNERS remains the reviewer mechanism; automation does not fabricate an
  approving reviewer for the single-maintainer repository.
- AI review is optional advisory output for trusted contributors, is not a
  required check, and has no approval or merge authority.
- Scheduled supply-chain failures create or update one owned issue.
- Protected version tags prepare draft Releases. A maintainer publishes the
  reviewed draft; no tag workflow publishes a release automatically.

### Workflow lifecycle

Research, experiment, migration, and other temporary workflows should stay off
the protected default branch where practical. Run bounded research automation
from a non-default branch and remove the workflow source after the evidence is
recorded.

If an exceptional ephemeral workflow must land in `.github/workflows` on the
default branch, filenames beginning with `research-`, `temporary-`, `tmp-`,
or `experiment-` must declare non-empty `# lifecycle-owner:` and
`# lifecycle-retire:` comments in the first 20 lines. The owner identifies the
issue or campaign responsible for the workflow; the retirement field states the
concrete condition for deleting or consolidating it.

Historical Actions runs/artifacts are not automatically evidence. Preserve them when a concrete issue, PR, R2A campaign, security/release decision, benchmark, or migration record consumes them as immutable proof. Orphaned temporary/research/one-off history with no such consumer may be deleted after exact workflow-ID/path/run-count validation; never delete evidence-bearing history solely for sidebar cosmetics. Old run history is not a reason to keep or recreate obsolete workflow source.

## Review cadence

Security and data-integrity issues take priority. Issues are not automatically
closed due to inactivity. Labels, milestones, and ownership are reviewed during
milestone planning.
