#!/usr/bin/env bash
# Fail closed when the dedicated sharded M6 conformance workflow drifts.

set -euo pipefail

workflow_path="${1:?usage: verify-ci-contract.sh <workflow-path>}"
contract="tests/fixtures/m6-conformance/execution-contract.json"

fail() {
  echo "m6-conformance execution contract drift: $*" >&2
  exit 1
}

require_literal() {
  local label="$1"
  local literal="$2"
  grep -Fq -- "${literal}" "${workflow_path}" || fail "${label} is missing: ${literal}"
}

test "${workflow_path}" = "$(jq -er '.workflow_path' "${contract}")" ||
  fail "workflow path does not match the contract"
test -f "${workflow_path}" || fail "workflow file is missing"
test -f "$(jq -er '.script_path' "${contract}")" || fail "campaign shard script is missing"
test -f "$(jq -er '.sharding.merge_script_path' "${contract}")" || fail "campaign merge script is missing"

workflow_blob="$(git hash-object "${workflow_path}")"
test "${workflow_blob}" = "$(jq -er '.workflow_git_blob' "${contract}")" ||
  fail "workflow Git blob does not match the execution contract"

require_literal "workflow name" "name: $(jq -er '.workflow_name' "${contract}")"
require_literal "workflow_call trigger" "  workflow_call:"
require_literal "workflow_dispatch trigger" "  workflow_dispatch:"
require_literal "contents permission" "  contents: read"
require_literal "runner" "runs-on: $(jq -er '.runner' "${contract}")"
require_literal "fetch-depth" "fetch-depth: 0"
require_literal "PostgreSQL matrix" 'postgres: ["15", "18"]'
require_literal "shard matrix" 'shard: [0, 1]'
require_literal "shard timeout" "timeout-minutes: $(jq -er '.timeout_minutes' "${contract}")"
require_literal "merge timeout" "timeout-minutes: $(jq -er '.merge_timeout_minutes' "${contract}")"
# The workflow hash pins the whole file. The scoped check below also rejects
# an accidentally re-pinned profile change while not mirroring the preflight.
jq -e '.sharding.compiler_profile == {
  scope: "m6-conformance-shard run step only",
  cargo_home: "isolated runner-temp directory",
  dev_dependency_opt_level: 0,
  test_dependency_opt_level: 0,
  workspace_profile: "unchanged",
  release_profile: "unchanged"
}' "$contract" >/dev/null || fail "M6 shard compiler profile contract differs"

shard_step="$(awk '
  $0 == "  m6-conformance-shard:" { in_shard=1; next }
  /^  [^ ]/ { in_shard=0; in_step=0 }
  in_shard && /^      - / {
    in_step=($0 == "      - name: Run the M6 conformance shard")
    if (in_step) ++matches
  }
  in_step { print }
  END { if (matches != 1) exit 1 }
' "$workflow_path")" || fail "missing or duplicate M6 shard run step"

for literal in '          SHARD_INDEX: ${{ matrix.shard }}' '        shell: bash' '        run: |' '          set -euo pipefail' '          done < <(compgen -e)'; do
  grep -Fxq -- "$literal" <<<"$shard_step" || fail "M6 shard step prerequisite differs: $literal"
done
test "$(awk '/^[[:space:]]*export[[:space:]]/ {++n} END {print n+0}' <<<"$shard_step")" = 1 ||
  fail "M6 shard must export only its isolated Cargo home"
if grep -Eq 'GITHUB_ENV|GITHUB_OUTPUT' <<<"$shard_step"; then
  fail "M6 shard compiler profile must not escape the run step"
fi

# Pin just the scope-critical config creation, export and original command.
# The config allowlist cannot grow to include debug/assertion/release overrides.
profile_tail="$(awk '
  /^          cargo_home=/ { active=1; ++starts }
  active { print }
  END { if (starts != 1) exit 1 }
' <<<"$shard_step")" || fail "missing or duplicate M6 shard Cargo home"
expected_profile_tail="$(cat <<'PROFILE_TAIL'
          cargo_home="$(mktemp -d "${RUNNER_TEMP:?runner temp is required}/oxide-m6-shard.XXXXXXXX")"
          (
            umask 077
            cat > "$cargo_home/config.toml" <<'TOML'
          [profile.dev.package."*"]
          opt-level = 0
          [profile.test.package."*"]
          opt-level = 0
          TOML
          )
          export CARGO_HOME="$cargo_home"
          exec ./tests/fixtures/m6-conformance/run-ci-campaign.sh "$SHARD_INDEX" 2
PROFILE_TAIL
)"
test "$profile_tail" = "$expected_profile_tail" ||
  fail "M6 shard run step compiler profile or command differs"
test "$(awk '!/^[[:space:]]*#/ {count+=gsub(/CARGO_HOME/, "")} END {print count+0}' "$workflow_path")" = 1 ||
  fail "CARGO_HOME must be scoped only to the shard run step"

# The approved config uses TOML, not concrete CARGO_PROFILE variables.
# Permit the inherited-override preflight wildcard and full-line comments.
test "$(awk '
  !/^[[:space:]]*#/ && /(^|[^[:alnum:]_])CARGO_PROFILE_[[:alnum:]_]+/ {++overrides}
  END {print overrides+0}
' "$workflow_path")" = 0 ||
  fail "concrete CARGO_PROFILE overrides are not allowed in the M6 workflow"

require_literal "partial artifact" 'name: m6-conformance-shard-postgres-${{ matrix.postgres }}-${{ matrix.shard }}'
require_literal "partial report path" 'path: target/m6-campaigns/m6-conformance-shard-${{ matrix.shard }}.json'
require_literal "aggregate dependency" "needs: [m6-conformance-shard]"
require_literal "aggregate always" 'if: ${{ always() }}'
require_literal "aggregate shard result" 'SHARD_RESULT: ${{ needs.m6-conformance-shard.result }}'
require_literal "canonical job name" 'name: postgres-${{ matrix.postgres }}-m6-conformance'
require_literal "partial artifact download" 'pattern: m6-conformance-shard-postgres-${{ matrix.postgres }}-*'
require_literal "merge input directory" "path: $(jq -er '.sharding.merge_input_dir' "${contract}")"
require_literal "canonical merge command" "run: $(jq -er '.sharding.merge_script' "${contract}") 2 $(jq -er '.sharding.merge_input_dir' "${contract}")"
require_literal "canonical report path" "path: $(jq -er '.report_path' "${contract}")"
require_literal "canonical artifact name" "name: $(jq -er '.artifact_name' "${contract}")"
require_literal "failure retention" "if: always()"
require_literal "missing report failure" "if-no-files-found: error"

while IFS=$'\t' read -r key value; do
  require_literal "environment ${key}" "${key}: ${value}"
done < <(jq -r '.environment | to_entries[] | [.key, .value] | @tsv' "${contract}")

script_path="$(jq -er '.script_path' "${contract}")"
merge_script_path="$(jq -er '.sharding.merge_script_path' "${contract}")"
command="$(jq -er '.command | join(" ")' "${contract}")"

grep -Fq -- "${command}" "${script_path}" || fail "campaign command is missing from ${script_path}"
grep -Fq -- "$(jq -er '.sharding.shard_index_env' "${contract}")" "${script_path}" ||
  fail "shard index environment is missing from ${script_path}"
grep -Fq -- "$(jq -er '.sharding.shard_count_env' "${contract}")" "${script_path}" ||
  fail "shard count environment is missing from ${script_path}"

grep -Fq -- "${command}" "${merge_script_path}" || fail "campaign command is missing from ${merge_script_path}"
grep -Fq -- "$(jq -er '.sharding.shard_count_env' "${contract}")" "${merge_script_path}" ||
  fail "merge shard count environment is missing from ${merge_script_path}"
grep -Fq -- "$(jq -er '.sharding.merge_dir_env' "${contract}")" "${merge_script_path}" ||
  fail "merge directory environment is missing from ${merge_script_path}"

echo "m6-conformance execution contract matches ${workflow_path}"
