#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
POLICY_PATH = ROOT / ".github" / "repository-settings-policy.json"

STATIC_CHECKS = [
    ("actions-security", [sys.executable, ".github/scripts/validate_actions_security.py"]),
    ("supply-chain-exceptions", [sys.executable, ".github/scripts/validate_supply_chain_exceptions.py"]),
    ("release-inventory", ["cargo", "run", "--locked", "--offline", "--package", "oxide-batch-xtask", "--", "release-crates"]),
    ("release-negative-contract", ["cargo", "test", "--locked", "--offline", "--package", "oxide-batch-xtask", "--test", "release_negative_contract"]),
    ("retained-evidence-policy", ["cargo", "run", "--locked", "--offline", "--package", "oxide-batch-xtask", "--bin", "retained_evidence_policy"]),
    ("retained-evidence-provenance", ["cargo", "run", "--locked", "--offline", "--package", "oxide-batch-xtask", "--", "evidence"]),
]


class ApiFailure(RuntimeError):
    pass


class GitHubReadClient:
    def __init__(self, repository: str, token: str):
        self.base = f"https://api.github.com/repos/{repository}"
        self.headers = {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "oxide-batch-hardening-drift-audit",
        }

    def get(self, path: str):
        request = urllib.request.Request(self.base + path, headers=self.headers, method="GET")
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                raw = response.read()
                return json.loads(raw) if raw else None
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, ValueError) as exc:
            raise ApiFailure(f"GET {path or '/'} failed: {exc}") from exc


def command(argv):
    return subprocess.run(
        argv, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    )


def finding(control: str, details: str):
    return {"control": control, "details": details}


def result(classification, policy_findings, infrastructure_failures, manual_readback):
    return {
        "schema_version": 1,
        "classification": classification,
        "policy_findings": policy_findings,
        "infrastructure_failures": infrastructure_failures,
        "manual_readback": manual_readback,
    }


def classify(policy_findings, infrastructure_failures):
    if infrastructure_failures:
        return "infrastructure-failure"
    if policy_findings:
        return "policy-drift"
    return "clean"


def manual_inventory(policy):
    return [
        {
            "id": control["id"],
            "classification": control["classification"],
            "expected": control["expected"],
            "rationale": control.get("rationale"),
        }
        for control in policy["controls"]
        if control["readback"] == "manual-readback"
    ]


def reporting_path_violations(root=ROOT):
    security = (root / "SECURITY.md").read_text(encoding="utf-8")
    conduct = (root / "CODE_OF_CONDUCT.md").read_text(encoding="utf-8")
    violations = []
    for needle in ("Report a vulnerability", "[SECURITY]", "CODE_OF_CONDUCT.md"):
        if needle not in security:
            violations.append(f"SECURITY.md no longer contains {needle!r}")
    for needle in ("Report a vulnerability", "[CONDUCT]", "SECURITY.md"):
        if needle not in conduct:
            violations.append(f"CODE_OF_CONDUCT.md no longer contains {needle!r}")
    return violations


def run_static_checks(run=command):
    policy_findings = []
    infrastructure = []

    for detail in reporting_path_violations():
        policy_findings.append(finding("reporting-paths", detail))

    cargo_fetch = run(["cargo", "fetch", "--locked"])
    cargo_ready = cargo_fetch.returncode == 0
    if not cargo_ready:
        infrastructure.append(
            finding("cargo-tooling", cargo_fetch.stdout.strip() or "cargo fetch --locked failed")
        )

    for control, argv in STATIC_CHECKS:
        if argv[0] == "cargo" and not cargo_ready:
            continue
        completed = run(argv)
        if completed.returncode != 0:
            policy_findings.append(
                finding(control, completed.stdout.strip() or f"exit {completed.returncode}")
            )
    return policy_findings, infrastructure


def rules_by_type(ruleset):
    if not isinstance(ruleset, dict) or not isinstance(ruleset.get("rules"), list):
        raise ApiFailure("ruleset returned malformed rules inventory")
    rules = {}
    for rule in ruleset["rules"]:
        if not isinstance(rule, dict):
            raise ApiFailure("ruleset returned malformed rule")
        kind = rule.get("type")
        if not isinstance(kind, str) or not kind.strip() or kind in rules:
            raise ApiFailure("ruleset returned missing or duplicate rule type")
        rules[kind] = rule
    return rules


def rule_parameters(rules, kind):
    if kind not in rules:
        return {}
    parameters = rules[kind].get("parameters")
    if not isinstance(parameters, dict):
        raise ApiFailure(f"ruleset returned malformed {kind} parameters")
    return parameters


def ref_scope(ruleset):
    conditions = ruleset.get("conditions")
    ref_name = conditions.get("ref_name") if isinstance(conditions, dict) else None
    if not isinstance(ref_name, dict):
        raise ApiFailure("ruleset returned malformed ref scope")
    for key in ("include", "exclude"):
        values = ref_name.get(key)
        if not isinstance(values, list) or any(
            not isinstance(value, str) or not value.strip() for value in values
        ):
            raise ApiFailure(f"ruleset returned malformed ref {key}")
        if len(set(values)) != len(values):
            raise ApiFailure(f"ruleset returned duplicate ref {key}")
    return ref_name


def status_checks(status):
    checks = status.get("required_status_checks")
    if not isinstance(checks, list):
        raise ApiFailure("ruleset returned malformed required checks")
    result = []
    contexts = set()
    for check in checks:
        if not isinstance(check, dict):
            raise ApiFailure("ruleset returned malformed required check")
        context, integration = check.get("context"), check.get("integration_id")
        if (
            not isinstance(context, str) or not context.strip()
            or context in contexts or type(integration) is not int
        ):
            raise ApiFailure("ruleset returned missing, duplicate or malformed check identity")
        contexts.add(context)
        result.append({"context": context, "integration_id": integration})
    return result


def ruleset_value(control_id, ruleset):
    rules = rules_by_type(ruleset)
    pr = rule_parameters(rules, "pull_request")
    status = rule_parameters(rules, "required_status_checks")
    field = control_id.rsplit(".", 1)[-1]
    if field in ("name", "target", "enforcement"):
        return ruleset.get(field)
    if field == "rule_types":
        return list(rules)
    if field == "target_default_branch":
        return ref_scope(ruleset)["include"] == ["~DEFAULT_BRANCH"]
    if field == "ref_pattern":
        return ref_scope(ruleset)["include"]
    if field == "ref_exclusions":
        return ref_scope(ruleset)["exclude"]
    membership = {
        "deletion_protection": "deletion",
        "non_fast_forward_protection": "non_fast_forward",
        "required_linear_history": "required_linear_history",
        "pull_request_required": "pull_request",
        "update_protection": "update",
        "signed_commits": "required_signatures",
    }
    if field in membership:
        return membership[field] in rules
    review_fields = {
        "allowed_merge_methods": "allowed_merge_methods",
        "review_thread_resolution": "required_review_thread_resolution",
        "required_approving_review_count": "required_approving_review_count",
        "extra_approval_for_unattributed_changes": "require_extra_approval_for_unattributed_changes",
        "dismiss_stale_reviews_on_push": "dismiss_stale_reviews_on_push",
        "required_reviewers": "required_reviewers",
        "require_code_owner_review": "require_code_owner_review",
        "require_last_push_approval": "require_last_push_approval",
    }
    if field in review_fields:
        return pr.get(review_fields[field])
    if field == "strict_required_status_checks":
        return status.get("strict_required_status_checks_policy")
    if field == "do_not_enforce_on_create":
        return status.get(field)
    if field == "required_status_checks":
        return status_checks(status)
    if field == "bypass_actors":
        if "bypass_actors" not in ruleset:
            raise ApiFailure("ruleset omitted bypass_actors; required readback unverified")
        actors = ruleset["bypass_actors"]
        if not isinstance(actors, list) or any(not isinstance(actor, dict) for actor in actors):
            raise ApiFailure("ruleset returned malformed bypass_actors")
        return actors
    raise KeyError(control_id)


def repository_value(control_id, repository):
    mapping = {
        "repository.visibility": "visibility",
        "repository.default_branch": "default_branch",
    }
    key = mapping[control_id]
    if not isinstance(repository, dict) or key not in repository:
        raise ApiFailure(f"repository readback omitted {key!r}")
    return repository[key]


def compare_expected(expected, actual):
    if type(expected) is not type(actual):
        return False
    if isinstance(expected, list):
        # Canonical typed JSON comparison is order-independent without
        # collapsing duplicate entries, null, booleans or malformed objects.
        return sorted(json.dumps(value, sort_keys=True) for value in expected) == sorted(
            json.dumps(value, sort_keys=True) for value in actual
        )
    return expected == actual


def run_live_policy_checks(client, policy):
    findings = []
    infrastructure = []
    cache = {}

    def get_cached(name, path):
        if name not in cache:
            cache[name] = client.get(path)
        payload = cache[name]
        if name in ("main-ruleset", "tag-ruleset"):
            expected_id = policy[
                "main_ruleset_id" if name == "main-ruleset" else "release_tag_ruleset_id"
            ]
            if (
                not isinstance(payload, dict)
                or type(payload.get("id")) is not int
                or payload["id"] != expected_id
                or payload.get("source_type") != "Repository"
                or payload.get("source") != policy["repository"]
            ):
                raise ApiFailure(f"{name} returned wrong or malformed repository ruleset identity")
        return payload

    for control in policy["controls"]:
        if control["readback"] == "manual-readback":
            continue
        cid = control["id"]
        try:
            if control["readback"] == "repository-api":
                actual = repository_value(cid, get_cached("repository", ""))
            elif control["readback"] == "main-ruleset-api":
                actual = ruleset_value(
                    cid, get_cached("main-ruleset", f"/rulesets/{policy['main_ruleset_id']}")
                )
            elif control["readback"] == "release-tag-ruleset-api":
                actual = ruleset_value(
                    cid, get_cached("tag-ruleset", f"/rulesets/{policy['release_tag_ruleset_id']}")
                )
            elif control["readback"] == "dependency-graph-api":
                payload = get_cached("dependency-graph", "/dependency-graph/sbom")
                actual = isinstance(payload, dict) and isinstance(payload.get("sbom"), dict)
            elif control["readback"] == "pvr-api":
                payload = get_cached("pvr", "/private-vulnerability-reporting")
                if not isinstance(payload, dict) or "enabled" not in payload:
                    raise ApiFailure("private-vulnerability-reporting returned malformed payload")
                actual = payload["enabled"]
            else:
                raise KeyError(control["readback"])
        except (ApiFailure, KeyError) as exc:
            infrastructure.append(finding(cid, str(exc)))
            continue

        if not compare_expected(control["expected"], actual):
            findings.append(
                finding(cid, f"expected {control['expected']!r}, live readback {actual!r}")
            )
    return findings, infrastructure


def run_audit(client, run=command):
    policy = json.loads(POLICY_PATH.read_text(encoding="utf-8"))
    policy_findings, infrastructure = run_static_checks(run)
    live_findings, live_infra = run_live_policy_checks(client, policy)
    policy_findings.extend(live_findings)
    infrastructure.extend(live_infra)
    manual = manual_inventory(policy)
    return result(classify(policy_findings, infrastructure), policy_findings, infrastructure, manual)


def synthetic(mode):
    policy = json.loads(POLICY_PATH.read_text(encoding="utf-8"))
    manual = manual_inventory(policy)
    if mode == "clean":
        return result("clean", [], [], manual)
    if mode == "policy-drift":
        return result("policy-drift", [finding("synthetic", "safe synthetic policy drift")], [], manual)
    if mode == "infrastructure-failure":
        return result("infrastructure-failure", [], [finding("synthetic", "safe synthetic readback failure")], manual)
    raise ValueError(mode)


def exit_code_for(classification):
    return {"clean": 0, "policy-drift": 1, "infrastructure-failure": 2}[classification]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--test-mode",
        choices=("live", "clean", "policy-drift", "infrastructure-failure"),
        default="live",
    )
    args = parser.parse_args()
    try:
        if args.test_mode == "live":
            repository = os.environ.get("GITHUB_REPOSITORY")
            token = os.environ.get("GITHUB_TOKEN")
            if not repository or not token:
                raise ApiFailure("GITHUB_REPOSITORY and GITHUB_TOKEN are required for live audit")
            audit = run_audit(GitHubReadClient(repository, token))
        else:
            audit = synthetic(args.test_mode)
    except (ApiFailure, OSError, ValueError, json.JSONDecodeError) as exc:
        audit = result(
            "infrastructure-failure", [], [finding("audit-runner", str(exc))], []
        )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(audit, indent=2, sort_keys=True))
    return exit_code_for(audit["classification"])


if __name__ == "__main__":
    raise SystemExit(main())
