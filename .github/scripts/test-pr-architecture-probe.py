import copy
import json
import os
import runpy
import shlex
import shutil
import subprocess
import sys
import tempfile
import textwrap
from contextlib import redirect_stdout
from dataclasses import dataclass
from io import BytesIO, StringIO, TextIOWrapper
from pathlib import Path
from unittest.mock import patch

S = Path(__file__).with_name("pr-architecture-probe.py")
M = runpy.run_path(str(S))
PASS = []


def check(condition, context):
    # Keep executable fixture checks active even when Python runs with -O.
    if not condition:
        raise AssertionError(context)


@dataclass(frozen=True)
class NativeRevision:
    base: str
    head: str
    merge: str


@dataclass(frozen=True)
class ReceiptScenario:
    args: list[str] | None = None
    cargo_exit: int = 0
    expect_invoked: bool = True
    cargo_stderr: str = ""


@dataclass(frozen=True)
class ScopeScenario:
    items: list[tuple[str, str, str]] | None = None
    route: bool = False
    env_extra: dict[str, str] | None = None
    count: int | None = None
    scope_ok: bool = True


# The documented protocol literal, not the classifier output, owns the fixture.
MARKER = b"<!-- ci-architecture-probe: oxide-batch-cli-integration-test -->"
if M["MARKER"] != MARKER:
    raise AssertionError("classifier marker differs from documented contract")
documentation = (
    S.resolve().parents[2] / "docs/engineering/actions-security.md"
).read_bytes()
if documentation.count(b"`" + MARKER + b"`") != 1:
    raise AssertionError("documented marker missing or ambiguous")
PASS.append("documented-marker-contract")
A = "docs/architecture/spikes/0005-retention-replay.rs"
D = A[:-3] + ".md"
E = "docs/architecture/decisions/README.md"
C = "src/main.rs"


def run(repo, *args, stdin_data=None):
    e = os.environ.copy()
    e.update(
        {
            "GIT_AUTHOR_NAME": "Scope fixture",
            "GIT_AUTHOR_EMAIL": "scope@example.invalid",
            "GIT_COMMITTER_NAME": "Scope fixture",
            "GIT_COMMITTER_EMAIL": "scope@example.invalid",
        }
    )
    return (
        subprocess.check_output(
            ["git", "-C", str(repo), *args],
            input=stdin_data,
            stderr=subprocess.DEVNULL,
            env=e,
        )
        .decode()
        .strip()
    )


def write(repo, path, content):
    p = repo / path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(content)


def record(items):
    return "".join(f"{s}\t{p}\t{prev}\n" for s, p, prev in items).encode()


valid = [("added", A, ""), ("added", D, ""), ("modified", E, "")]


def invoke(repo, revision, items=None, **kwargs):
    items = list(valid) if items is None else items
    params = {
        "repo-root": str(repo),
        "count": len(items),
        "event": "pull_request",
        "base-ref": "main",
        "repo": "test/repo",
        "head-repo": "test/repo",
        "base": revision.base,
        "head": revision.head,
        "merge": revision.merge,
    }
    if kwargs.keys() - (params.keys() | {"preflight"}):
        raise AssertionError("unknown fixture option")
    params.update(kwargs)
    # Exercise the actual classifier main/argparse with fixed option names and
    # single-token values. The actual workflow scope-shell cases below also
    # execute a separate CLI process; these unit fixtures need no child process.
    argv = [
        str(S),
        f"--repo-root={params['repo-root']}",
        f"--count={params['count']}",
        f"--event={params['event']}",
        f"--base-ref={params['base-ref']}",
        f"--repo={params['repo']}",
        f"--head-repo={params['head-repo']}",
        f"--base={params['base']}",
        f"--head={params['head']}",
        f"--merge={params['merge']}",
    ]
    if params.get("preflight", False):
        argv.append("--preflight")
    output = StringIO()
    with (
        TextIOWrapper(BytesIO(record(items)), encoding="ascii") as stdin,
        patch.object(sys, "argv", argv),
        patch.object(sys, "stdin", stdin),
        redirect_stdout(output),
    ):
        if M["main"]() != 0:
            raise AssertionError("classifier main failed")
    return json.loads(output.getvalue())


def assert_result(name, res, want=True):
    if bool(res) != want:
        raise AssertionError((name, res, want))
    PASS.append(name)


header = b"tree " + b"a" * 40
check(
    (M["merge_tree_header"]([header]) == "a" * 40),
    "native commit tree header differs",
)
PASS.append("exact-commit-tree-header")
for name, headers in (
    ("missing-commit-tree-header", [b"parent " + b"a" * 40]),
    ("malformed-commit-tree-header", [b"tree not-a-sha"]),
    ("duplicate-commit-tree-header", [header, header]),
):
    try:
        M["merge_tree_header"](headers)
    except ValueError:
        PASS.append(name)
    else:
        raise AssertionError(name)


def compare_native_tree_bytes(repo, base, merge, name):
    # Preserve the old native commit-diff command as the independent comparator.
    # Both invocations read exact objects from this disposable repository.
    diff_args = (
        "diff-tree",
        "--no-commit-id",
        "-r",
        "--raw",
        "--no-renames",
        "--no-ext-diff",
        "--abbrev=40",
        "-z",
    )
    base_tree = run(repo, "rev-parse", f"{base}^{{tree}}")
    merge_tree = run(repo, "rev-parse", f"{merge}^{{tree}}")
    commit_bytes = M["git"](repo, *diff_args, base, merge)
    tree_bytes = M["git"](repo, *diff_args, "--end-of-options", base_tree, merge_tree)
    check(commit_bytes == tree_bytes, (name, "raw native tree diff drift"))
    PASS.append(name)


def native(repo, base, head, tree=None, parents=None):
    tree = tree or run(repo, "rev-parse", head + "^{tree}")
    pp = parents or [base, head]
    args = ["commit-tree", tree]
    for p in pp:
        args += ["-p", p]
    return run(repo, *args, stdin_data=b"merge fixture\n")


with tempfile.TemporaryDirectory(prefix="oxide-probe-fixtures-") as tmp:
    repo = Path(tmp) / "-trusted base"
    repo.mkdir()
    run(repo, "init", "-q")
    write(repo, E, b"old\n")
    write(repo, C, b"fn main() {}\n")
    run(repo, "add", ".")
    run(repo, "commit", "-qm", "base")
    base = run(repo, "rev-parse", "HEAD")

    def reset():
        run(repo, "checkout", "-q", "--detach", base)
        run(repo, "clean", "-dfq")

    def head_with(marker=MARKER, changes=None, probe_mode=None, doc_mode=None):
        reset()
        write(repo, A, b"// isolated probe\n")
        write(repo, D, b"# Purpose\n" + marker + b"\n")
        write(repo, E, b"updated\n")
        for path, content in (changes or {}).items():
            write(repo, path, content)
        for path, mode in ((A, probe_mode), (D, doc_mode)):
            if mode == "symlink":
                (repo / path).unlink()
                (repo / path).symlink_to("/dev/null")
            elif mode == "executable":
                (repo / path).chmod(0o755)
        run(repo, "add", ".")
        run(repo, "commit", "-qm", "candidate")
        h = run(repo, "rev-parse", "HEAD")
        merge = native(repo, base, h)
        reset()
        return h, merge

    h, m = head_with()
    revision = NativeRevision(base, h, m)
    assert_result("positive-native-exact", invoke(repo, revision))
    compare_native_tree_bytes(repo, base, m, "root-base-tree-diff-parity")
    empty_tree = run(repo, "mktree", stdin_data=b"")
    empty_root = run(repo, "commit-tree", empty_tree, stdin_data=b"empty root\n")
    compare_native_tree_bytes(repo, empty_root, h, "empty-root-tree-diff-parity")
    base_tree = run(repo, "rev-parse", f"{base}^{{tree}}")
    unchanged = native(repo, base, h, tree=base_tree)
    compare_native_tree_bytes(repo, base, unchanged, "empty-tree-diff-parity")
    assert_result(
        "empty-tree-delta-rejected",
        invoke(repo, NativeRevision(base, h, unchanged)),
        False,
    )
    for name, pair in (
        ("non-tree-base-rejected", (base, base_tree)),
        ("non-tree-merge-rejected", (base_tree, m)),
    ):
        try:
            M["merge_inventory"](repo, *pair)
        except ValueError:
            PASS.append(name)
        else:
            raise AssertionError(name)
    assert_result(
        "relative-spaced-repository-cwd",
        invoke(Path(os.path.relpath(repo, Path.cwd())), revision),
    )
    assert_result(
        "missing-repository-cwd-fallback", invoke(repo / "missing", revision), False
    )
    empty_bin = Path(tmp) / "empty bin"
    empty_bin.mkdir()
    with patch.dict(os.environ, {"PATH": str(empty_bin)}):
        assert_result("missing-git-executable-fallback", invoke(repo, revision), False)

    # The Git executable is looked up under the caller's original cwd even
    # when PATH is relative and the native repository is elsewhere.
    fixture_bin = Path(tmp) / "fixture tools"
    fixture_bin.mkdir()
    git_path = shutil.which("git")
    check(git_path is not None, "fixture requires Git")
    (fixture_bin / "git").symlink_to(Path(git_path).absolute())
    with patch.dict(os.environ, {"PATH": os.path.relpath(fixture_bin, Path.cwd())}):
        assert_result("relative-git-search-from-original-cwd", invoke(repo, revision))
    positive = invoke(repo, revision)
    check(
        (
            positive
            == {
                "path": A,
                "blob": run(repo, "rev-parse", f"{h}:{A}"),
                "tree": run(repo, "rev-parse", f"{m}^{{tree}}"),
            }
        ),
        "native positive result identity differs",
    )
    PASS.append("positive-identity")
    check(
        (invoke(repo, NativeRevision(base, h, m), preflight=True) == {"path": A}),
        "preflight path differs",
    )
    PASS.append("fixed-options-preflight")
    assert_result(
        "option-like-fixture-value",
        invoke(repo, NativeRevision(base, h, m), head="--preflight"),
        False,
    )
    try:
        invoke(repo, NativeRevision(base, h, m), unknown_fixture_option=True)
    except AssertionError as error:
        check(
            (str(error) == "unknown fixture option"),
            "unexpected rejection reason for an unknown fixture option",
        )
        PASS.append("unknown-fixture-option")
    else:
        raise AssertionError("fixture accepted an unknown process option")
    for name, key, value in [
        ("fork", "head-repo", "other/repo"),
        ("release", "base-ref", "release/0.7"),
        ("merge-group", "event", "merge_group"),
        ("push", "event", "push"),
        ("invalid-sha", "head", "refs/heads/main"),
        ("missing-object", "merge", "a" * 40),
        ("count-mismatch", "count", 10),
    ]:
        assert_result(
            name, invoke(repo, NativeRevision(base, h, m), **{key: value}), False
        )
    cases = {
        "empty": [],
        "duplicate": valid + [valid[0]],
        "prior-path": [("added", A, C), *valid[1:]],
        "rename": [("renamed", A, C), *valid[1:]],
        "copy": [("copied", A, C), *valid[1:]],
        "delete": [("removed", A, ""), *valid[1:]],
        "modified-probe": [("modified", A, ""), *valid[1:]],
        "modified-pair": [valid[0], ("modified", D, ""), valid[2]],
        "missing-pair": [valid[0], valid[2]],
        "second-rs": valid + [("added", "docs/architecture/spikes/0006-other.rs", "")],
        "mixed-product": valid + [("modified", C, "")],
        "mixed-config": valid + [("modified", ".github/workflows/ci.yml", "")],
        "mixed-lockfile": valid + [("modified", "Cargo.lock", "")],
        "other-doc": valid + [("modified", "README.md", "")],
        "sensitive-doc": valid
        + [("modified", "docs/engineering/dependency-policy.md", "")],
        "absolute": valid
        + [("modified", "/docs/architecture/decisions/README.md", "")],
        "double-slash": valid
        + [("modified", "docs//architecture/decisions/README.md", "")],
        "traversal": valid
        + [("modified", "docs/architecture/../architecture/decisions/README.md", "")],
        "backslash": valid
        + [("modified", "docs\\architecture\\spikes\\README.md", "")],
        "nonascii": valid + [("modified", "docs/architecture/decisions/1111-é.md", "")],
        "uppercase": valid
        + [("modified", "docs/architecture/decisions/1111-HELLO.md", "")],
        "unknown-status": valid + [("changed", E, "")],
        "metadata-tamper": valid
        + [("added", "docs/architecture/decisions/0002-unobserved.md", "")],
    }
    for name, items in cases.items():
        assert_result(
            name, invoke(repo, NativeRevision(base, h, m), items=items), False
        )
    for name, marker in [
        ("missing-marker", b"default"),
        ("duplicate-marker", MARKER + b"\n" + MARKER),
        ("indented-marker", b" " + MARKER),
        ("oversize-doc", MARKER + b"\n" + b"a" * (1024 * 1024)),
    ]:
        hh, mm = head_with(marker=marker)
        assert_result(name, invoke(repo, NativeRevision(base, hh, mm)), False)
    for name, probe_mode, doc_mode in [
        ("probe-symlink", "symlink", None),
        ("doc-symlink", None, "symlink"),
        ("probe-executable", "executable", None),
    ]:
        hh, mm = head_with(probe_mode=probe_mode, doc_mode=doc_mode)
        compare_native_tree_bytes(repo, base, mm, name + "-tree-diff-parity")
        assert_result(name, invoke(repo, NativeRevision(base, hh, mm)), False)
    # Exercise an actual native rename, which --no-renames must enumerate as
    # deletion/addition and the classifier must continue to reject.
    reset()
    write(repo, A, b"// isolated probe\n")
    write(repo, D, b"# Purpose\n" + MARKER + b"\n")
    run(repo, "mv", E, "docs/architecture/decisions/0007-renamed.md")
    run(repo, "add", ".")
    run(repo, "commit", "-qm", "rename fixture")
    rename_head = run(repo, "rev-parse", "HEAD")
    rename_merge = native(repo, base, rename_head)
    reset()
    compare_native_tree_bytes(repo, base, rename_merge, "rename-tree-diff-parity")
    assert_result(
        "actual-rename-tree-delta-rejected",
        invoke(repo, NativeRevision(base, rename_head, rename_merge)),
        False,
    )
    hh, mm = head_with(changes={C: b"fn changed() {}\n"})
    assert_result(
        "actual-hidden-product-delta", invoke(repo, NativeRevision(base, hh, mm)), False
    )
    hh, mm = head_with(changes={A: b"x" * (256 * 1024 + 1)})
    assert_result("oversize-probe", invoke(repo, NativeRevision(base, hh, mm)), False)
    wrong = native(repo, base, h, parents=[h, base])
    assert_result(
        "reversed-merge-parents", invoke(repo, NativeRevision(base, h, wrong)), False
    )
    # Same parent IDs but unrelated merge composition must not be trusted.
    hh, mm = head_with(changes={A: b"changed bytes\n"})
    spoof = native(repo, base, h, tree=run(repo, "rev-parse", hh + "^{tree}"))
    assert_result(
        "probe-blob-drift", invoke(repo, NativeRevision(base, h, spoof)), False
    )
    # The merge has the exact regular-file blob bytes, but its head parent
    # declared the same bytes as an executable. Both source paths must remain
    # regular in the reviewed head as well as the actual native merge.
    for name, pm, dm, path in (
        ("head-probe-mode-drift", "executable", None, A),
        ("head-description-mode-drift", None, "executable", D),
    ):
        hh, _ = head_with(probe_mode=pm, doc_mode=dm)
        check(
            (
                run(repo, "rev-parse", f"{hh}:{path}")
                == run(repo, "rev-parse", f"{h}:{path}")
            ),
            "mode-drift fixture must preserve exact blob bytes",
        )
        synthetic = native(repo, base, hh, tree=run(repo, "rev-parse", h + "^{tree}"))
        assert_result(name, invoke(repo, NativeRevision(base, hh, synthetic)), False)
    # An actual base-advanced branch with a matching merge composition is qualified,
    # while the candidate's obsolete product differs. Require exact parents/tree.
    reset()
    write(repo, C, b"fn latest() {}\n")
    run(repo, "add", ".")
    run(repo, "commit", "-qm", "latest")
    newbase = run(repo, "rev-parse", "HEAD")
    run(repo, "checkout", "-q", "--detach", h)
    write(repo, C, b"fn latest() {}\n")
    run(repo, "add", ".")
    tree = run(repo, "write-tree")
    merged = native(repo, newbase, h, tree=tree)
    run(repo, "reset", "--hard", "HEAD")
    run(repo, "checkout", "-q", "--detach", newbase)
    compare_native_tree_bytes(repo, newbase, merged, "advanced-base-tree-diff-parity")
    assert_result(
        "base-advanced-exact-merge", invoke(repo, NativeRevision(newbase, h, merged))
    )
    assert_result(
        "trusted-checkout-mismatch", invoke(repo, NativeRevision(base, h, m)), False
    )
print("PASS", len(PASS), ",".join(PASS))


# Execute the actual checked-in aggregate Bash step, not a restatement of it.
root = Path(__file__).resolve().parents[2]
source = (root / ".github/workflows/pr-ci.yml").read_text()
gate = source.split("  direct-merge-gate:\n", 1)[1].split("        run: |\n", 1)[1]
shell = textwrap.dedent(gate)
subprocess.run(["bash", "-n"], input=shell.encode(), check=True)
check(
    ("      - architecture-probe\n" in source),
    "aggregate gate does not depend on the architecture-probe job",
)
check(
    (
        "needs.scope.outputs.docs_only != 'true' && needs.scope.outputs.scanner_maintenance_only != 'true' && needs.scope.outputs.architecture_probe_only != 'true'"
        in source
    ),
    "normal product Rust route must exclude all three separately classified routes",
)
check(
    (
        "if: ${{ needs.scope.outputs.classification_outcome == 'success' && needs.scope.outputs.architecture_probe_only == 'true' }}"
        in source
    ),
    "focused job must require successful exact scope classification",
)
check(
    ('&& [ -f "$probe_classifier" ]; then' in source),
    "trusted classifier must exist before the focused route is considered",
)
check(
    ("&& timeout 60s git -C .trusted-base fetch --no-tags --depth=1 origin" in source),
    "focused scope must use bounded native merge fetch",
)
campaigns = {
    f"CAMPAIGN_{name}_RESULT": "skipped"
    for name in [
        "SOAK",
        "GATE_B",
        "GATE_H",
        "UPGRADE",
        "SECURITY",
        "PERFORMANCE",
        "CONFORMANCE",
        "CANCELLATION",
        "CRASH_RESTORE",
        "M6_CONFORMANCE",
        "RESOURCE_BOUNDS",
    ]
}
full = dict(
    PR_DRAFT="false",
    SCOPE_RESULT="success",
    CLASSIFICATION_OUTCOME="success",
    DOCS_ONLY="false",
    SCANNER_MAINTENANCE_ONLY="false",
    ARCHITECTURE_PROBE_ONLY="false",
    ARCHITECTURE_PROBE_RESULT="skipped",
    EVIDENCE_IMPACT="true",
    SUPPLY_IMPACT="true",
    DIRECT_WORKFLOWS="[]",
    RUST_RESULT="success",
    DEPENDENCY_RESULT="success",
    EVIDENCE_RESULT="success",
    SUPPLY_RESULT="success",
    CODEQL_RUNTIME_CLASSIFICATION_OUTCOME="success",
    CODEQL_RUNTIME_REQUIRED="false",
    CODEQL_RUNTIME_RESULT="skipped",
    **campaigns,
)
focused = dict(
    full,
    ARCHITECTURE_PROBE_ONLY="true",
    ARCHITECTURE_PROBE_RESULT="success",
    RUST_RESULT="skipped",
)
scanner = dict(full, SCANNER_MAINTENANCE_ONLY="true", RUST_RESULT="skipped")
docs = dict(
    full,
    DOCS_ONLY="true",
    RUST_RESULT="skipped",
    DEPENDENCY_RESULT="skipped",
    EVIDENCE_IMPACT="false",
    SUPPLY_IMPACT="false",
    EVIDENCE_RESULT="skipped",
    SUPPLY_RESULT="skipped",
)
gate_pass = []


def check_gate(name, env, want):
    res = subprocess.run(
        ["bash"],
        input=shell.encode(),
        env=dict(os.environ, **env),
        capture_output=True,
        check=False,
    )
    if (res.returncode == 0) != want:
        raise AssertionError(
            (name, res.returncode, res.stdout.decode(), res.stderr.decode())
        )
    gate_pass.append(name)


for name, env in (
    ("full", full),
    ("scanner", scanner),
    ("docs", docs),
    ("focused", focused),
):
    check_gate(name, env, True)
check_gate(
    "focused-required-CodeQL",
    dict(focused, CODEQL_RUNTIME_REQUIRED="true", CODEQL_RUNTIME_RESULT="success"),
    True,
)
for name, overrides in (
    ("no-probe", {"ARCHITECTURE_PROBE_RESULT": "skipped"}),
    ("failed-probe", {"ARCHITECTURE_PROBE_RESULT": "failure"}),
    ("cancelled-probe", {"ARCHITECTURE_PROBE_RESULT": "cancelled"}),
    ("unexpected-full", {"RUST_RESULT": "success"}),
    ("missing-dependency", {"DEPENDENCY_RESULT": "skipped"}),
    ("missing-evidence", {"EVIDENCE_RESULT": "skipped"}),
    ("missing-supply", {"SUPPLY_RESULT": "skipped"}),
    (
        "evidence-flag-disabled",
        {"EVIDENCE_IMPACT": "false", "EVIDENCE_RESULT": "skipped"},
    ),
    ("supply-flag-disabled", {"SUPPLY_IMPACT": "false", "SUPPLY_RESULT": "skipped"}),
    ("docs-class-conflict", {"DOCS_ONLY": "true", "DEPENDENCY_RESULT": "skipped"}),
    ("scanner-class-conflict", {"SCANNER_MAINTENANCE_ONLY": "true"}),
    (
        "campaign-conflict",
        {
            "DIRECT_WORKFLOWS": '[".github/workflows/m5-soak.yml"]',
            "CAMPAIGN_SOAK_RESULT": "success",
        },
    ),
    ("unknown-probe-flag", {"ARCHITECTURE_PROBE_ONLY": ""}),
    ("unknown-classification", {"CLASSIFICATION_OUTCOME": "failure"}),
    ("incomplete-scope", {"SCOPE_RESULT": "failure"}),
    ("required-CodeQL-skipped", {"CODEQL_RUNTIME_REQUIRED": "true"}),
):
    check_gate(name, dict(focused, **overrides), False)
check_gate(
    "full-cannot-substitute-probe",
    dict(full, RUST_RESULT="skipped", ARCHITECTURE_PROBE_RESULT="success"),
    False,
)
check_gate("unexpected-probe", dict(docs, ARCHITECTURE_PROBE_RESULT="success"), False)
print("GATE_PASS", len(gate_pass), ",".join(gate_pass))

# Execute the actual embedded Python compile invocation and artifact receipt
# against a mock Cargo. An unsupported command must fail before Cargo is called.
job = source.split("  architecture-probe:\n", 1)[1].split("  dependency:\n", 1)[0]
check(
    ("      contents: read\n" in job and "persist-credentials: false" in job),
    "focused job needs read-only contents and no persisted credentials",
)
check(
    ("actions/cache" not in job), "focused job must not write or restore shared caches"
)
invocation_line = next(
    line for line in job.splitlines() if "python3 -I - +stable test" in line
)
argv = shlex.split(invocation_line.split(" <<'PY'", 1)[0])[3:]
expected_args = [
    "+stable",
    "test",
    "--locked",
    "-p",
    "oxide-batch-cli",
    "--test",
    "eg52_architecture_probe",
    "--no-run",
    "--message-format=json",
]
check(
    (argv == expected_args),
    "actual embedded compile command differs from expected no-run invocation",
)
receipt = textwrap.dedent(
    job.split(invocation_line + "\n", 1)[1].split("          PY\n", 1)[0]
)
compile(receipt, "compile and artifact receipt", "exec")
check(
    (
        receipt.count(
            "subprocess.run(command, stdout=output, stderr=errors, check=False)"
        )
        == 1
    ),
    "embedded compile must execute one fixed Cargo invocation",
)
receipt_pass = []
with tempfile.TemporaryDirectory(prefix="oxide-probe-receipt-") as td:
    rr = Path(td)
    src = rr / "crates/oxide-batch-cli/tests/eg52_architecture_probe.rs"
    manifest = rr / "crates/oxide-batch-cli/Cargo.toml"
    exe = rr / "target/debug/deps/eg52_architecture_probe-test"
    for p in (src, manifest, exe):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"fixture only, never execute")
    mock = rr / "bin" / "cargo"
    mock.parent.mkdir()
    mock.write_text(
        '#!/bin/sh\nprintf "%s\\n" "$@" > "$MOCK_ARGS_RECORD"\nprintf "%s" "$MOCK_CARGO_JSON"\nprintf "%s" "$MOCK_CARGO_STDERR" >&2\nexit "$MOCK_CARGO_EXIT"\n'
    )
    mock.chmod(0o755)
    args_record = rr / "args-record"
    a = {
        "reason": "compiler-artifact",
        "target": {
            "kind": ["test"],
            "name": "eg52_architecture_probe",
            "src_path": str(src),
        },
        "profile": {"test": True},
        "manifest_path": str(manifest),
        "executable": str(exe),
    }
    f = {"reason": "build-finished", "success": True}

    def check_receipt(name, rows, want, scenario=ReceiptScenario()):
        args = list(expected_args) if scenario.args is None else scenario.args
        args_record.unlink(missing_ok=True)
        ev = dict(
            os.environ,
            RUNNER_TEMP=str(rr),
            PROBE_TREE="a" * 40,
            PROBE_BLOB="b" * 40,
            PATH=str(mock.parent) + os.pathsep + os.environ["PATH"],
            MOCK_ARGS_RECORD=str(args_record),
            MOCK_CARGO_EXIT=str(scenario.cargo_exit),
            MOCK_CARGO_STDERR=scenario.cargo_stderr,
            MOCK_CARGO_JSON="".join(json.dumps(x) + "\n" for x in rows),
        )
        res = subprocess.run(
            [sys.executable, "-I", "-", *args],
            input=receipt.encode(),
            env=ev,
            cwd=rr,
            capture_output=True,
            check=False,
        )
        if (res.returncode == 0) != want:
            raise AssertionError(
                (name, res.returncode, res.stdout.decode(), res.stderr.decode())
            )
        check(
            (args_record.exists() == scenario.expect_invoked),
            (
                name,
                "Cargo invoked unexpectedly or missing",
            ),
        )
        if scenario.expect_invoked:
            check((args_record.read_text().splitlines() == expected_args), name)
        if want:
            value = json.loads(res.stdout.decode().splitlines()[-1])
            check(
                (value["target_kind"] == ["test"] and value["profile_test"] is True),
                "named artifact is not a test-profile test target",
            )
            check(
                (
                    value["cargo_invocation"] == ["cargo", *expected_args]
                    and value["cargo_no_run"] is True
                ),
                "receipt did not preserve exact compile-only invocation",
            )
            check(
                ("test_execution" not in value and "database" not in value),
                "compile-only receipt must not claim test or database execution",
            )
        else:
            check(
                (b'"scope": "exact_detached_probe_compile_only"' not in res.stdout),
                name,
            )
        receipt_pass.append(name)
        return res

    check_receipt("named-test-artifact", [a, f], True)
    warning = {
        "reason": "compiler-message",
        "message": {"rendered": "warning: fixture warning"},
    }
    success = check_receipt(
        "success-diagnostics-preserve-receipt",
        [warning, a, f],
        True,
        scenario=ReceiptScenario(cargo_stderr="Cargo status fixture\n"),
    )
    check(
        (
            b"warning: fixture warning" in success.stderr
            and b"Cargo status fixture" in success.stderr
        ),
        "successful compile lost compiler or Cargo diagnostics",
    )
    for name, field, val in (
        ("wrong-kind", "target.kind", ["bin"]),
        ("wrong-name", "target.name", "different"),
        ("wrong-src", "target.src_path", str(rr / "other.rs")),
        ("not-test-profile", "profile.test", False),
        ("wrong-manifest", "manifest_path", str(rr / "Cargo.toml")),
        ("missing-exe", "executable", str(rr / "missing")),
        ("null-exe", "executable", None),
    ):
        b = copy.deepcopy(a)
        parts = field.split(".")
        obj = b
        for part in parts[:-1]:
            obj = obj[part]
        obj[parts[-1]] = val
        check_receipt(name, [b, f], False)
    bad = rr / "outside-target"
    bad.write_bytes(b"not executed")
    check_receipt("outside-target", [dict(a, executable=str(bad)), f], False)
    sl = exe.parent / "link"
    sl.symlink_to(exe)
    check_receipt("symlink", [dict(a, executable=str(sl)), f], False)
    check_receipt("duplicate-artifact", [a, a, f], False)
    check_receipt("missing-finish", [a], False)
    check_receipt("failed-finish", [a, dict(f, success=False)], False)
    check_receipt("duplicate-finish", [a, f, f], False)
    check_receipt(
        "cargo-nonzero", [a, f], False, scenario=ReceiptScenario(cargo_exit=17)
    )
    diagnostic = {
        "reason": "compiler-message",
        "message": {"rendered": "error: mismatched types\nfixture :: marker ##[ text"},
    }
    failure = check_receipt(
        "cargo-diagnostics-on-failure",
        [diagnostic, "non-object", {"reason": "compiler-message"}, f],
        False,
        scenario=ReceiptScenario(cargo_exit=42),
    )
    check((failure.returncode == 42), "compiler failure exit code changed")
    check(
        (
            b"error: mismatched types" in failure.stderr
            and b"fixture " in failure.stderr
        ),
        "compiler failure diagnostics lost",
    )
    check(
        (b"::" not in failure.stderr and b"##[" not in failure.stderr),
        "compiler failure emitted raw workflow command marker",
    )
    failure = check_receipt(
        "cargo-stderr-before-json",
        [],
        False,
        scenario=ReceiptScenario(
            cargo_exit=44,
            cargo_stderr="error: failed before JSON\nfixture :: marker ##[ text",
        ),
    )
    check(
        (failure.returncode == 44 and b"error: failed before JSON" in failure.stderr),
        "pre-JSON Cargo failure exit or diagnostic missing",
    )
    check(
        (b"::" not in failure.stderr and b"##[" not in failure.stderr),
        "pre-JSON Cargo failure emitted raw workflow command marker",
    )
    long_diagnostic = {
        "reason": "compiler-message",
        "message": {"rendered": "한\x1b" * 4000},
    }
    failure = check_receipt(
        "bounded-cargo-diagnostics",
        [long_diagnostic, f],
        False,
        scenario=ReceiptScenario(cargo_exit=43),
    )
    check(
        (failure.returncode == 43 and b"diagnostics truncated" in failure.stderr),
        "bounded compiler diagnostics lost exit or truncation notice",
    )
    check((len(failure.stderr) <= 32768), "compiler diagnostics exceed byte cap")
    for line in failure.stderr.decode("ascii").splitlines():
        if line.startswith("cargo diagnostic: "):
            check(
                (isinstance(json.loads(line[len("cargo diagnostic: ") :]), str)),
                "compiler diagnostic line is not a JSON string",
            )
    failure = check_receipt(
        "bounded-cargo-stderr",
        [],
        False,
        scenario=ReceiptScenario(cargo_exit=45, cargo_stderr="한" * 8000),
    )
    check(
        (failure.returncode == 45 and b"diagnostics truncated" in failure.stderr),
        "bounded Cargo stderr lost exit or truncation notice",
    )
    check((len(failure.stderr) <= 32768), "Cargo stderr exceeds byte cap")
    for line in failure.stderr.decode("ascii").splitlines():
        if line.startswith("cargo stderr: "):
            check(
                (isinstance(json.loads(line[len("cargo stderr: ") :]), str)),
                "Cargo stderr line is not a JSON string",
            )
    for name, bad_args in (
        ("missing-no-run", [x for x in expected_args if x != "--no-run"]),
        ("duplicate-no-run", [*expected_args, "--no-run"]),
        (
            "other-test-target",
            ["other" if x == "eg52_architecture_probe" else x for x in expected_args],
        ),
        ("extra-execution-flag", [*expected_args, "--", "--nocapture"]),
    ):
        check_receipt(
            name,
            [a, f],
            False,
            scenario=ReceiptScenario(args=bad_args, expect_invoked=False),
        )
print("RECEIPT_PASS", len(receipt_pass), ",".join(receipt_pass))

# Exercise the actual scope step, including native fetch and outputs, against
# a local fixture Git origin and deterministic PR API replies. No network.
scope_step = source.split(
    "      - name: Classify merge-time authority from trusted base\n", 1
)[1].split("      - name: Classify selective CodeQL runtime", 1)[0]
scope_shell = textwrap.dedent(scope_step.split("        run: |\n", 1)[1])
subprocess.run(["bash", "-n"], input=scope_shell.encode(), check=True)
scope_pass = []
with tempfile.TemporaryDirectory(prefix="oxide-probe-scope-shell-") as td:
    rr = Path(td)
    origin = rr / "origin"
    work = rr / "work"
    tools = rr / "bin"
    origin.mkdir()
    work.mkdir()
    tools.mkdir()
    run(origin, "init", "-q")
    policy_paths = [
        ".github/scripts/pr-scope.py",
        ".github/pr-scope-policy.json",
        "docs/engineering/retained-evidence-policy.json",
    ]
    policy_paths += [
        p.relative_to(root).as_posix()
        for p in sorted((root / "tests/fixtures").glob("**/campaign-semantics.json"))
    ]
    for name in policy_paths:
        write(origin, name, (root / name).read_bytes())
    write(origin, E, b"old\n")
    write(origin, "Cargo.lock", b"base-only fixture\n")
    run(origin, "add", ".")
    run(origin, "commit", "-qm", "prior trusted base")
    oldbase = run(origin, "rev-parse", "HEAD")
    write(origin, ".github/scripts/pr-architecture-probe.py", S.read_bytes())
    run(origin, "add", ".")
    run(origin, "commit", "-qm", "new trusted base")
    base = run(origin, "rev-parse", "HEAD")
    mock = tools / "gh"
    mock.write_text(
        "#!/bin/sh\ncase \"$*\" in\n  *'/files?'*) printf '%s\\n' \"$MOCK_FILES_JSON\" ;;\n  *'/pulls/'*) printf '%s\\n' \"$MOCK_PR_JSON\" ;;\n  *) exit 97 ;;\nesac\n"
    )
    mock.chmod(0o755)

    def fixture_head(b, marker=MARKER, extra=False):
        run(origin, "checkout", "-q", "--detach", b)
        run(origin, "clean", "-dfq")
        write(origin, A, b"// probe fixture\n")
        write(origin, D, b"# purpose\n" + marker + b"\n")
        write(origin, E, b"updated\n")
        if extra:
            write(origin, "Cargo.lock", b"changed graph fixture\n")
        run(origin, "add", ".")
        run(origin, "commit", "-qm", "head")
        h = run(origin, "rev-parse", "HEAD")
        m = native(origin, b, h)
        run(origin, "update-ref", f"refs/heads/fixture-{m[:12]}", m)
        return h, m

    h, m = fixture_head(base)
    no_marker_h, no_marker_m = fixture_head(base, marker=b"no route declaration")
    mixed_h, mixed_m = fixture_head(base, extra=True)
    old_h, old_m = fixture_head(oldbase)
    wrong_m = native(origin, base, h, parents=[h, base])
    run(origin, "update-ref", "refs/heads/wrong-parents", wrong_m)
    run(work, "clone", "-q", "--no-hardlinks", str(origin), ".trusted-base")

    def scope_case(name, revision, scenario=ScopeScenario()):
        b, hh, mm = revision.base, revision.head, revision.merge
        items = list(valid) if scenario.items is None else scenario.items
        trusted = work / ".trusted-base"
        run(trusted, "checkout", "-q", "--detach", b)
        out = work / "output"
        out.write_text("")
        pr = {
            "base": {"sha": b, "repo": {"full_name": "test/repo"}},
            "head": {"sha": hh},
            "changed_files": len(items) if scenario.count is None else scenario.count,
        }
        files = [
            [
                dict(
                    status=status,
                    filename=path,
                    **({"previous_filename": prev} if prev else {}),
                )
                for status, path, prev in items
            ]
        ]
        ev = dict(
            os.environ,
            PATH=str(tools) + os.pathsep + os.environ["PATH"],
            MOCK_PR_JSON=json.dumps(pr),
            MOCK_FILES_JSON=json.dumps(files),
            GH_TOKEN="fixture-unused",
            BASE_SHA=b,
            HEAD_SHA=hh,
            HEAD_REPO="test/repo",
            BASE_REF="main",
            MERGE_SHA=mm,
            PR_NUMBER="123",
            TRUSTED_CHECKOUT="success",
            GITHUB_REPOSITORY="test/repo",
            GITHUB_EVENT_NAME="pull_request",
            GITHUB_OUTPUT=str(out),
        )
        ev.update(scenario.env_extra or {})
        res = subprocess.run(
            ["bash"],
            cwd=work,
            input=scope_shell.encode(),
            env=ev,
            capture_output=True,
            check=False,
        )
        if (res.returncode == 0) != scenario.scope_ok:
            raise AssertionError(
                (name, res.returncode, res.stdout.decode(), res.stderr.decode())
            )
        outputs = dict(line.split("=", 1) for line in out.read_text().splitlines())
        check(
            (
                outputs["architecture_probe_only"]
                == ("true" if scenario.route else "false")
            ),
            (
                name,
                outputs,
                res.stderr.decode(),
            ),
        )
        if scenario.route:
            check(
                (outputs["architecture_probe_path"] == A),
                "scope output probe path differs",
            )
            check(
                (
                    outputs["architecture_probe_blob"]
                    == run(origin, "rev-parse", f"{hh}:{A}")
                ),
                "scope output probe blob differs",
            )
            check(
                (
                    outputs["architecture_probe_tree"]
                    == run(origin, "rev-parse", f"{mm}^{{tree}}")
                ),
                "scope output native merge tree differs",
            )
            check(
                (
                    outputs["docs_only"] == "false"
                    and outputs["scanner_maintenance_only"] == "false"
                ),
                "scope focused route must not set other classification flags",
            )
            check(
                (
                    outputs["supply_chain_impact"] == "true"
                    and outputs["evidence_impact"] == "true"
                ),
                "scope focused route must preserve supply and evidence impact",
            )
            check(
                (outputs["direct_workflows"] == "[]"),
                "scope focused route must not imply direct campaigns",
            )
        else:
            check(
                (
                    not outputs["architecture_probe_path"]
                    and not outputs["architecture_probe_blob"]
                    and not outputs["architecture_probe_tree"]
                ),
                "fallback emitted focused route output identity",
            )
        scope_pass.append(name)

    scope_case(
        "actual-shell-native-positive",
        NativeRevision(base, h, m),
        scenario=ScopeScenario(route=True),
    )
    scope_case("missing-target-marker", NativeRevision(base, no_marker_h, no_marker_m))
    scope_case(
        "fork",
        NativeRevision(base, h, m),
        scenario=ScopeScenario(env_extra={"HEAD_REPO": "fork/repo"}),
    )
    scope_case(
        "release",
        NativeRevision(base, h, m),
        scenario=ScopeScenario(env_extra={"BASE_REF": "release/0.7"}),
    )
    scope_case(
        "merge-group",
        NativeRevision(base, h, m),
        scenario=ScopeScenario(env_extra={"GITHUB_EVENT_NAME": "merge_group"}),
    )
    scope_case(
        "mixed-lockfile",
        NativeRevision(base, mixed_h, mixed_m),
        scenario=ScopeScenario(items=valid + [("modified", "Cargo.lock", "")]),
    )
    scope_case("omitted-native-lockfile", NativeRevision(base, mixed_h, mixed_m))
    scope_case("missing-merge-fetch", NativeRevision(base, h, "a" * 40))
    scope_case("wrong-merge-parents", NativeRevision(base, h, wrong_m))
    scope_case("old-trusted-base", NativeRevision(oldbase, old_h, old_m))
    scope_case(
        "metadata-count-mismatch",
        NativeRevision(base, h, m),
        scenario=ScopeScenario(count=4, scope_ok=False),
    )
print("SCOPE_SHELL_PASS", len(scope_pass), ",".join(scope_pass))
