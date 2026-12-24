"""One cold-target bin compile-only A/B and separate native qualification; never a merge or release gate."""
from __future__ import annotations

import collections
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import shlex
import shutil
import signal
import stat
import subprocess
import tempfile
import time
import tomllib

BASE = "5fe7b2177867a65a90bc2e96d13da6e41b8ff5d0"
SOURCE = {
    "Cargo.toml": "8ed0a759e6893ba65b4159bbcd875e6ffec2244b",
    "Cargo.lock": "9a9cceb04b0633319bfe5444d6f3939833d959fe",
    ".cargo/config.toml": "61ccb311e2a6998a2f7066c8995ccbcd60494080",
    ".github/workflows/ci.yml": "3a63aa8678af5f75ec7c8f5bbc77d85ae1e763b0",
    "crates/oxide-batch-cli/Cargo.toml": "e3bc80867e3cff1a6b43eb3e5116cbf5fe563c86",
    "crates/oxide-batch-cli/src/bin/oxide-batch.rs": "acb4d1c7d3d3683d0d8338893d6a0a9e80695885",
    "xtask/Cargo.toml": "1e7cd378e23462433303085bb78808053e1e4b47",
    "xtask/src/main.rs": "a3cea67ebf879f11238b9ef1e55fa9a87e45e7e1",
    "xtask/src/bin/retained_evidence_policy.rs": "aeaa81d8ae10e6ceb5a602ecf01f3af337bce447",
}
ADDED = {
    ".github/workflows/research-eg52-bin-doc-compile-pair-v5.yml",
    ".github/research/eg52-bin-doc-compile-pair-v5.py",
}
TOOL = {"cargo": "cargo 1.100.1 (3acc79c0c 2026-11-05)",
        "rustc": "rustc 1.100.1 (20ddd0171 2026-11-25)",
        "rustdoc": "rustdoc 1.100.1 (20ddd0171 2026-11-25)"}
# Canonical package, Cargo target, manifest and source paths, and historical actual
# native libtest group sizes. Order remains the verified ordinary CI order.
BIN_TARGETS = (
    ("oxide-batch-cli", "oxide-batch", "crates/oxide-batch-cli/Cargo.toml",
     "crates/oxide-batch-cli/src/bin/oxide-batch.rs", 1),
    ("oxide-batch-xtask", "oxide-batch-xtask", "xtask/Cargo.toml", "xtask/src/main.rs", 404),
    ("oxide-batch-xtask", "retained_evidence_policy", "xtask/Cargo.toml",
     "xtask/src/bin/retained_evidence_policy.rs", 13),
)
DOC_NAMES = ("oxide_batch", "oxide_batch_cli", "oxide_batch_core",
             "oxide_batch_plan", "oxide_batch_repository", "oxide_batch_test")
REP_EXTERNAL = {"serde", "tokio", "sqlx_core", "mongodb", "tiberius"}
SUMMARY = re.compile(
    r"test result: ok\. (\d+) passed; 0 failed; 0 ignored; 0 measured; "
    r"0 filtered out; finished in (\d+(?:\.\d+)?)s"
)
COMPILE = re.compile(
    r"\s*Finished `test` profile \[unoptimized \+ debuginfo\] target\(s\) in "
    r"(?:(\d+)m )?(\d+(?:\.\d+)?)s"
)
FOOTER = re.compile(
    r"all doctests ran in \d+(?:\.\d+)?s; merged doctests compilation took \d+(?:\.\d+)?s"
)
# Verbose Cargo may echo package-scoped build-script stdout before build-finished.
# A matching locked name/version only permits bounded non-evidence text.
BUILD_LOG = re.compile(r"\[([A-Za-z0-9_-]+) ([^\s\]]+)\] ([^\r\n]+)")
MAX_ARTIFACT_BYTES = 2 * 1024 * 1024 * 1024
LIST_TOTAL = re.compile(r"(\d+) tests?, 0 benchmarks?")
TEST_NAME = re.compile(r"(.+): test")
COMPILER_FLAGS = {"opt-level", "debuginfo", "debug-assertions", "overflow-checks"}
OVERRIDE = re.compile(
    r"(?:RUSTC|RUSTC_WRAPPER|RUSTC_WORKSPACE_WRAPPER|RUSTFLAGS|RUSTDOC|RUSTDOCFLAGS|"
    r"CARGO_ENCODED_RUSTFLAGS|CARGO_ENCODED_RUSTDOCFLAGS|CARGO_HOME|CARGO_INCREMENTAL|"
    r"CARGO_PROFILE_.*|CARGO_BUILD_.*|CARGO_TARGET_.*|CARGO_NET_OFFLINE)"
)
# Ordinary hosted runners pre-set CARGO_HOME. Its value is never reused.
class Hold(Exception):
    pass

def need(condition, reason):
    if not condition:
        raise Hold(reason)

def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

def emit(kind, **fields):
    print("EG52 " + json.dumps({"kind": kind, **fields}, sort_keys=True), flush=True)

def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True,
        stderr=subprocess.DEVNULL, timeout=40).strip()

def native_summary(stdout, expected):
    lines = [line for line in stdout.splitlines() if line.startswith("test result:")]
    matches = [SUMMARY.fullmatch(line) for line in lines]
    need(all(matches), "unexpected-native-summary")
    passed = tuple(int(m[1]) for m in matches)
    need(passed == expected, "native-summary-count-drift")
    return sum(passed), round(sum(float(m[2]) for m in matches), 3)

def list_inventory(stdout, lane, expected_groups):
    groups, names = [], []
    for line in stdout.splitlines():
        if not line.strip() or (lane == "doc" and FOOTER.fullmatch(line)):
            continue
        if match := TEST_NAME.fullmatch(line):
            names.append(match[1])
            continue
        if match := LIST_TOTAL.fullmatch(line):
            need(len(names) == int(match[1]) == len(set(names)), "list-group-mismatch")
            groups.append(tuple(sorted(names)))
            names = []
            continue
        raise Hold("unexpected-list-output")
    need(not names and tuple(map(len, groups)) == expected_groups, "list-group-layout")
    return digest(groups), tuple(map(len, groups))

def compiled_seconds(stderr):
    matches = [COMPILE.fullmatch(s) for s in stderr.splitlines() if COMPILE.fullmatch(s)]
    need(len(matches) == 1, "compile-time-receipt")
    m = matches[0]
    return 60 * int(m[1] or 0) + float(m[2])

def command_lines(stderr):
    for line in stderr.splitlines():
        m = re.fullmatch(r"\s*Running `(.*)`", line)
        if not m:
            continue
        try:
            words = shlex.split(m[1])
        except ValueError:
            raise Hold("compiler-argv-format") from None
        env = {}
        while words and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", words[0]):
            name, val = words.pop(0).split("=", 1)
            env[name] = val
        if words:
            yield env, words[0], words[1:]

def option_values(args, flag):
    values = []
    for i, arg in enumerate(args):
        if arg == flag:
            need(i + 1 < len(args), "flag-argument-missing")
            values.append(args[i + 1])
        elif flag.startswith("--") and arg.startswith(flag + "="):
            values.append(arg.split("=", 1)[1])
    return values

def codegen(args):
    values = {}
    for i, arg in enumerate(args):
        if arg == "-C":
            need(i + 1 < len(args), "codegen-argument")
            val = args[i + 1]
        elif arg.startswith("-C") and len(arg) > 2:
            val = arg[2:]
        else:
            continue
        name, _, setting = val.partition("=")
        if name in COMPILER_FLAGS:
            need(name not in values and bool(setting), "duplicate-profile-flag")
            values[name] = setting
    opt = values.get("opt-level", "0")
    debug = values.get("debuginfo", "0")
    assertions = values.get("debug-assertions", "on" if opt == "0" else "off")
    overflow = values.get("overflow-checks", assertions)
    need(opt in {"0", "2"} and assertions in {"on", "off"} and overflow in {"on","off"},
         "unexpected-effective-profile")
    return opt, debug, assertions, overflow

def exact_tool(exe, toolbin, child_path):
    """Accept an absolute compiler or a bare name resolved on the exact child PATH."""
    name = Path(exe).name
    need(name in {"rustc", "rustdoc"}, "unknown-tool-name")
    if Path(exe).is_absolute():
        resolved = Path(exe).resolve()
    else:
        need(exe == name and all(part and Path(part).is_absolute()
                                  for part in child_path.split(os.pathsep)),
             "nonabsolute-tool-path")
        selected = shutil.which(name, path=child_path)
        need(selected is not None, "compiler-not-on-isolated-path")
        resolved = Path(selected).resolve()
    need(resolved == (toolbin / name).resolve(), name + "-toolchain")

def compiler_receipt(stderr, repo, home, lane, toolbin, controlled_path):
    compiler = collections.Counter()
    docs = []
    for env, exe, args in command_lines(stderr):
        leaf = Path(exe).name
        if leaf == "rustdoc":
            exact_tool(exe, toolbin, env.get("PATH", controlled_path))
            if "--test" in args:
                name = option_values(args, "--crate-name")
                need(len(name) == 1, "rustdoc-name")
                docs.append((name[0], codegen(args)))
        elif leaf == "rustc":
            exact_tool(exe, toolbin, env.get("PATH", controlled_path))
            names = option_values(args, "--crate-name")
            if not names: # Cargo's rustc capability query
                continue
            need(len(names) == 1 and env.get("CARGO_CRATE_NAME") == names[0], "compiler-unit-name")
            manifest = Path(env.get("CARGO_MANIFEST_DIR", "")).resolve()
            if manifest.is_relative_to(repo):
                origin = "workspace"
            elif manifest.is_relative_to(home / "registry"):
                origin = "registry"
            else:
                raise Hold("unexpected-package-origin")
            key = (names[0], env.get("CARGO_PKG_NAME", ""), env.get("CARGO_PKG_VERSION", ""),
                   origin, tuple(sorted(option_values(args, "--crate-type"))),
                   "--test" in args, tuple(sorted(option_values(args, "--cfg"))),
                   tuple(option_values(args, "--target")))
            compiler[(key, codegen(args))] += 1
    need(bool(compiler), "no-direct-compiler-proof")
    if lane == "bins":
        # Bin identity is independently proved by structured Cargo artifacts,
        # canonical file receipts, and exact post-build invocations.
        need(not docs, "binary-lane-rustdoc")
    else:
        need(tuple(name for name, _ in docs) == DOC_NAMES, "rustdoc-target-proof")
    return compiler, tuple(docs)

def list_doc_targets(stderr):
    names = tuple(re.findall(r"^\s*Doc-tests ([a-z0-9_]+)$", stderr, re.M))
    need(names == DOC_NAMES, "list-target-proof")


def strict_object(pairs):
    result = {}
    for key, value in pairs:
        need(key not in result, "duplicate-json-key")
        result[key] = value
    return result


def strict_json(text):
    try:
        return json.loads(text, object_pairs_hook=strict_object)
    except (ValueError, TypeError):
        raise Hold("invalid-cargo-json") from None


def locked_packages(repo):
    try:
        with (repo / "Cargo.lock").open("rb") as f:
            data = tomllib.load(f)
        pairs = [(p["name"], p["version"]) for p in data["package"]]
    except (ValueError, TypeError, KeyError, OSError):
        raise Hold("lock-package-inventory") from None
    need(bool(pairs) and all(isinstance(name, str) and isinstance(version, str)
                              and name and version for name, version in pairs),
         "lock-package-inventory")
    return set(pairs)


def bin_metadata(stdout, repo):
    """Identify exact frozen workspace bin targets, never parse opaque package IDs."""
    data = strict_json(stdout)
    need(isinstance(data, dict) and data.get("version") == 1, "cargo-metadata-schema")
    need(data.get("workspace_root") == str(repo)
         and data.get("target_directory") == str(repo / "target"), "cargo-metadata-root")
    members, packages = data.get("workspace_members"), data.get("packages")
    need(isinstance(members, list) and all(isinstance(x, str) and x for x in members)
         and len(members) == len(set(members)) and isinstance(packages, list),
         "cargo-metadata-workspace")
    keys = {}
    seen_members = set()
    for pkg in packages:
        need(isinstance(pkg, dict) and isinstance(pkg.get("id"), str)
             and pkg["id"] in members and pkg["id"] not in seen_members
             and isinstance(pkg.get("targets"), list), "cargo-metadata-package")
        seen_members.add(pkg["id"])
        for target in pkg["targets"]:
            need(isinstance(target, dict) and isinstance(target.get("kind"), list),
                 "cargo-metadata-target")
            if target["kind"] != ["bin"]:
                continue
            matched = [row for row in BIN_TARGETS if
                       (pkg.get("name"), target.get("name"), pkg.get("manifest_path"),
                        target.get("src_path")) ==
                       (row[0], row[1], str(repo / row[2]), str(repo / row[3]))]
            need(len(matched) == 1 and target.get("test") is True, "cargo-metadata-bin-target")
            row = matched[0]
            for rel in (row[2], row[3]):
                p = repo / rel
                need(p.is_file() and not p.is_symlink() and p.resolve() == p,
                     "cargo-metadata-source")
            key = (pkg["id"], str(repo / row[2]), row[1], str(repo / row[3]))
            need(key not in keys, "duplicate-bin-metadata")
            keys[key] = row
    need(seen_members == set(members) and set(keys.values()) == set(BIN_TARGETS)
         and len(keys) == len(BIN_TARGETS), "bin-metadata-census")
    return keys


def bin_output(stdout, packages):
    """Separate Cargo's structured build receipts from native test/list output."""
    messages, native = [], []
    finished = False
    for line in stdout.splitlines():
        if finished:
            need(not line.lstrip().startswith("{") and not BUILD_LOG.fullmatch(line),
                 "structured-output-after-build-finished")
            native.append(line)
            continue
        if not line.strip():
            continue
        if not line.startswith("{"):
            m = BUILD_LOG.fullmatch(line)
            need(len(line) <= 8192 and m is not None and (m[1], m[2]) in packages,
                 "unexpected-build-stdout")
            # Do not interpret or emit text produced by a build script.
            continue
        need(len(line) <= 4 * 1024 * 1024, "cargo-json-line-size")
        obj = strict_json(line)
        need(isinstance(obj, dict), "cargo-json-message")
        reason = obj.get("reason")
        need(reason in {"compiler-artifact", "compiler-message", "build-script-executed",
                        "build-finished"}, "unknown-cargo-json-reason")
        if reason == "build-finished":
            need(obj.get("success") is True, "cargo-build-not-successful")
            finished = True
        else:
            messages.append(obj)
    need(finished, "cargo-build-finished-missing")
    return messages, "\n".join(native)


def binary_file(value, repo, deadline):
    """Prove a bounded regular executable under this arm's owned target directory."""
    need(isinstance(value, str) and value and "\0" not in value, "binary-executable-path")
    p = Path(value)
    root = repo / "target"
    need(p.is_absolute() and ".." not in p.parts and p.is_relative_to(root)
         and p != root and root.is_dir() and not root.is_symlink(), "binary-target-path")
    cur = root
    for part in p.relative_to(root).parts:
        cur = cur / part
        need(not cur.is_symlink(), "binary-target-symlink")
    try:
        need(p.resolve(strict=True) == p and p.is_file() and os.access(p, os.X_OK),
             "binary-target-executable")
        with os.fdopen(os.open(p, os.O_RDONLY | os.O_NOFOLLOW), "rb") as f:
            before = os.fstat(f.fileno())
            need(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= MAX_ARTIFACT_BYTES,
                 "binary-target-size")
            hashed = hashlib.sha256()
            read = 0
            while True:
                need(time.monotonic() < deadline, "research-time-budget")
                chunk = f.read(1024 * 1024)
                if not chunk:
                    break
                read += len(chunk)
                need(read <= before.st_size, "binary-target-changed")
                hashed.update(chunk)
            after = os.fstat(f.fileno())
            fields = lambda st: (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)
            need(read == before.st_size and fields(before) == fields(after)
                 and fields(after) == fields(p.stat()), "binary-target-changed")
            return str(p), hashed.hexdigest()
    except (OSError, ValueError):
        raise Hold("binary-target-file") from None


def bin_artifacts(messages, expected, repo, mode, deadline):
    found, paths = {}, {}
    need(mode in {"timed", "list"}, "binary-proof-mode")
    for obj in messages:
        if obj.get("reason") != "compiler-artifact":
            continue
        target, profile = obj.get("target"), obj.get("profile")
        need(isinstance(target, dict) and isinstance(profile, dict)
             and type(profile.get("test")) is bool, "binary-artifact-shape")
        if not profile["test"]:
            continue
        need(target.get("kind") == ["bin"] and target.get("test") is True,
             "unexpected-test-target")
        key = (obj.get("package_id"), obj.get("manifest_path"), target.get("name"),
               target.get("src_path"))
        need(all(isinstance(x, str) and x for x in key) and key in expected
             and key not in found, "unexpected-or-duplicate-bin-target")
        need(obj.get("fresh") is (mode == "list"), "binary-artifact-freshness")
        need(isinstance(obj.get("filenames"), list) and obj.get("executable") in obj["filenames"],
             "binary-artifact-filenames")
        path, sha = binary_file(obj.get("executable"), repo, deadline)
        need(path not in paths, "duplicate-bin-executable")
        found[key] = path
        paths[path] = (expected[key], sha)
    need(set(found) == set(expected), "binary-artifact-census")
    return paths


def qualified_bin_names(stdout, expected):
    """Require all actual named libtest results to match the independently listed names."""
    passed, native_sec = native_summary(stdout, (expected,))
    headers = [int(m[1]) for line in stdout.splitlines()
               if (m := re.fullmatch(r"running (\d+) tests?", line))]
    # Libtest appends this fixed annotation to should-panic results, not lists.
    names = [m[1].removesuffix(" - should panic") for line in stdout.splitlines()
             if (m := re.fullmatch(r"test (.+) \.\.\. ok", line))]
    need(headers == [expected] and len(names) == expected
         and len(set(names)) == expected, "bin-executed-names")
    return digest([tuple(sorted(names))]), passed, native_sec


def verify_hashes(paths, repo, deadline):
    for path, (_, sha) in paths.items():
        need(binary_file(path, repo, deadline) == (path, sha),
             "cold-binary-file-identity")


def qualify_bins(toolbin, repo, env, logs, label, cold, expected, packages, deadline):
    """Run one uniquely selected, unchanged cold executable per Cargo invocation.

    Keep --workspace to preserve workspace-wide feature resolution. Cargo remains
    responsible for runtime directory and environment. A human progress line is
    not evidence of execution; each invocation is supervised and must produce
    exactly one fresh target receipt, exact executable hash and named tests.
    """
    receipts = []
    for index, row in enumerate(BIN_TARGETS):
        keys = {k:v for k,v in expected.items() if v == row}
        paths = {p:v for p,v in cold.items() if v[0] == row}
        need(len(keys) == len(paths) == 1, "bin-qualification-identity")
        argv = [toolbin/"cargo","test","--workspace","--all-features","--locked","--offline",
                "--message-format=json-render-diagnostics","-vv","--bin",row[1]]
        inventory = None
        for mode, extra in (("confirm",["--no-run"]),("list",["--","--list"]),("test",[])):
            verify_hashes(paths, repo, deadline)
            raw, stderr, wall, _ = run(argv+extra,repo,env,logs,
                                      label+f"-bin-{index}-{mode}",deadline)
            messages, native = bin_output(raw, packages)
            need(bin_artifacts(messages,keys,repo,"list",deadline) == paths,
                 "bin-qualification-artifact-mismatch")
            verify_hashes(paths, repo, deadline)
            if mode == "confirm":
                need(not native.strip(), "no-run-unexpected-native-output")
            elif mode == "list":
                inventory, groups = list_inventory(native,"bins",(row[-1],))
                need(groups == (row[-1],), "individual-bin-list-count")
            else:
                actual, count, native_sec = qualified_bin_names(native,row[-1])
                need(actual == inventory, "individual-bin-execution-inventory")
                emit("bin_qualified", arm=label, package=row[0], target=row[1],
                     count=count, inventory_sha256=inventory,
                     artifact_sha256=next(iter(paths.values()))[1],
                     execution_wall_s=wall, native_test_s=native_sec)
                receipts.append((row,inventory,count))
    verify_hashes(cold, repo, deadline)
    need(len(receipts) == len(BIN_TARGETS), "bin-qualification-census")
    return tuple(receipts)


def profile_compare(a, b):
    adjusted = collections.Counter()
    reps = set()
    workspace = set()
    changes = 0
    for (key, flags), count in a.items():
        name, _, _, origin, *_ = key
        opt, debug, assertions, overflow = flags
        if origin == "workspace":
            need(opt == "0", "workspace-opt-not-zero")
            workspace.add(name)
        elif opt == "2":
            # Build scripts/proc macros may have a different baseline debug
            # setting; preserve the actual baseline value for every unit.
            # Ordinary named library units must prove line tables and checks.
            if debug == "line-tables-only" and assertions == overflow == "on":
                reps.add(name)
            changes += count
            opt = "0"
        adjusted[(key, (opt, debug, assertions, overflow))] += count
    need(adjusted == b, "effective-compiler-unit-mismatch")
    need(REP_EXTERNAL <= reps and workspace, "representative-flags-missing")
    return changes, len(a), sorted(REP_EXTERNAL)

def registry_manifest(reg):
    entries = []
    for p in sorted(reg.rglob("*")):
        need(not p.is_symlink(), "registry-symlink")
        if p.is_file():
            with p.open("rb") as f:
                entries.append((str(p.relative_to(reg)), p.stat().st_size, hashlib.file_digest(f,"sha256").hexdigest()))
        else:
            need(p.is_dir(), "registry-special-file")
    need(any(n.endswith(".crate") for n, _, _ in entries), "empty-registry-cache")
    return digest(entries), sum(n.endswith(".crate") for n, _, _ in entries)

def cpu():
    r = resource.getrusage(resource.RUSAGE_CHILDREN)
    return r.ru_utime + r.ru_stime

def run(argv, repo, env, logs, label, deadline):
    remaining = deadline - time.monotonic()
    need(remaining > 1, "research-time-budget")
    out, err = logs / (label + ".out"), logs / (label + ".err")
    started, used = time.monotonic(), cpu()
    with out.open("wb") as of, err.open("wb") as ef:
        p = subprocess.Popen([str(x) for x in argv], cwd=repo, env=env, stdout=of, stderr=ef,
                             start_new_session=True)
        try:
            rc = p.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            # Terminate only this experiment's subprocess group.
            os.killpg(p.pid, signal.SIGTERM)
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait()
            raise Hold("research-time-budget") from None
    elapsed, usage = round(time.monotonic() - started, 3), round(cpu() - used, 3)
    need(rc == 0, label + "-nonzero")
    need(out.stat().st_size <= 64 * 1024 * 1024 and err.stat().st_size <= 64 * 1024 * 1024, "receipt-log-size")
    return out.read_text(errors="strict"), err.read_text(errors="strict"), elapsed, usage

def main():
    deadline = time.monotonic() + 18 * 60 + 30
    need(os.environ.get("GITHUB_REPOSITORY") == "luceat-lux-vestra/oxide-batch"
         and os.environ.get("GITHUB_REF") == "refs/heads/exp/eg52-bin-doc-compile-pair-v5"
         and os.environ.get("GITHUB_EVENT_NAME") == "push"
         and os.environ.get("GITHUB_RUN_ATTEMPT") == "1", "research-ref")
    workspace = Path(os.environ["GITHUB_WORKSPACE"]).resolve()
    head = git(workspace, "rev-parse", "HEAD")
    need(head == os.environ["GITHUB_SHA"] and git(workspace, "rev-list", "--parents", "-n", "1", head).split() == [head, BASE], "frozen-single-parent")
    changed = git(workspace, "diff", "--name-status", BASE, head).splitlines()
    need(set(changed) == {"A\t" + x for x in ADDED}, "research-only-tree")
    for path, sha in SOURCE.items():
        need(git(workspace, "rev-parse", BASE + ":" + path) == sha, "frozen-source-blob")
    need(os.uname().machine == "aarch64" and os.uname().sysname == "Linux", "host-runner")
    need(not any(v and k != "CARGO_HOME" and OVERRIDE.fullmatch(k) for k,v in os.environ.items()),
         "unexpected-inherited-compiler-override")
    toolbin = Path(subprocess.check_output(["rustup","which","--toolchain","stable","rustc"],
                    text=True, timeout=10).strip()).resolve().parent
    for exe, version in TOOL.items():
        need(subprocess.check_output([str(toolbin / exe), "-V"], text=True, timeout=10).strip() == version,
             "stable-toolchain-version")
    emit("preflight", source=BASE, head=head, toolchain="1.100.1", arm="aarch64", scope="bin-compile-only-pair-plus-separate-doc-qualification")
    # Everything created below is job-local; no caches, uploads, credentials or git writes to remote.
    with tempfile.TemporaryDirectory(prefix="eg52-pair-", dir=os.environ["RUNNER_TEMP"]) as t:
        root = Path(t).resolve()
        logs = root / "logs"; logs.mkdir(mode=0o700)
        envbase = {"PATH": f"{toolbin}:/usr/local/bin:/usr/bin:/bin",
                   "LANG":"C.UTF-8", "LC_ALL":"C.UTF-8", "CARGO_TERM_COLOR":"never"}
        def isolated(name, opt):
            arm = root / name; arm.mkdir(mode=0o700)
            home = arm / "home"; home.mkdir(mode=0o700)
            cargo = arm / "cargo"; cargo.mkdir(mode=0o700)
            tmp = arm / "tmp"; tmp.mkdir(mode=0o700)
            (cargo / "config.toml").write_text(
                f'[profile.dev.package."*"]\nopt-level = {opt}\n'
                f'[profile.test.package."*"]\nopt-level = {opt}\n')
            (cargo / "config.toml").chmod(0o600)
            repo = arm / "source"
            subprocess.check_call(["git","-C",str(workspace),"worktree","add","--detach",str(repo),BASE],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=40)
            need(git(repo, "rev-parse", "HEAD") == BASE and not git(repo,"status","--porcelain")
                 and not (repo/"target").exists(), "clean-cold-source")
            return repo, cargo, {**envbase,"HOME":str(home),"TMPDIR":str(tmp),"CARGO_HOME":str(cargo)}
        seedrepo, seedcargo, seedenv = isolated("seed", 2)
        try:
            _,_,fetch_s,_ = run([toolbin/"cargo","fetch","--locked","--target","aarch64-unknown-linux-gnu"],
                                 seedrepo, seedenv, logs, "prefetch", deadline)
            manifest = registry_manifest(seedcargo/"registry")
            emit("prefetch", elapsed_s=fetch_s, crate_archives=manifest[1], registry_sha256=manifest[0])
            specs = [("A",2),("B",0)]
            arms = {}
            for label,opt in specs:
                repo, cargo, env = isolated(label,opt)
                shutil.copytree(seedcargo/"registry",cargo/"registry")
                need(registry_manifest(cargo/"registry") == manifest, "cold-registry-parity")
                metadata_out, _, _, _ = run([toolbin/"cargo","metadata","--no-deps",
                    "--format-version","1","--locked","--offline"], repo, env, logs,
                    label+"-metadata", deadline)
                bin_expected = bin_metadata(metadata_out, repo)
                packages = locked_packages(repo)
                need(registry_manifest(cargo/"registry") == manifest, "metadata-registry-parity")
                need(not (repo/"target").exists(), "metadata-cold-target")
                common = [toolbin/"cargo","test","--workspace","--all-features","--locked","--offline"]
                args = common + ["--message-format=json-render-diagnostics","-vv","--bins","--no-run"]
                raw, stderr, bin_wall, bin_cpu = run(args,repo,env,logs,label+"-bins-compile",deadline)
                messages,native = bin_output(raw,packages)
                need(not native.strip(), "cold-no-run-produced-native-output")
                cold = bin_artifacts(messages,bin_expected,repo,"timed",deadline)
                bin_flags, bin_docs = compiler_receipt(stderr,repo,cargo,"bins",toolbin,env["PATH"])
                compiler_secs = compiled_seconds(stderr)
                emit("cold_bin_compile_provisional", arm=label, wall_s=bin_wall,
                     cpu_s=bin_cpu, cargo_finished_s=compiler_secs, target_count=len(cold))
                # Keep doc phase at the same ordering point in both arms; warm
                # bins qualification does not change the primary compile time.
                qualification = qualify_bins(toolbin,repo,env,logs,label,cold,bin_expected,packages,deadline)
                bin_groups = tuple(v[2] for v in qualification)
                bin_inv = digest(qualification)
                need(bin_groups == (1,404,13), "qualified-bin-counts")
                emit("cold_bin_compile_qualified",arm=label,wall_s=bin_wall,cpu_s=bin_cpu,
                     target_count=len(cold),test_count=sum(bin_groups),inventory_sha256=bin_inv)
                # rustdoc does not support --doc --no-run; report this separately
                # as combined warm-dependency doc compile-and-test wall, not as
                # part of the cold compile-only speed metric.
                expected_doc = (17,1,0,0,0,0,6)
                stdout,stderr,doc_wall,doc_cpu = run(common+["-vv","--doc"],repo,env,logs,label+"-doc",deadline)
                doc_pass,doc_native = native_summary(stdout,expected_doc)
                doc_flags,doc_tools = compiler_receipt(stderr,repo,cargo,"doc",toolbin,env["PATH"])
                doc_compile = compiled_seconds(stderr)
                listed,ls_err,_,_ = run(common+["-vv","--doc","--","--list"],repo,env,logs,label+"-doc-list",deadline)
                list_doc_targets(ls_err)
                doc_inv,doc_groups = list_inventory(listed,"doc",expected_doc)
                verify_hashes(cold,repo,deadline)
                emit("doc_combined_qualified",arm=label,wall_s=doc_wall,cpu_s=doc_cpu,
                     cargo_finished_s=doc_compile,native_test_s=doc_native,
                     tests=doc_pass,inventory_sha256=doc_inv,group_sizes=doc_groups)
                receipts = {"bins": (bin_wall,bin_inv,bin_groups,bin_flags,bin_docs),
                            "doc": (doc_wall,doc_inv,doc_groups,doc_flags,doc_tools)}
                need(not git(repo,"status","--porcelain","--untracked-files=no"),"source-mutation")
                need(git(repo,"rev-parse","HEAD") == BASE, "source-head-mutation")
                arms[label] = receipts
                # Keep measured receipts, not previous-arm build products.
                # Delete only this experiment's cold target after its inventory
                # and source integrity checks to avoid accumulating two builds.
                target = repo / "target"
                need(target.is_dir() and not target.is_symlink(), "owned-target-directory")
                shutil.rmtree(target)
            improvements = {}
            for lane in ("bins","doc"):
                aw, ai, ag, af, ad = arms["A"][lane]
                bw, bi, bg, bf, bd = arms["B"][lane]
                need((ai,ag,ad) == (bi,bg,bd), "inventory-or-rustdoc-mismatch")
                changes, units, reps = profile_compare(af,bf)
                improvements[lane] = [aw,bw]
                emit("matched_lane", lane=lane, adjusted_units=changes, unit_shapes=units,
                     representative_registry=reps, exact_inventory=True, rustdoc_flags_equal=True)
            a,b = improvements["bins"]
            delta = a-b
            pct = 100*delta/a
            emit("pair_result", bin_compile_A_wall_s=round(a,3),bin_compile_B_wall_s=round(b,3),
                 saved_s=round(delta,3),saved_pct=round(pct,3),
                 doc_combined_A_wall_s=improvements["doc"][0],doc_combined_B_wall_s=improvements["doc"][1],
                 passes_material_screen=delta>=30 and pct>=10,
                 verdict="research-only compile-only pilot; no CI wall-time or adoption claim",
                 sample_pairs=1)
        finally:
            for label in ("seed","A","B"):
                repo=root/label/"source"
                if repo.exists():
                    subprocess.run(["git","-C",str(workspace),"worktree","remove","--force",str(repo)],
                        stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=10,check=False)

if __name__ == "__main__":
    try:
        main()
    except Hold as exc:
        emit("HOLD", reason=str(exc))
        raise SystemExit(1) from None
    except Exception:
        emit("HOLD", reason="unexpected-runner-or-parser-failure")
        raise SystemExit(1) from None
