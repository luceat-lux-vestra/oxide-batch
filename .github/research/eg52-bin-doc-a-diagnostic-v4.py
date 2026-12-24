"""One cold-target baseline A diagnostic; never a comparison, merge or release gate."""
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
    ".github/workflows/research-eg52-bin-doc-a-diagnostic-v4.yml",
    ".github/research/eg52-bin-doc-a-diagnostic-v4.py",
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


# Bound *additional diagnostic* work independently of the original guard.
# Counts for the original Running-record collection remain exact, while sampled
# classifications are explicitly partial if any record is not inspected.
DIAG_MAX_RECORDS = 32
DIAG_MAX_LINE_CHARS = 8192
DIAG_MAX_CHARS = 65536


def binary_execution_shape_diagnostic(running, paths, mode):
    """Summarize bounded fixed categories only; no raw logs or paths."""
    counts = {
        "quoted": 0,
        "unittests_progress": 0,
        "tests_progress": 0,
        "doc_tests_progress": 0,
        "malformed_backticks": 0,
        "bare_running": 0,
        "other_unquoted": 0,
    }
    command_counts = {
        "parse_failure": 0,
        "empty_command": 0,
        "known_absolute": 0,
        "unknown_absolute": 0,
        "relative": 0,
        "correct_argv": 0,
        "wrong_argv": 0,
        "duplicate_known_target": 0,
    }
    seen, ordered = set(), []
    considered = 0
    classified = 0
    inspected_chars = 0
    overlong = 0
    aggregate_limit_reached = False
    for line in running[:DIAG_MAX_RECORDS]:
        size = len(line)
        if size > DIAG_MAX_LINE_CHARS:
            # Do not normalize, parse, copy substrings or classify this record.
            considered += 1
            overlong += 1
            continue
        if inspected_chars + size > DIAG_MAX_CHARS:
            aggregate_limit_reached = True
            break
        considered += 1
        classified += 1
        inspected_chars += size
        if re.fullmatch(r"\s*Running `.*`", line):
            counts["quoted"] += 1
            try:
                commands = tuple(command_lines(line))
            except Hold:
                command_counts["parse_failure"] += 1
                continue
            if len(commands) != 1:
                command_counts["empty_command"] += 1
                continue
            _, exe, args = commands[0]
            p = Path(exe)
            if not p.is_absolute():
                command_counts["relative"] += 1
            elif str(p) not in paths:
                command_counts["unknown_absolute"] += 1
            else:
                command_counts["known_absolute"] += 1
                if str(p) in seen:
                    command_counts["duplicate_known_target"] += 1
                seen.add(str(p))
                ordered.append(paths[str(p)][0])
            if args == (["--list"] if mode == "list" else []):
                command_counts["correct_argv"] += 1
            else:
                command_counts["wrong_argv"] += 1
            continue
        payload = line.lstrip()[len("Running"):].strip()
        if not payload:
            category = "bare_running"
        elif "`" in payload:
            category = "malformed_backticks"
        elif re.match(r"^unittests\s+", payload):
            category = "unittests_progress"
        elif re.match(r"^tests\s+", payload):
            category = "tests_progress"
        elif re.match(r"^doc-tests\s+", payload):
            category = "doc_tests_progress"
        else:
            category = "other_unquoted"
        counts[category] += 1
    expected = len(BIN_TARGETS)
    total = len(running)
    complete = classified == total
    return {
        "mode": mode,
        "diagnostic_status": "complete" if complete else "truncated",
        "expected_targets": expected,
        "running_records": total,
        "count_matches": total == expected,
        "considered_records": considered,
        "classified_records": classified,
        "unclassified_records": total - classified,
        "inspected_chars": inspected_chars,
        "overlong_records_observed": overlong,
        "record_budget_exceeded": total > DIAG_MAX_RECORDS,
        "aggregate_limit_reached": aggregate_limit_reached,
        "all_records_quoted": counts["quoted"] == total if complete else None,
        "running_classes": counts,
        "quoted_command_classes": command_counts,
        "unique_known_targets_observed": len(seen),
        "known_target_order_matches": tuple(ordered) == BIN_TARGETS if complete else None,
        # This function is invoked only after the original predicate fails.
        "original_guard_matches": False,
    }


def bin_execution_receipt(messages, stderr, expected, repo, mode, deadline):
    """Join structured, exact frozen identities to every actual post-build command."""
    paths = bin_artifacts(messages, expected, repo, mode, deadline)
    lines = stderr.splitlines()
    finished = [i for i, line in enumerate(lines) if COMPILE.fullmatch(line)]
    need(len(finished) == 1, "binary-execution-build-boundary")
    post_build = lines[finished[0] + 1:]
    running = [line for line in post_build if re.match(r"\s*Running\b", line)]
    shape_matches = (len(running) == len(BIN_TARGETS)
                     and all(re.fullmatch(r"\s*Running `.*`", line) for line in running))
    if not shape_matches:
        # Diagnostic failure must not replace or mask the pre-existing HOLD.
        try:
            emit("binary_execution_log_shape_v2",
                 **binary_execution_shape_diagnostic(running, paths, mode))
        except Exception:
            try:
                emit("binary_execution_log_shape_v2", mode=mode,
                     diagnostic_status="unavailable",
                     expected_targets=len(BIN_TARGETS), running_records=len(running),
                     original_guard_matches=False)
            except Exception:
                pass
    need(shape_matches, "binary-execution-log-shape")
    seen, ordered = set(), []
    for _, exe, args in command_lines("\n".join(post_build)):
        p = Path(exe)
        need(p.is_absolute() and str(p) in paths and str(p) not in seen,
             "unexpected-bin-execution")
        need(args == (["--list"] if mode == "list" else []), "binary-execution-argv")
        seen.add(str(p))
        row, sha = paths[str(p)]
        ordered.append((row, str(p), sha))
    need(seen == set(paths) and tuple(row for row, _, _ in ordered) == BIN_TARGETS,
         "binary-execution-census")
    return tuple(ordered)


def baseline_profile_receipt(compiler):
    reps = set()
    workspace = set()
    registry_opt2_units = 0
    for (key, flags), count in compiler.items():
        name, _, _, origin, *_ = key
        opt, debug, assertions, overflow = flags
        if origin == "workspace":
            need(opt == "0", "workspace-opt-not-zero")
            workspace.add(name)
        elif opt == "2":
            # The same representative registry units must prove the baseline
            # line tables, debug assertions and overflow checks.
            if debug == "line-tables-only" and assertions == overflow == "on":
                reps.add(name)
            registry_opt2_units += count
    need(REP_EXTERNAL <= reps and workspace, "representative-flags-missing")
    return registry_opt2_units, len(compiler), sorted(REP_EXTERNAL)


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
         and os.environ.get("GITHUB_REF") == "refs/heads/exp/eg52-bin-doc-a-diagnostic-v4"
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
    emit("preflight", source=BASE, head=head, toolchain="1.100.1", arm="aarch64", scope="bin-doc-baseline-A-only")
    # Everything created below is job-local; no caches, uploads, credentials or git writes to remote.
    with tempfile.TemporaryDirectory(prefix="eg52-baseline-a-", dir=os.environ["RUNNER_TEMP"]) as t:
        root = Path(t).resolve()
        logs = root / "logs"; logs.mkdir(mode=0o700)
        envbase = {"PATH": f"{toolbin}:/usr/local/bin:/usr/bin:/bin",
                   "LANG":"C.UTF-8", "LC_ALL":"C.UTF-8", "CARGO_TERM_COLOR":"never"}
        def isolated(name):
            arm = root / name; arm.mkdir(mode=0o700)
            home = arm / "home"; home.mkdir(mode=0o700)
            cargo = arm / "cargo"; cargo.mkdir(mode=0o700)
            tmp = arm / "tmp"; tmp.mkdir(mode=0o700)
            (cargo / "config.toml").write_text(
                '[profile.dev.package."*"]\nopt-level = 2\n'
                '[profile.test.package."*"]\nopt-level = 2\n')
            (cargo / "config.toml").chmod(0o600)
            repo = arm / "source"
            subprocess.check_call(["git","-C",str(workspace),"worktree","add","--detach",str(repo),BASE],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=40)
            need(git(repo, "rev-parse", "HEAD") == BASE and not git(repo,"status","--porcelain")
                 and not (repo/"target").exists(), "clean-cold-source")
            return repo, cargo, {**envbase,"HOME":str(home),"TMPDIR":str(tmp),"CARGO_HOME":str(cargo)}
        seedrepo, seedcargo, seedenv = isolated("seed")
        try:
            _,_,fetch_s,_ = run([toolbin/"cargo","fetch","--locked","--target","aarch64-unknown-linux-gnu"],
                                 seedrepo, seedenv, logs, "prefetch", deadline)
            manifest = registry_manifest(seedcargo/"registry")
            emit("prefetch", elapsed_s=fetch_s, crate_archives=manifest[1], registry_sha256=manifest[0])
            label = "A"
            repo, cargo, env = isolated(label)
            shutil.copytree(seedcargo/"registry",cargo/"registry")
            need(registry_manifest(cargo/"registry") == manifest, "cold-registry-parity")
            metadata_out, _, _, _ = run([toolbin/"cargo","metadata","--no-deps",
                "--format-version","1","--locked","--offline"], repo, env, logs,
                label+"-metadata", deadline)
            bin_expected = bin_metadata(metadata_out, repo)
            packages = locked_packages(repo)
            need(registry_manifest(cargo/"registry") == manifest, "metadata-registry-parity")
            need(not (repo/"target").exists(), "metadata-cold-target")
            lanes = {}
            for lane, expected in (("bins",(1,404,13)),("doc",(17,1,0,0,0,0,6))):
                argv = [toolbin/"cargo","test","--workspace","--all-features","--locked","--offline"]
                if lane == "bins":
                    argv += ["--message-format=json-render-diagnostics"]
                args = argv + ["-vv","--"+lane]
                stdout, stderr, wall, cpus = run(args, repo, env, logs, label+"-"+lane, deadline)
                messages = []
                if lane == "bins":
                    need(expected == tuple(row[-1] for row in BIN_TARGETS), "binary-native-target-counts")
                    messages, stdout = bin_output(stdout, packages)
                passed, native_sec = native_summary(stdout, expected)
                compiled = compiled_seconds(stderr)
                emit("native_lane_provisional", arm=label, lane=lane, tests=passed, wall_s=wall,
                     cpu_s=cpus, compile_s=compiled, native_test_s=native_sec,
                     compiler_proof="pending")
                flags, docs = compiler_receipt(stderr,repo,cargo,lane,toolbin,env["PATH"])
                bin_proof = None
                if lane == "bins":
                    bin_proof = bin_execution_receipt(messages, stderr, bin_expected,
                                                      repo, "timed", deadline)
                    emit("binary_target_proof", arm=label, target_count=len(bin_proof),
                         group_sizes=[row[-1] for row, _, _ in bin_proof],
                         artifact_sha256=digest([sha for _, _, sha in bin_proof]))
                # Emit only fixed receipt fields; no raw compiler or test output.
                emit("timed_lane", arm=label, lane=lane, tests=passed, wall_s=wall,
                     cpu_s=cpus, compile_s=compiled, native_test_s=native_sec)
                lanes[lane] = (argv, expected, passed, wall, flags, docs, bin_proof)
            receipts = {}
            for lane,(argv, expected, passed, wall, flags, docs, bin_proof) in lanes.items():
                list_argv = argv + (["-vv"] if lane == "bins" else []) + ["--"+lane,"--","--list"]
                stdout, stderr,_,_ = run(list_argv,repo,env,logs,
                                         label+"-"+lane+"-list",deadline)
                if lane == "bins":
                    messages, stdout = bin_output(stdout, packages)
                    listed = bin_execution_receipt(messages, stderr, bin_expected,
                                                   repo, "list", deadline)
                    need(listed == bin_proof, "binary-list-file-identity")
                else:
                    list_doc_targets(stderr)
                inv,groups = list_inventory(stdout,lane,expected)
                if lane == "bins":
                    inv = digest([BIN_TARGETS, inv])
                emit("inventory", arm=label,lane=lane,names_sha256=inv,total=passed,
                     group_sizes=groups)
                receipts[lane] = (wall,inv,groups,flags,docs)
            need(not git(repo,"status","--porcelain","--untracked-files=no"),"source-mutation")
            need(git(repo,"rev-parse","HEAD") == BASE, "source-head-mutation")
            # Only baseline evidence: no second arm, parity comparison, timing
            # improvement screen, or adoption claim.
            for lane in ("bins","doc"):
                wall, inv, groups, flags, docs = receipts[lane]
                opt2_units, units, reps = baseline_profile_receipt(flags)
                emit("baseline_profile", arm=label, lane=lane,
                     observed_registry_opt2_units=opt2_units, unit_shapes=units,
                     representative_registry=reps, baseline_profile_verified=True)
            target = repo / "target"
            need(target.is_dir() and not target.is_symlink(), "owned-target-directory")
            shutil.rmtree(target)
            emit("baseline_a_result", arm=label,
                 bin_tests=sum(receipts["bins"][2]), doc_tests=sum(receipts["doc"][2]),
                 baseline_wall_s=round(sum(value[0] for value in receipts.values()),3),
                 pair_executed=False, performance_adoption_claim=False,
                 verdict="baseline diagnostic only; no adoption")
        finally:
            for label in ("seed","A"):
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
