"""One cold-target same-host research pair; never a merge or release gate."""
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
import subprocess
import tempfile
import time

BASE = "5fe7b2177867a65a90bc2e96d13da6e41b8ff5d0"
SOURCE = {
    "Cargo.toml": "8ed0a759e6893ba65b4159bbcd875e6ffec2244b",
    "Cargo.lock": "9a9cceb04b0633319bfe5444d6f3939833d959fe",
    ".cargo/config.toml": "61ccb311e2a6998a2f7066c8995ccbcd60494080",
    ".github/workflows/ci.yml": "3a63aa8678af5f75ec7c8f5bbc77d85ae1e763b0",
}
ADDED = {
    ".github/workflows/research-eg52-bin-doc-opt-pair-v2.yml",
    ".github/research/eg52-bin-doc-opt-pair-v2.py",
}
TOOL = {"cargo": "cargo 1.100.1 (3acc79c0c 2026-11-05)",
        "rustc": "rustc 1.100.1 (20ddd0171 2026-11-25)",
        "rustdoc": "rustdoc 1.100.1 (20ddd0171 2026-11-25)"}
BIN_NAMES = ("oxide_batch", "oxide_batch_xtask", "retained_evidence_policy")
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
    bins = []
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
        elif re.fullmatch(r"[a-z0-9_]+-[0-9a-f]{16}", leaf) and str(exe).startswith(str(repo / "target")):
            # Cargo -vv prints executable commands rather than "Running unittests".
            bins.append(leaf.rsplit("-", 1)[0])
    need(bool(compiler), "no-direct-compiler-proof")
    if lane == "bins":
        need(tuple(bins) == BIN_NAMES and not docs, "binary-target-proof")
    else:
        need(tuple(name for name, _ in docs) == DOC_NAMES, "rustdoc-target-proof")
    return compiler, tuple(docs)

def list_targets(stderr, lane):
    if lane == "bins":
        names = tuple(re.findall(r"^\s*Running unittests .*?\([^\n]*?/([a-z0-9_]+)-[0-9a-f]{16}\)$",
                                 stderr, re.M))
    else:
        names = tuple(re.findall(r"^\s*Doc-tests ([a-z0-9_]+)$", stderr, re.M))
    need(names == (BIN_NAMES if lane == "bins" else DOC_NAMES), "list-target-proof")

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
         and os.environ.get("GITHUB_REF") == "refs/heads/exp/eg52-bin-doc-opt-pair-v2"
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
    emit("preflight", source=BASE, head=head, toolchain="1.100.1", arm="aarch64", scope="bin-doc-only")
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
                lanes = {}
                for lane, expected in (("bins",(1,404,13)),("doc",(17,1,0,0,0,0,6))):
                    argv = [toolbin/"cargo","test","--workspace","--all-features","--locked","--offline"]
                    args = argv + ["-vv","--"+lane]
                    stdout, stderr, wall, cpus = run(args, repo, env, logs, label+"-"+lane, deadline)
                    passed, native_sec = native_summary(stdout, expected)
                    compiled = compiled_seconds(stderr)
                    emit("native_lane_provisional", arm=label, lane=lane, tests=passed, wall_s=wall,
                         cpu_s=cpus, compile_s=compiled, native_test_s=native_sec,
                         compiler_proof="pending")
                    flags, docs = compiler_receipt(stderr,repo,cargo,lane,toolbin,env["PATH"])
                    # Emit only fixed receipt fields; no raw compiler or test output.
                    emit("timed_lane", arm=label, lane=lane, tests=passed, wall_s=wall,
                         cpu_s=cpus, compile_s=compiled, native_test_s=native_sec)
                    lanes[lane] = (argv, expected, passed, wall, flags, docs)
                receipts = {}
                for lane,(argv, expected, passed, wall, flags, docs) in lanes.items():
                    stdout, stderr,_,_ = run(argv+["--"+lane,"--","--list"],repo,env,logs,
                                             label+"-"+lane+"-list",deadline)
                    inv,groups = list_inventory(stdout,lane,expected)
                    list_targets(stderr,lane)
                    emit("inventory", arm=label,lane=lane,names_sha256=inv,total=passed,
                         group_sizes=groups)
                    receipts[lane] = (wall,inv,groups,flags,docs)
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
            a = sum(v[0] for v in improvements.values())
            b = sum(v[1] for v in improvements.values())
            delta = a-b
            pct = 100*delta/a
            emit("pair_result", baseline_wall_s=round(a,3), candidate_wall_s=round(b,3),
                 saved_s=round(delta,3), saved_pct=round(pct,3), passes_material_screen=delta>=30 and pct>=10,
                 verdict="research-only; no adoption", sample_pairs=1)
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
