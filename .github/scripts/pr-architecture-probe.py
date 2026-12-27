"""Narrow, fail-closed eligibility for detached CLI architecture probes.

This script must run from the trusted base; PR metadata is only a prefilter.
It never executes candidate source. A positive route requires immutable native
merge composition to differ from its base only in regular approved doc paths.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

HEX = re.compile(r"[0-9a-f]{40}\Z")
STEM = r"[0-9]{4}-[a-z0-9]+(?:-[a-z0-9]+)*"
PROBE = re.compile(r"docs/architecture/spikes/" + STEM + r"\.rs\Z")
DOC = re.compile(
    r"docs/architecture/(?:spikes|decisions)/(?:README|" + STEM + r")\.md\Z"
)
MARKER = b"<!-- ci-architecture-probe: oxide-batch-cli-integration-test -->"


def inventory(records: bytes, count: int) -> dict[str, str]:
    lines = records.decode("ascii").splitlines()
    if not 0 < count <= 300 or len(lines) != count:
        raise ValueError("missing/incomplete paths")
    result = {}
    for line in lines:
        fields = line.split("\t")
        if len(fields) != 3:
            raise ValueError("invalid file record")
        status, path, previous = fields
        if status not in {"added", "modified"} or previous or path in result:
            raise ValueError("unsupported or duplicate change")
        if not DOC.fullmatch(path) and not PROBE.fullmatch(path):
            raise ValueError("out-of-scope path")
        result[path] = status
    return result


def candidate(records: dict[str, str]) -> tuple[str, str]:
    probes = [path for path in records if PROBE.fullmatch(path)]
    if len(probes) != 1:
        raise ValueError("exactly one probe required")
    probe = probes[0]
    doc = probe[:-3] + ".md"
    if records[probe] != "added" or records.get(doc) != "added":
        raise ValueError("both probe and description must be new")
    return probe, doc


def git(repo: Path, *args: str) -> bytes:
    # Resolve the runner's Git before changing cwd; relative PATH entries
    # must keep their original meaning instead of searching the checkout.
    executable = shutil.which("git")
    if executable is None:
        raise FileNotFoundError("Git executable is unavailable")
    if not repo.is_dir():
        raise NotADirectoryError("trusted repository directory is unavailable")
    return subprocess.check_output(
        ["git", *args],
        executable=str(Path(executable).absolute()),
        cwd=repo,
        stderr=subprocess.DEVNULL,
        timeout=30,
    )


def commit(repo: Path, value: str) -> bytes:
    if (
        not HEX.fullmatch(value)
        or git(repo, "cat-file", "-t", value).strip() != b"commit"
    ):
        raise ValueError("missing exact commit")
    if (
        git(repo, "rev-parse", "--verify", "--end-of-options", value)
        .decode("ascii")
        .strip()
        != value
    ):
        raise ValueError("commit identity mismatch")
    return git(repo, "cat-file", "-p", value)


def parse_native_change(item: bytes, path_raw: bytes) -> tuple[str, tuple[str, str]]:
    match = re.fullmatch(
        rb":([0-7]{6}) ([0-7]{6}) ([0-9a-f]{40}) ([0-9a-f]{40}) ([AM])", item
    )
    if match is None:
        raise ValueError("unsupported native diff")
    old_mode, new_mode, old_blob, blob, status = match.groups()
    path = path_raw.decode("ascii")
    if new_mode != b"100644" or blob == b"0" * 40:
        raise ValueError("nonregular native path")
    if status == b"A":
        if old_mode != b"000000" or old_blob != b"0" * 40:
            raise ValueError("invalid addition")
        name = "added"
    else:
        if old_mode != b"100644" or old_blob == b"0" * 40:
            raise ValueError("invalid modification")
        name = "modified"
    return path, (name, blob.decode("ascii"))


def merge_inventory(
    repo: Path, base_tree: str, merge_tree: str
) -> dict[str, tuple[str, str]]:
    # Compare the immutable tree objects from verified commit headers, not
    # revision expressions supplied by the caller. Require actual tree type.
    for tree in (base_tree, merge_tree):
        if (
            not HEX.fullmatch(tree)
            or git(repo, "cat-file", "-t", tree).strip() != b"tree"
        ):
            raise ValueError("missing exact tree")
    data = git(
        repo,
        "diff-tree",
        "--no-commit-id",
        "-r",
        "--raw",
        "--no-renames",
        "--no-ext-diff",
        "--abbrev=40",
        "-z",
        "--end-of-options",
        base_tree,
        merge_tree,
    )
    parts = data.split(b"\0")
    if parts[-1] or (len(parts) - 1) % 2:
        raise ValueError("incomplete native comparison")
    result = {}
    for item, path_raw in zip(parts[:-1:2], parts[1:-1:2], strict=True):
        path, change = parse_native_change(item, path_raw)
        if path in result:
            raise ValueError("duplicate native path")
        result[path] = change
    return result


def merge_tree_header(headers: list[bytes]) -> str:
    # Read the immutable commit's tree directly; no constructed revision argument.
    trees = [line[5:].decode("ascii") for line in headers if line.startswith(b"tree ")]
    if len(trees) != 1 or not HEX.fullmatch(trees[0]):
        raise ValueError("invalid or ambiguous commit tree")
    return trees[0]


def regular_head_blob(repo: Path, head: str, path: str) -> str:
    # Pass the validated commit and literal path separately rather than a
    # constructed revision expression. Require one complete regular-blob row.
    if not HEX.fullmatch(head) or not (PROBE.fullmatch(path) or DOC.fullmatch(path)):
        raise ValueError("invalid head tree lookup")
    entry = git(repo, "ls-tree", "--full-tree", "-z", head, "--", path)
    match = re.fullmatch(
        rb"100644 blob ([0-9a-f]{40})\t" + re.escape(path.encode("ascii")) + b"\0",
        entry,
    )
    if match is None:
        raise ValueError("head path is not an exact regular blob")
    return match.group(1).decode("ascii")


def qualify(
    repo: Path, records: dict[str, str], base: str, head: str, merge: str
) -> dict[str, str]:
    probe, doc = candidate(records)
    if len({base, head, merge}) != 3:
        raise ValueError("distinct commit identities required")
    base_headers = commit(repo, base).split(b"\n\n", 1)[0].splitlines()
    base_tree = merge_tree_header(base_headers)
    commit(repo, head)
    if git(repo, "rev-parse", "HEAD").decode("ascii").strip() != base:
        raise ValueError("trusted checkout must be exact base")
    headers = commit(repo, merge).split(b"\n\n", 1)[0].splitlines()
    tree = merge_tree_header(headers)
    parents = [
        line[7:].decode("ascii") for line in headers if line.startswith(b"parent ")
    ]
    if parents != [base, head]:
        raise ValueError("native merge parent mismatch")
    observed = merge_inventory(repo, base_tree, tree)
    if {path: status for path, (status, _) in observed.items()} != records:
        raise ValueError("native merge differs from declared file inventory")
    for path in (probe, doc):
        head_blob = regular_head_blob(repo, head, path)
        if head_blob != observed[path][1]:
            raise ValueError("probe/description merge composition drift")
    for path, max_bytes in ((probe, 256 * 1024), (doc, 1024 * 1024)):
        size = int(git(repo, "cat-file", "-s", observed[path][1]).strip())
        if not 0 < size <= max_bytes:
            raise ValueError("probe or description exceeds bounded contract")
    description = git(repo, "cat-file", "blob", observed[doc][1])
    if description.splitlines().count(MARKER) != 1 or description.count(MARKER) != 1:
        raise ValueError("missing or ambiguous compile-target declaration")
    return {"path": probe, "blob": observed[probe][1], "tree": tree}


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--repo-root", type=Path, required=True)
    p.add_argument("--count", type=int, required=True)
    p.add_argument("--event", required=True)
    p.add_argument("--base-ref", required=True)
    p.add_argument("--repo", required=True)
    p.add_argument("--head-repo", required=True)
    p.add_argument("--base", required=True)
    p.add_argument("--head", required=True)
    p.add_argument("--merge", required=True)
    p.add_argument("--preflight", action="store_true")
    a = p.parse_args()
    try:
        if a.event != "pull_request" or a.base_ref != "main":
            raise ValueError("unsupported event or base ref")
        if not a.repo or a.head_repo != a.repo:
            raise ValueError("unsupported repository")
        if not all(HEX.fullmatch(value) for value in (a.base, a.head, a.merge)):
            raise ValueError("invalid commit identity")
        records = inventory(sys.stdin.buffer.read(), a.count)
        probe, _ = candidate(records)
        result = (
            {"path": probe}
            if a.preflight
            else qualify(a.repo_root, records, a.base, a.head, a.merge)
        )
        print(json.dumps(result, separators=(",", ":"), sort_keys=True))
    except (ValueError, OSError, subprocess.SubprocessError):
        # An inaccessible or ambiguous special class must never skip the normal product DAG.
        print("null")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
