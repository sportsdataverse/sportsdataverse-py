"""Preview cleanup of explicit merged PRs. Never change refs or remove files."""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path
from typing import Any


def git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "--no-optional-locks", *args], cwd=root, check=True, capture_output=True, encoding="utf-8"
    ).stdout.rstrip("\n")


def worktrees(root: Path) -> list[dict[str, str]]:
    """Parse NUL records so spaces, non-ASCII paths and locked trees survive."""
    records = git(root, "worktree", "list", "--porcelain", "-z").split("\0\0")
    return [
        {k: value for k, _, value in (field.partition(" ") for field in record.split("\0"))}
        for record in records
        if record
    ]


def inspect_tree(path: Path) -> dict[str, Any]:
    if not path.is_dir():
        return {"missing": True}
    if Path(git(path, "rev-parse", "--show-toplevel")).resolve() != path.resolve():
        return {"mismatched_root": True}
    lines = git(path, "status", "--porcelain", "-z", "--ignored=matching", "--untracked-files=normal")
    entries = [line for line in lines.split("\0") if line]
    return {
        "dirty": any(not line.startswith("!! ") for line in entries),
        "ignored": [line[3:] for line in entries if line.startswith("!! ")],
        "linked_venv": (path / ".venv").is_symlink() or (path / ".venv").resolve() != path.resolve() / ".venv",
    }


def preview(root: Path, pr: dict[str, Any], base: str = "origin/main") -> dict[str, Any]:
    """Conservatively compare PR tips and merge trees, including squash merges."""
    result: dict[str, Any] = {"pr": pr["number"], "branch": pr["headRefName"]}
    if pr["isCrossRepository"] or not pr["mergedAt"] or not pr["mergeCommit"]:
        return dict(result, blocked="requires a merged PR from this repository")
    ref = "refs/heads/" + pr["headRefName"]
    git(root, "check-ref-format", ref)
    head, merged = pr["headRefOid"], pr["mergeCommit"]["oid"]
    local = git(root, "for-each-ref", "--format=%(objectname) %(refname)", ref)
    local_sha = next((row.split()[0] for row in local.splitlines() if row.endswith(" " + ref)), None)
    remote = git(root, "ls-remote", "--heads", "origin", ref)
    remote_sha = remote.split()[0] if remote else None
    result.update(local=local_sha, remote=remote_sha, head=head)
    if any(tip and tip != head for tip in (local_sha, remote_sha)):
        return dict(result, blocked="branch advanced or diverged")
    if git(root, "merge-base", merged, base) != merged:
        return dict(result, blocked=f"merge commit absent from {base}")
    if git(root, "merge-tree", "--write-tree", merged + "^1", head) != git(root, "rev-parse", merged + "^{tree}"):
        return dict(result, blocked="merge tree differs")
    trees = []
    for record in worktrees(root):
        if record.get("branch") == ref or ("detached" in record and record.get("HEAD") == head):
            path = Path(record["worktree"])
            trees.append(
                {
                    "path": str(path),
                    "locked": "locked" in record,
                    "detached": "detached" in record,
                    **inspect_tree(path),
                }
            )
    hazards = ("locked", "dirty", "missing", "mismatched_root", "linked_venv", "ignored", "detached")
    if any(tree.get(flag) for tree in trees for flag in hazards):
        return dict(result, trees=trees, blocked="history matches but checkout needs manual review")
    return dict(result, trees=trees, status="verified history, inspect listed files and trees manually")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prs", type=int, nargs="+")
    args = parser.parse_args()
    fields = "number,headRefName,headRefOid,mergedAt,mergeCommit,isCrossRepository"
    for number in args.prs:
        try:
            data = subprocess.run(
                ["gh", "pr", "view", str(number), "--json", fields],
                check=True,
                capture_output=True,
                encoding="utf-8",
            )
            report = preview(Path.cwd(), json.loads(data.stdout))
        except (OSError, subprocess.CalledProcessError) as exc:
            report = {"pr": number, "blocked": str(exc)}
        print(json.dumps(report))


if __name__ == "__main__":
    main()
