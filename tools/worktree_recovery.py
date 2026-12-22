"""Compare a prior worktree audit with disk and Git without touching either checkout.

Pass the JSON output of worktree_audit.py and the recovery bundle. The bundle
must contain each original ref at its recorded tip. The report never authorizes
deletion. Run from the same repository as the original audit.
"""

from __future__ import annotations

import argparse
import json
import os
import stat
import subprocess
import tempfile
from pathlib import Path


def git(*args: str, env: dict[str, str] | None = None) -> str:
    return subprocess.check_output(["git", "--no-optional-locks", *args], env=env).decode("utf-8")


def linked(path: Path) -> bool:
    info = path.lstat()
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def inspect_tree(path: Path, head: str) -> dict:
    if not path.is_absolute() or ".." in path.parts or path.parent == path:
        raise ValueError("expected an absolute checkout path below a parent directory")
    for ancestor in [*reversed(path.parents), path]:
        if not os.path.lexists(ancestor):
            return {"state": "absent"}
        if linked(ancestor):
            return {"state": "link", "link": str(ancestor)}
    if not path.is_dir() or os.path.lexists(path / ".git"):
        return {"state": "occupied"}
    pending = [path]
    while pending:
        for entry in pending.pop().iterdir():
            if linked(entry):
                return {"state": "link", "link": str(entry)}
            if entry.name.casefold() == ".git":
                return {"state": "nested repository"}
            if entry.is_dir():
                pending.append(entry)
            elif not entry.is_file():
                return {"state": "special file"}

    # Compare surviving files with the old tree even after Git drops its index.
    # Missing files are expected during a partial removal. Use a private index.
    with tempfile.TemporaryDirectory() as scratch:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(scratch) / "index"))
        options = ("--work-tree", str(path), "-c", "core.fsmonitor=false", "-c", "core.sparseCheckout=false")
        git(*options, "read-tree", head, env=env)

        def paths(*args: str) -> list[str]:
            raw = git(*options, *args, "-z", env=env)
            return list(filter(None, raw.split("\0")))

        return {
            "state": "residual",
            "changed": paths("diff", "--no-ext-diff", "--no-textconv", "--name-only", "--diff-filter=d", head),
            "missing_count": len(paths("diff", "--name-only", "--diff-filter=D", head)),
            "ignored": paths("ls-files", "--others", "--directory", "--ignored", "--exclude-standard"),
            "unknown": paths("ls-files", "--others", "--directory", "--exclude-standard"),
        }


def reconcile(records: list[dict], bundle: Path) -> list[dict]:
    archive = str(bundle.resolve(strict=True))
    git("bundle", "verify", archive)
    heads = set(git("bundle", "list-heads", archive).splitlines())
    refs = set(git("for-each-ref", "--format=%(objectname) %(refname)", "refs/heads").splitlines())
    registered = {
        os.path.normcase(row[9:])
        for row in git("worktree", "list", "--porcelain", "-z").split("\0")
        if row.startswith("worktree ")
    }
    result = []
    for record in records:
        ref = "refs/heads/" + record["pr"]["headRefName"]
        for checkout in record["worktrees"]:
            head = checkout["head"]
            expected = f"{head} {ref}"
            if expected not in heads:
                raise ValueError(f"missing exact recovery ref for {ref}")
            reused = any(line.endswith(" " + ref) and line != expected for line in refs)
            path = Path(checkout["path"])
            detail = {"state": "registered"} if os.path.normcase(path) in registered else inspect_tree(path, head)
            result.append(
                {
                    "path": str(path),
                    "recovery_ref": expected,
                    "branch_reused": reused,
                    "separate_approval_required": True,
                    **detail,
                }
            )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("bundle", type=Path)
    options = parser.parse_args()
    print(json.dumps(reconcile(json.loads(options.snapshot.read_text(encoding="utf-8-sig")), options.bundle), indent=2))
