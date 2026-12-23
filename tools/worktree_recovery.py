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
    refs = {
        ref: tip
        for tip, ref in (
            line.split(" ", 1)
            for line in git("for-each-ref", "--format=%(objectname) %(refname)", "refs/heads").splitlines()
        )
    }
    registered = {}
    for block in git("worktree", "list", "--porcelain", "-z").strip("\0").split("\0\0"):
        fields = dict(field.partition(" ")[::2] for field in block.split("\0"))
        registered[os.path.normcase(fields["worktree"])] = fields
    result = []
    for record in records:
        ref = "refs/heads/" + record["pr"]["headRefName"]
        # A branch without a checkout still needs an exact recovery tip.
        if not record["worktrees"] and record.get("local") is None:
            result.append(
                {
                    "state": "no recorded local tip",
                    "branch": ref,
                    "current_tip": refs.get(ref),
                    "recovery_ref": None,
                    "separate_approval_required": True,
                }
            )
            continue
        checkouts = record["worktrees"] or [{"head": record["local"], "path": None}]
        for checkout in checkouts:
            head = checkout["head"]
            expected = f"{head} {ref}"
            if expected not in heads or record.get("local", head) != head:
                raise ValueError(f"missing exact recovery ref for {ref}")
            path = checkout["path"]
            live = (
                registered.get(os.path.normcase(path))
                if path
                else next((fields for fields in registered.values() if fields.get("branch") == ref), None)
            )
            if live:
                detail = {"state": "registered" if Path(live["worktree"]).exists() else "registered missing"}
            elif path is None:
                detail = {"state": "no prior checkout"}
            else:
                detail = inspect_tree(Path(path), head)
            result.append(
                {
                    "path": path,
                    "recovery_ref": expected,
                    "bundle": archive,
                    "recorded_tip": head,
                    "current_tip": refs.get(ref),
                    "branch_reused": ref in refs and refs[ref] != head,
                    "registered": live is not None,
                    "registered_path": live.get("worktree") if live else None,
                    "registered_tip": live.get("HEAD") if live else None,
                    "registered_ref": live.get("branch") if live else None,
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
