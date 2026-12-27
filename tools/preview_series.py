"""Export independent PR patches onto a pinned base without changing any branches.

Run from the repository root with trusted local revisions, in the intended review order.
The result is an isolated source directory, not a merge commit or proof of passing CI.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import tempfile
from pathlib import Path


def export_series(root: Path, destination: Path, base: str, heads: list[str]) -> dict:
    """Apply exact patches to a private index. Fail before checkout on conflicts."""
    root = root.resolve()
    if destination.resolve().is_relative_to(root):
        raise ValueError("Choose a new destination outside the checkout")
    with tempfile.TemporaryDirectory() as tmp:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(tmp) / "index"))

        def git(*args: str, patch: bytes | None = None) -> bytes:
            return subprocess.run(
                ["git", *args], cwd=root, env=env, input=patch, stdout=subprocess.PIPE, check=True
            ).stdout

        def commit(ref: str) -> str:
            return git("rev-parse", "--verify", "--end-of-options", ref + "^{commit}").decode().strip()

        if git("rev-parse", "--show-prefix").strip():
            raise ValueError("Run from the repository root")
        tip = commit(base)
        revisions = [commit(ref) for ref in heads]
        if not revisions or len(set(revisions)) != len(revisions):
            raise ValueError("Supply one or more distinct heads")
        git("read-tree", tip)
        changes = []
        for head in revisions:
            parent = git("merge-base", "--all", tip, head).decode().splitlines()
            if len(parent) != 1 or parent[0] == head:
                raise ValueError(f"Expected one unmerged comparison with {head}")
            patch = git(
                "diff",
                "--binary",
                "--no-ext-diff",
                "--no-textconv",
                "--src-prefix=a/",
                "--dst-prefix=b/",
                parent[0],
                head,
                "--",
            )
            git("apply", "--cached", "--whitespace=error", "-", patch=patch)
            changes.append({"head": head, "merge_base": parent[0]})
        git("diff", "--cached", "--check", tip)
        paths = git("diff", "--cached", "--name-only", "--no-renames", "-z", tip, "--").decode().split("\0")[:-1]
        destination.mkdir(exist_ok=False)
        git("checkout-index", "--all", "--prefix=" + destination.resolve().as_posix() + "/")
        return {"base": tip, "patches": changes, "paths": paths}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="new directory outside the checkout")
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("heads", nargs="+")
    args = parser.parse_args()
    print(json.dumps(export_series(Path.cwd(), args.out, args.base, args.heads), indent=2))


if __name__ == "__main__":
    main()
