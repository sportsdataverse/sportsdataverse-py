"""Read-only PR audit. No branch, checkout or ignored file is removed.

Save stdout before cleanup. After Git finishes, run
python tools/worktree_recovery.py snapshot.json recovery.bundle
to reconcile recorded tips, registrations and leftover files independently.
Neither report authorizes deletion.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
from pathlib import Path


def output(*args):
    return subprocess.check_output(args, encoding="utf-8").rstrip("\n")


def blockers(pr, local, remote, ancestor, consumers, dirty, ignored):
    reasons = []
    if pr["state"] != "MERGED" or pr["isCrossRepository"]:
        reasons.append("not a merged branch of this repository")
    if not local and not remote:
        reasons.append("no refs remain")
    if any(sha and sha != pr["headRefOid"] for sha in [local, remote]):
        reasons.append("branch name reused or moved")
    if not ancestor:
        reasons.append("head is outside main ancestry")
    if consumers:
        reasons.append("open PR depends on this name")
    if dirty or ignored:
        reasons.append("review tracked, untracked or ignored files")
    return reasons


def origin_repo():
    remote = output("git", "remote", "get-url", "origin")
    match = re.fullmatch(
        r"(?:https://github\.com/|git@github\.com:|ssh://git@github\.com/)([\w.-]+/[\w.-]+?)(?:\.git)?/?", remote
    )
    if not match:
        raise ValueError("Expected a GitHub origin")
    return match.group(1)


def report(number, main):
    repo = origin_repo()
    pr = json.loads(
        output(
            "gh",
            "pr",
            "view",
            "--repo",
            repo,
            str(number),
            "--json",
            "number,headRefName,headRefOid,state,isCrossRepository",
        )
    )
    name = pr["headRefName"]
    ref = f"refs/heads/{name}"
    local = output("git", "for-each-ref", "--format=%(refname) %(objectname)", ref)
    tip = next((line.split()[1] for line in local.splitlines() if line.split()[0] == ref), None)
    origin = output("git", "ls-remote", "--heads", "origin", ref)
    remote = origin.split()[0] if origin else None
    active = set()
    for role in ["--base", "--head"]:
        active.update(
            row["number"]
            for row in json.loads(
                output("gh", "pr", "list", "--repo", repo, role, name, "--state", "open", "--json", "number")
            )
        )
    paths = []
    for block in output("git", "worktree", "list", "--porcelain", "-z").split("\0\0"):
        fields = block.split("\0")
        if "branch " + ref in fields:
            path = fields[0].removeprefix("worktree ")
            missing = not Path(path).is_dir()
            state = (
                ""
                if missing
                else output("git", "--no-optional-locks", "-C", path, "status", "--porcelain=v1", "--ignored", "-z")
            )
            paths.append(
                dict(
                    path=path,
                    head=next(x[5:] for x in fields if x.startswith("HEAD ")),
                    dirty=sum(bool(x) and not x.startswith("!! ") for x in state.split("\0")),
                    ignored=sum(x.startswith("!! ") for x in state.split("\0")),
                    missing=missing,
                    locked=any(x.startswith(("locked", "prunable")) for x in fields),
                )
            )
    ancestor = (
        subprocess.run(["git", "merge-base", "--is-ancestor", pr["headRefOid"], main], capture_output=True).returncode
        == 0
    )
    reasons = blockers(
        pr, tip, remote, ancestor, active, any(p["dirty"] for p in paths), any(p["ignored"] for p in paths)
    )
    if any(p["missing"] for p in paths):
        reasons.append("registered path missing")
    if any(p["locked"] for p in paths):
        reasons.append("locked or prunable checkout")
    return dict(
        pr=pr,
        local=tip,
        remote=remote,
        main=main,
        ancestor=ancestor,
        open_dependents=sorted(active),
        worktrees=paths,
        blockers=reasons,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("numbers", type=int, nargs="+")
    args = parser.parse_args()
    main = output("git", "ls-remote", "origin", "refs/heads/main").split()[0]
    if main != output("git", "rev-parse", "origin/main"):
        parser.error("origin/main is stale. Refresh before auditing.")
    print(json.dumps([report(n, main) for n in args.numbers], indent=2))
