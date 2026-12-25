"""Bind quality evidence to the tested PR or merge-group revision.

CI prints the base and proposed head in the quality summary. Before using a
PR result, rerun the printed command from the same repository with gh logged
in. A later push to either branch invalidates that result. This is a read-only
check, and does not replace review or GitHub's merge queue.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess


def _target_tip(branch):
    """Read the public base ref without credentials when the event records an older merge base."""
    ref = f"refs/heads/{branch}"
    result = subprocess.check_output(
        ["git", "ls-remote", "--exit-code", "--refs", "origin", ref], text=True, timeout=45
    )
    (row,) = result.splitlines()
    oid, name = row.split("\t")
    if name != ref:
        raise ValueError("unexpected target ref")
    return oid


def check_revision(event, payload, checkout, base, parents):
    """Reject a head-only checkout, the wrong parents or the wrong queue ref."""
    if event == "pull_request":
        pr = payload["pull_request"]
        head = pr["head"]["sha"]
        if parents != [base, head]:
            raise ValueError("checkout does not combine the tested base and the event's PR head")
        # In run 51748126898 the PR recorded 7e937aec, but GitHub merged
        # the same head into 774ee019. Require a live match in that case.
        recorded = pr["base"]["sha"]
        if base != recorded:
            branch = pr["base"]["ref"]
            if _target_tip(branch) != base:
                raise ValueError(f"tested base {base} matches neither the event {recorded} nor {branch}")
        return f"python tools/merge_inputs.py --pr {int(pr['number'])} {base} {head}"
    if event == "merge_group":
        group = payload["merge_group"]
        # A group can stack many commits beyond the fetch depth. Its base
        # need not be the first parent of its last commit.
        if checkout != group["head_sha"] or base != group["base_sha"]:
            raise ValueError("checkout or baseline differs from the merge group")
        return None
    raise ValueError(f"unexpected merge event {event}")


def check_live(number, base, head):
    """Read both current OIDs together, including on a contributor's fork."""
    # baseRefOid can remain pinned to the old merge base after main advances.
    # Resolve both actual refs in one query. Deleted branches are stale too.
    query = """
        query($owner:String!, $name:String!, $number:Int!) {
          repository(owner:$owner, name:$name) {
            pullRequest(number:$number) {
              state
              baseRef { target { oid } }
              headRef { target { oid } }
            }
          }
        }
    """
    result = subprocess.check_output(
        [
            "gh",
            "api",
            "graphql",
            "-f",
            "query=" + query,
            "-F",
            "owner={owner}",
            "-F",
            "name={repo}",
            "-F",
            f"number={int(number)}",
        ],
        text=True,
        timeout=45,
    )
    pr = json.loads(result)["data"]["repository"]["pullRequest"]
    if (
        not pr
        or pr.get("state") != "OPEN"
        or any(pr.get(key) != {"target": {"oid": expected}} for key, expected in (("baseRef", base), ("headRef", head)))
    ):
        raise SystemExit("PR closed or merge inputs changed. Recheck the new proposal.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--pr", nargs=3, metavar=("NUMBER", "BASE", "HEAD"))
    mode.add_argument("--ci-base", help="tested base selected by the quality workflow")
    args = parser.parse_args()
    if args.pr:
        check_live(*args.pr)
        return
    payload = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_bytes())
    checkout, *parents = subprocess.check_output(["git", "show", "-s", "--format=%H %P", "HEAD"], text=True).split()
    if checkout != os.environ["GITHUB_SHA"]:
        raise SystemExit("quality checkout differs from the triggering SHA")
    command = check_revision(os.environ["GITHUB_EVENT_NAME"], payload, checkout, args.ci_base, parents)
    summary = f"Tested merge `{checkout}` against `{args.ci_base}`."
    if command:
        summary += f" Recheck before landing with `{command}`."
    print(summary)
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as stream:
        print(summary, file=stream)


if __name__ == "__main__":
    main()
