"""Bind quality evidence to the tested PR or merge-group revision.

CI prints the base and proposed head in the quality summary. Before using a
PR result, run the verifier from a trusted checkout of the default branch
with gh logged in. Never run the proposed checkout with reviewer credentials.
Fetch the base and PR head first. A push to either branch invalidates the result.
The verifier exits unsuccessfully for pending, failed or unobserved required checks.
This read-only check supplements review and the merge queue.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
from typing import TYPE_CHECKING


JobKey = tuple[str, str]


def _check_oid(oid: str) -> None:
    if not isinstance(oid, str) or not re.fullmatch("[0-9a-f]{40}", oid):
        raise ValueError("Use full commit IDs from the quality summary")


def _target_tip(branch: str) -> str:
    """Read the public base ref without credentials when the event records an older merge base."""
    ref = f"refs/heads/{branch}"
    result = subprocess.check_output(
        ["git", "ls-remote", "--exit-code", "--refs", "origin", ref], text=True, timeout=45
    )
    (row,) = result.splitlines()
    oid, name = row.split("\t")
    if name != ref:
        raise ValueError("unexpected target ref")
    _check_oid(oid)
    return oid


def check_revision(event: str, payload: dict, checkout: str, base: str, parents: list[str]) -> str | None:
    """Reject a head-only checkout, the wrong parents or the wrong queue ref."""
    _check_oid(checkout)
    _check_oid(base)
    if event == "pull_request":
        pr = payload["pull_request"]
        head = pr["head"]["sha"]
        _check_oid(head)
        if type(pr["number"]) is not int or pr["number"] <= 0:
            raise ValueError("Expected a positive PR number")
        if parents != [base, head]:
            raise ValueError("checkout does not combine the tested base and the event's PR head")
        # In run 51748126898 the PR recorded 7e937aec, but GitHub merged
        # the same head into 774ee019. Require a live match in that case.
        branch = pr["base"]["ref"]
        recorded = pr["base"]["sha"]
        if base != recorded:
            if _target_tip(branch) != base:
                raise ValueError(f"tested base {base} matches neither the event {recorded} nor {branch}")
        return shlex.join(["python", "tools/merge_inputs.py", "--pr", str(int(pr["number"])), branch, base, head])
    if event == "merge_group":
        group = payload["merge_group"]
        # A group can stack many commits beyond the fetch depth. Its base
        # need not be the first parent of its last commit.
        if checkout != group["head_sha"] or base != group["base_sha"]:
            raise ValueError("checkout or baseline differs from the merge group")
        return None
    raise ValueError(f"unexpected merge event {event}")


def check_live(number: int | str, branch: str, base: str, head: str) -> dict:
    """Read both current OIDs together, including on a contributor's fork."""
    # baseRefOid can remain pinned to the old merge base after main advances.
    # Resolve both actual refs in one query. Deleted branches are stale too.
    query = """
    query($owner:String!, $name:String!, $number:Int!) {
      repository(owner:$owner, name:$name) {
        pullRequest(number:$number) {
          state isDraft baseRefName
          baseRef { target { oid } }
          headRef { target { oid } }
          commits(last:1) { nodes { commit {
            oid
            statusCheckRollup {
              contexts(first:100) {
                pageInfo { hasNextPage }
                nodes {
                  ... on CheckRun {
                    name databaseId status conclusion startedAt completedAt
                    checkSuite {
                      matchingPullRequests(first:2) { nodes { number baseRefName } }
                      workflowRun { event workflow { name } }
                    }
                  }
                  ... on StatusContext { context state }
                }
              }
            }
          } } }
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
    response = json.loads(result)
    if response.get("errors"):
        raise ValueError("GitHub returned incomplete pull request evidence")
    pr = response["data"]["repository"]["pullRequest"]
    if (
        not pr
        or pr.get("state") != "OPEN"
        or pr.get("isDraft")
        or pr.get("baseRefName") != branch
        or any(pr.get(key) != {"target": {"oid": expected}} for key, expected in (("baseRef", base), ("headRef", head)))
    ):
        raise SystemExit("PR closed, draft or merge inputs changed. Recheck the new proposal.")

    # A rollup belongs to the commit. Two PRs can share that commit.
    expected = [{"number": int(number), "baseRefName": branch}]
    rows = _contexts(pr)
    scoped = []
    for row in rows:
        suite = row.get("checkSuite") or {}
        if (suite.get("workflowRun") or {}).get("event") == "pull_request":
            if suite["matchingPullRequests"]["nodes"] != expected:
                # Other or ambiguous suites cannot supply evidence. Required
                # jobs must still be present in the remaining PR-specific set.
                continue
        scoped.append(row)
    rows[:] = scoped
    return pr


def _contexts(pr: dict) -> list[dict]:
    (node,) = pr["commits"]["nodes"]
    rollup = node["commit"]["statusCheckRollup"]
    if not rollup or rollup["contexts"]["pageInfo"]["hasNextPage"] is not False:
        raise ValueError("Missing or incomplete check rollup")
    rows = rollup["contexts"]["nodes"]
    if not isinstance(rows, list) or any(
        not isinstance(row, dict) or ("name" in row) == ("context" in row) for row in rows
    ):
        raise ValueError("Expected a check run or status context")
    return rows


def _checkout_oid(log: str) -> str:
    """Read the first checkout before project steps or a second (base) checkout."""
    lines = iter(line.partition(" ")[2] for line in log.splitlines())
    first = next((line for line in lines if line.startswith("##[group]Run ")), None)
    if first == "##[group]Run actions/checkout@v5":
        for line in lines:
            if line.startswith("##[group]Run "):
                break
            if line.startswith("[command]") and line.endswith(" log -1 --format=%H"):
                oid = next(lines, "")
                if re.fullmatch("[0-9a-f]{40}", oid):
                    return oid
                break
    raise ValueError("Missing initial checkout evidence")


def _verify_checkouts(jobs: dict[JobKey, int], base: str, head: str, quality: JobKey, command: str) -> None:
    # GitHub's associated PR refs can change after a run. Resolve the immutable
    # checkout recorded by each runner independently of the PR's own output.
    verified = set()
    for key, job in jobs.items():
        log = subprocess.check_output(
            ["gh", "api", "--allow-escape-sequences", f"repos/{{owner}}/{{repo}}/actions/jobs/{job}/logs"], timeout=45
        ).decode("utf-8", errors="replace")
        oid = _checkout_oid(log)
        if oid not in verified:
            commit = json.loads(
                subprocess.check_output(["gh", "api", f"repos/{{owner}}/{{repo}}/git/commits/{oid}"], timeout=45)
            )
            if commit.get("sha", oid) != oid:
                raise ValueError("Checkout evidence identifies a different commit")
            if [p["sha"] for p in commit["parents"]] != [base, head]:
                raise ValueError(f"{key[1]} tested a different base or head")
            verified.add(oid)
        if key == quality and not any(line.partition(" ")[2].strip() == command for line in log.splitlines()):
            raise ValueError("Quality job did not verify these merge inputs")


def verify_pr(number: int | str, branch: str, base: str, head: str) -> None:
    """Check the whole PR, including missing jobs, and verify the base tested in CI."""
    if TYPE_CHECKING or __package__:
        from .pr_checks import QUALITY, checked_jobs
    else:
        from pr_checks import QUALITY, checked_jobs

    _check_oid(base)
    _check_oid(head)
    if not re.fullmatch("[1-9][0-9]*", str(number)):
        raise ValueError("Expected a positive PR number")
    paths = subprocess.check_output(
        ["git", "diff", "--no-renames", "--name-only", "-z", f"{base}...{head}"],
        text=True,
        encoding="utf-8",
        timeout=45,
    ).split("\0")
    paths = [path for path in paths if path]
    args = number, branch, base, head
    jobs = checked_jobs(check_live(*args), head, paths)
    command = shlex.join(["python", "tools/merge_inputs.py", "--pr", str(int(number)), branch, base, head])
    _verify_checkouts(jobs, base, head, QUALITY, command)
    if checked_jobs(check_live(*args), head, paths) != jobs:
        raise ValueError("Required jobs changed during verification. Recheck the new attempt.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--pr", nargs=4, metavar=("NUMBER", "TARGET", "BASE", "HEAD"))
    mode.add_argument("--ci-base", help="tested base selected by the quality workflow")
    args = parser.parse_args()
    if args.pr:
        try:
            verify_pr(*args.pr)
        except (KeyError, TypeError, ValueError, subprocess.SubprocessError) as exc:
            raise SystemExit(f"Merge blocked. {exc}") from exc
        print("Current PR checks passed on the reviewed base and head. Recheck after any change.")
        return
    payload = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_bytes())
    checkout, *parents = subprocess.check_output(["git", "show", "-s", "--format=%H %P", "HEAD"], text=True).split()
    if checkout != os.environ["GITHUB_SHA"]:
        raise SystemExit("quality checkout differs from the triggering SHA")
    command = check_revision(os.environ["GITHUB_EVENT_NAME"], payload, checkout, args.ci_base, parents)
    summary = f"Tested merge `{checkout}` against `{args.ci_base}`."
    if command:
        summary += (
            " Wait for all applicable checks, then verify both tips before landing. Use a trusted checkout of the "
            "default branch containing the verifier. Never run PR code with reviewer credentials."
            f"\n\n    {command}\n"
        )
    print(summary)
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as stream:
        print(summary, file=stream)


if __name__ == "__main__":
    main()
