"""The required PR jobs for a reviewed checkout, independent of the merge queue."""

from __future__ import annotations

from fnmatch import fnmatchcase
from pathlib import Path
from typing import TYPE_CHECKING

import yaml

if TYPE_CHECKING or __package__:
    from .hooks.run_provider_regressions import NCAA, selected_tests
else:  # python tools/merge_inputs.py
    from hooks.run_provider_regressions import NCAA, selected_tests


WORKFLOWS = Path(__file__).resolve().parents[1] / ".github" / "workflows"
QUALITY = ("quality", "ruff + mypy")
REQUIRED = {
    QUALITY,
    ("tests", "import on the 3.10 floor"),
    ("codegen", "codegen tests"),
    ("codegen", "codegen --check"),
    ("codegen", "release-manifest audit (informational)"),
}
BY_PATH = {
    "docs-index": ("build",),
    "data-diff": ("parser data diff (base vs head)",),
    "conda-build": ("conda build (py3.13.2)",),
    "wheel-check": ("installed (ubuntu-latest)", "installed (windows-latest)"),
}


def _matches(path: str, pattern: str) -> bool:
    """Positive path filters used by this repo. A single star cannot span directories."""
    if pattern.endswith("/**"):
        return path.startswith(pattern[:-2])
    parts = path.split("/")
    patterns = pattern.split("/")
    return len(parts) == len(patterns) and all(fnmatchcase(p, rule) for p, rule in zip(parts, patterns))


def required_jobs(paths: list[str]) -> set[tuple[str, str]]:
    """Determine applicability independently of which checks GitHub has started."""
    if not paths:
        raise ValueError("Missing PR file list")
    required = REQUIRED.copy()
    for filename, jobs in BY_PATH.items():
        workflow = yaml.load((WORKFLOWS / f"{filename}.yml").read_bytes(), Loader=yaml.BaseLoader)
        filters = workflow["on"]["pull_request"]["paths"]
        if not filters or any(p.startswith("!") or "**" in p.removesuffix("/**") for p in filters):
            raise ValueError(f"Review the path filters in {filename}.yml")
        if any(_matches(path, pattern) for pattern in filters for path in paths):
            required.update((workflow["name"], job) for job in jobs)
    if NCAA[0] in selected_tests(paths):
        required.add(("quality", "NCAA storage regressions on Windows"))
    return required


def checked_jobs(pr: dict, head: str, paths: list[str]) -> dict[tuple[str, str], int]:
    """Require complete success for applicable jobs on this commit and return their job IDs."""
    (commit,) = pr["commits"]["nodes"]
    commit = commit["commit"]
    if commit["oid"] != head:
        raise ValueError("Checks belong to a different commit")
    contexts = (commit.get("statusCheckRollup") or {}).get("contexts")
    if not contexts or contexts["pageInfo"]["hasNextPage"] is not False:
        raise ValueError("Missing or incomplete check rollup")

    required = required_jobs(paths)
    passed = {}
    errors = []
    for row in contexts["nodes"]:
        if "context" in row:
            if row["state"] != "SUCCESS":
                errors.append(f"{row['context']} is {row['state']}")
            continue
        run = (row.get("checkSuite") or {}).get("workflowRun") or {}
        key = ((run.get("workflow") or {}).get("name"), row["name"])
        status = row["conclusion"] if row["status"] == "COMPLETED" else row["status"]
        if key in required:
            if run.get("event") != "pull_request" or key in passed:
                errors.append(f"Ambiguous evidence for {row['name']}")
            elif status == "SUCCESS":
                passed[key] = row["databaseId"]
            else:
                errors.append(f"{row['name']} is {status}")
        elif status not in {"SUCCESS", "NEUTRAL", "SKIPPED"}:
            errors.append(f"{row['name']} is {status}")
    missing = sorted(name for workflow, name in required - passed.keys())
    if missing:
        errors.append("No passing evidence for " + ", ".join(missing))
    if errors:
        raise ValueError(". ".join(errors))
    if any(type(job) is not int or job <= 0 for job in passed.values()):
        raise ValueError("Missing check identity")
    if len(set(passed.values())) != len(passed):
        raise ValueError("Duplicate check identity")
    return passed
