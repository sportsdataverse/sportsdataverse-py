"""Read the last seven days of CI evidence. No workflow result is modified.

Run with gh authenticated for Actions read access. Only the run metadata from
GitHub supplies the branch, event, attempt and revision. Never execute PR files.
"""

from __future__ import annotations

import argparse
from collections import Counter
import re
import io
import time
import tempfile
from pathlib import Path
import json
import subprocess
import zipfile
from functools import lru_cache
from datetime import datetime, timedelta, timezone

if __package__:
    from .main_checks import REQUIRED, history, jobs, timestamp
else:
    from main_checks import REQUIRED, history, jobs, timestamp


def fetch(path):
    return subprocess.check_output(
        ["gh", "api", "repos/{owner}/{repo}/actions/" + path], stderr=subprocess.PIPE, timeout=45
    )


class Audit:
    """Keep only completed attempt pages. Always refresh run and artifact listings."""

    def __init__(self, cache=None, request=fetch):
        self.cache = cache
        self.request = request
        self.errors = []
        self.cache_warnings = []

    def read(self, path):
        for attempt in range(3):
            try:
                return self.request(path)
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
                if isinstance(exc, subprocess.CalledProcessError) and any(
                    code in (exc.stderr or b"") for code in (b"HTTP 400", b"HTTP 401", b"HTTP 403", b"HTTP 404")
                ):
                    break
                if attempt < 2:
                    time.sleep(2**attempt)
        self.errors.append(path)
        return None

    @staticmethod
    def _parse_page(raw, run, page):
        response = json.loads(raw)
        rows = response["jobs"]
        total = response.get("total_count")
        if type(total) is not int or total < 0 or len(rows) != max(0, min(100, total - (page - 1) * 100)):
            raise ValueError("incomplete job page")
        if not isinstance(rows, list) or any(
            not isinstance(job, dict)
            or job.get("head_sha") != run["head_sha"]
            or job.get("run_id", run["id"]) != run["id"]
            or job.get("run_attempt", run["run_attempt"]) != run["run_attempt"]
            or (job.get("conclusion") == "success" and not job.get("completed_at"))
            or not isinstance(job.get("name"), str)
            or "conclusion" not in job
            for job in rows
        ):
            raise ValueError("invalid job page")
        for job in rows:
            for key in ("created_at", "started_at", "completed_at"):
                if job.get(key) is not None and timestamp(str(job[key])).tzinfo is None:
                    raise ValueError("missing timezone")
        return rows

    def _page(self, path, target, run, page):
        if target:
            try:
                return self._parse_page(target.read_bytes(), run, page)
            except (OSError, ValueError, KeyError, TypeError):
                pass
        raw = self.read(path)
        if raw is None:
            return None
        try:
            rows = self._parse_page(raw, run, page)
        except (ValueError, KeyError, TypeError):
            self.errors.append(path)
            return None
        if target:
            try:
                target.parent.mkdir(parents=True, exist_ok=True)
                with tempfile.TemporaryDirectory(dir=target.parent) as scratch:
                    temporary = Path(scratch) / "page"
                    temporary.write_bytes(raw)
                    temporary.replace(target)
            except OSError:
                self.cache_warnings.append(path)
        return rows

    def jobs(self, run):
        prefix = f"runs/{int(run['id'])}/attempts/{int(run['run_attempt'])}/jobs"
        rows = []
        for page in range(1, 11):
            path = f"{prefix}?per_page=100&page={page}"
            sha = run["head_sha"]
            target = None
            if self.cache and run["status"] == "completed" and re.fullmatch("[a-f0-9]{40}", sha):
                target = self.cache / prefix / f"{sha}-{page}.json"
            jobs_page = self._page(path, target, run, page)
            if jobs_page is None:
                return []
            rows.extend(jobs_page)
            if len(jobs_page) < 100:
                return rows
        self.errors.append(prefix)
        return []


def pages(path, key, audit):
    separator = "&" if "?" in path else "?"
    for page in range(1, 11):
        endpoint = f"{path}{separator}per_page=100&page={page}"
        raw = audit.read(endpoint)
        if raw is None:
            return
        try:
            rows = json.loads(raw)[key]
            if not isinstance(rows, list):
                raise ValueError("expected list")
        except (KeyError, TypeError, ValueError):
            audit.errors.append(endpoint)
            return
        yield from rows
        if len(rows) < 100:
            return
    audit.errors.append(f"{path} exceeded 1000 rows")


def read_results(blob):
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        info = archive.getinfo("mutation-results.json")
        if info.file_size > 2_000_000:
            raise ValueError("oversized mutation report")
        return json.loads(archive.read(info))


def reports_for(runs, start, audit):
    # GitHub limits the general artifact listing. Exact names avoid scanning
    # unrelated wheels, coverage reports and logs in high-volume repositories.
    attempts = {r["run_attempt"] for r in runs.values() if r["event"] in {"pull_request", "merge_group"}}
    for attempt in attempts:
        for artifact in pages(f"artifacts?name=mutation-pr-{attempt}", "artifacts", audit):
            if artifact["created_at"] < start:
                break
            yield artifact
    for run in runs.values():
        if run["event"] == "schedule" and run["head_branch"] == "main":
            yield from pages(f"runs/{run['id']}/artifacts", "artifacts", audit)


def evidence(runs, artifacts, audit):
    for item in artifacts:
        run = runs.get((item.get("workflow_run") or {}).get("id"))
        if not run or item["expired"]:
            continue
        nightly = run["event"] == "schedule" and run["head_branch"] == "main"
        if not nightly and run["event"] not in {"pull_request", "merge_group"}:
            continue
        attempt = run["run_attempt"]
        pattern = rf"mutation-nightly-[0-9]+-{attempt}" if nightly else f"mutation-pr-{attempt}"
        if re.fullmatch(pattern, item["name"]):
            path = f"artifacts/{item['id']}/zip"
            blob = audit.read(path)
            if blob is None:
                continue
            try:
                report = read_results(blob)
                # Older artifacts are bare lists. Their checkout is not known.
                checkout = report.get("checkout") if isinstance(report, dict) else None
                rows = report["rows"] if isinstance(report, dict) else report
                if isinstance(report, dict) and (
                    not isinstance(checkout, str)
                    or not re.fullmatch("[0-9a-f]{40}", checkout)
                    or (nightly and checkout != run["head_sha"])
                ):
                    raise ValueError("invalid checkout revision")
                if not isinstance(rows, list) or not all(
                    isinstance(row, dict) and all(isinstance(row.get(k), str) for k in ("id", "definition", "status"))
                    for row in rows
                ):
                    raise ValueError("invalid mutation report")
            except (KeyError, ValueError, zipfile.BadZipFile, RuntimeError):
                audit.errors.append(path)
                continue
            yield dict(run, artifact=item["name"], checkout=checkout), rows


def coverage(runs, reports, fetch_jobs):
    """Infer the expected matrix from each scheduled attempt, never today's workflow."""
    observed = {}
    checkouts = {}
    for run, rows in reports:
        checkouts.setdefault(run["id"], {})[run["artifact"]] = run.get("checkout")
        observed.setdefault(run["id"], {})[run["artifact"]] = dict(Counter(row["status"] for row in rows))
    for run in runs.values():
        event = run["event"]
        if event not in {"pull_request", "merge_group", "schedule"}:
            continue
        attempt = run["run_attempt"]
        expected = {f"mutation-pr-{attempt}"}
        if event == "schedule":
            totals = {
                int(match[1])
                for job in fetch_jobs(run)
                if (match := re.fullmatch(r"mutation registry \([0-9]+/([0-9]+)\)", job["name"]))
            }
            expected = set()
            if len(totals) == 1:
                expected = {f"mutation-nightly-{i}-{attempt}" for i in range(totals.pop())}
        received = observed.get(run["id"], {})
        yield {
            "run": run["id"],
            "head": run["head_sha"],
            "reported_checkouts": checkouts.get(run["id"], {}),
            "attempt": attempt,
            "event": event,
            "workflow": run["conclusion"] or run["status"],
            "results": received,
            "missing": sorted(expected - received.keys()) if expected else None,
        }


@lru_cache(maxsize=None)
def included(head, revision):
    """An absent object, shallow clone or squash is insufficient evidence."""
    if not head or not revision:
        return False
    return subprocess.run(["git", "merge-base", "--is-ancestor", head, revision], capture_output=True).returncode == 0


def reconcile(reports, contains=included):
    """Track each deferred change until a descendant nightly exercises it."""
    deferred = {}
    for run, rows in sorted(reports, key=lambda pair: pair[0]["created_at"]):
        for row in rows:
            key = row["id"], row["definition"]
            cases = deferred.setdefault(key, {})
            if run["event"] != "schedule":
                if row["status"] == "untested":
                    cases[run["id"]] = {
                        "id": row["id"],
                        "since": run["created_at"],
                        "run": run["id"],
                        "head": run["head_sha"],
                    }
                continue
            for case in cases.values():
                if case.get("outcome") == "killed" or run["created_at"] <= case["since"]:
                    continue
                if contains(case["head"], run["head_sha"]):
                    case.update(nightly=run["id"], revision=run["head_sha"], outcome=row["status"])
    return sorted((case for cases in deferred.values() for case in cases.values()), key=lambda c: c["since"])


def queue(runs, commits, fetch_jobs=jobs):
    """Time each main push through the earliest observed verified descendant."""
    positions = {sha: index for index, sha in enumerate(commits)}
    verified = {}
    result = []
    for run in sorted(runs, key=lambda r: r["id"], reverse=True):
        sha = run["head_sha"]
        start = timestamp(run["created_at"])
        attempt = fetch_jobs(run)
        required = [job for job in attempt if job["name"] in REQUIRED and job["head_sha"] == sha]
        started = [timestamp(j["started_at"]) for j in required if j.get("started_at") and j["conclusion"] != "skipped"]
        if sha in positions and run["conclusion"] == "success":
            if next(history([sha], [run], lambda _: attempt))[2] == "verified":
                verified[sha] = max(timestamp(j["completed_at"]) for j in required)
        first = run["run_attempt"] == 1
        result.append(
            {
                "run": run["id"],
                "revision": sha,
                "workflow_start_seconds": (timestamp(run["run_started_at"]) - start).total_seconds()
                if first and run.get("run_started_at")
                else None,
                "first_job_seconds": (min(started) - start).total_seconds() if first and started else None,
                "job_wait_seconds": {
                    j["name"]: (timestamp(j["started_at"]) - timestamp(j["created_at"])).total_seconds()
                    for j in required
                    if j.get("started_at") and j.get("created_at") and j["conclusion"] != "skipped"
                },
                "missing_jobs": sorted(
                    REQUIRED - {j["name"] for j in required if j.get("started_at") and j["conclusion"] != "skipped"}
                ),
                "status": run["conclusion"] or run["status"],
                "cancelled_with_newer_push": run["conclusion"] == "cancelled" and bool(result),
                "_start": start,
            }
        )
    for row in result:
        start = row.pop("_start")
        index = positions.get(row["revision"], -1)
        candidates = [(end, sha) for sha, end in verified.items() if positions[sha] <= index and end >= start]
        end, revision = min(candidates, default=(None, None))
        row["verified_by"] = revision
        row["verification_seconds"] = (end - start).total_seconds() if end else None
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, help="Reuse completed push job pages by run, attempt and revision")
    args = parser.parse_args()
    audit = Audit(args.cache)
    start = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    pushes = list(
        pages(f"workflows/tests.yml/runs?branch=main&event=push&created=%3E%3D{start}", "workflow_runs", audit)
    )
    runs = {r["id"]: r for r in pages(f"workflows/quality.yml/runs?created=%3E%3D{start}", "workflow_runs", audit)}
    reports = list(evidence(runs, reports_for(runs, start, audit), audit))
    cases = reconcile(reports)
    pending = [case for case in cases if case.get("outcome") != "killed"]
    commits = subprocess.check_output(
        ["git", "rev-list", "--first-parent", "-1000", "origin/main"], text=True
    ).splitlines()
    timings = queue(pushes, commits, audit.jobs)
    green = {row["verified_by"] for row in timings}
    lag = next((n for n, sha in enumerate(commits) if sha in green), None)
    reported = {run["id"] for run, _ in reports}
    inventory = list(coverage(runs, reports, audit.jobs))
    print(
        json.dumps(
            {
                "since": start,
                "cache_warnings": audit.cache_warnings,
                "collection": "partial" if audit.errors else "complete",
                "unavailable": audit.errors,
                "mutation_artifacts": len(reports),
                "mutation_coverage": inventory,
                "incomplete_mutation_runs": [row["run"] for row in inventory if row["missing"] != []],
                "pending_by_outcome": dict(Counter(row.get("outcome", "unobserved") for row in pending)),
                "verified_main_lag": None if audit.errors else lag,
                "pushes": timings,
                "no_mutation_artifact": sorted(
                    run["id"]
                    for run in runs.values()
                    if run["event"] in {"pull_request", "merge_group", "schedule"} and run["id"] not in reported
                ),
                "oldest_outstanding": next(iter(pending), None),
                "deferred_cases": cases,
                "scope": "Observed artifacts only. Nightly outcomes apply to the listed main revision, not the PR.",
            },
            indent=2,
        )
    )

    return 2 if audit.errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
