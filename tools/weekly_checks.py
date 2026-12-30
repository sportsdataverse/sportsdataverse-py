"""Read the last seven days of CI evidence. No workflow result is modified.

Run with gh authenticated for Actions read access. Only the run metadata from
GitHub supplies the branch, event, attempt and revision. Never execute PR files.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable, Iterator
import hashlib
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

from typing import TYPE_CHECKING

if TYPE_CHECKING or __package__:
    from .main_checks import REQUIRED, attempt_jobs, has_attempt, history, jobs, latest_attempts, timestamp
else:
    from main_checks import REQUIRED, attempt_jobs, has_attempt, history, jobs, latest_attempts, timestamp


WBB_EXPORT_REPAIR = "ab7d6cb96f5c"


def scheduled_exports(run: dict, jobs: list[dict], legacy: list[dict]) -> str | None:
    """Read the independent check or the embedded step from an older schedule."""
    if not attempt_jobs(run, jobs):
        return None
    standalone = [job for job in jobs if job["name"] == "WBB export contract"]
    if standalone:
        if len(standalone) != 1 or standalone[0]["conclusion"] != "success":
            return standalone[0]["conclusion"] if len(standalone) == 1 else None
        return wbb_export_status(standalone)
    return wbb_export_status(attempt_jobs(run, legacy))


def wbb_export_status(jobs: list[dict]) -> str | None:
    """Require a distinct export assertion, even when a provider failed first."""
    if len(jobs) != 1:
        return None
    steps = [step["conclusion"] for step in jobs[0]["steps"] if step["name"] == "Verify WBB export surface"]
    return steps[0] if len(steps) == 1 else None


def fetch(path: str) -> bytes:
    return subprocess.check_output(
        ["gh", "api", "repos/{owner}/{repo}/actions/" + path], stderr=subprocess.PIPE, timeout=45
    )


class Audit:
    """Keep only completed attempt pages. Always refresh run and artifact listings."""

    def __init__(self, cache: Path | None = None, request: Callable[[str], bytes] = fetch) -> None:
        self.cache = cache
        self.request = request
        self.errors: list[str] = []
        self.cache_warnings: list[str] = []

    def read(self, path: str) -> bytes | None:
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
    def _parse_page(raw: bytes, run: dict, page: int) -> list[dict]:
        response = json.loads(raw)
        rows = response["jobs"]
        total = response.get("total_count")
        if type(total) is not int or total < 0 or len(rows) != max(0, min(100, total - (page - 1) * 100)):
            raise ValueError("incomplete job page")
        if not isinstance(rows, list) or len(attempt_jobs(run, rows)) != len(rows):
            raise ValueError("invalid job identity")
        if any(
            (job.get("conclusion") == "success" and not job.get("completed_at"))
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

    def _page(self, path: str, target: Path | None, run: dict, page: int) -> list[dict] | None:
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

    def jobs(self, run: dict) -> list[dict]:
        if not has_attempt(run):
            self.errors.append("incomplete workflow run identity")
            return []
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


def pages(path: str, key: str, audit: Audit) -> Iterator[dict]:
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
        if key == "workflow_runs" and not all(map(has_attempt, rows)):
            audit.errors.append(endpoint)
            return
        yield from rows
        if len(rows) < 100:
            return
    audit.errors.append(f"{path} exceeded 1000 rows")


def verified_archive(run: dict, item: dict, audit: Audit) -> bytes:
    """Bind a downloaded Actions artifact to its owner and advertised digest."""
    owner = item["workflow_run"]
    if (
        not has_attempt(run)
        or type(owner["id"]) is not int
        or owner["id"] != run["id"]
        or owner["head_sha"] != run["head_sha"]
        or type(item["id"]) is not int
        or item["id"] <= 0
        or item["expired"] is not False
    ):
        raise ValueError("invalid or expired artifact owner")
    blob = audit.read(f"artifacts/{item['id']}/zip")
    if blob is None or item.get("digest") != "sha256:" + hashlib.sha256(blob).hexdigest():
        raise ValueError("artifact download or digest failure")
    return blob


def artifact(run: dict, audit: Audit, files: list[dict], name: str) -> tuple[bytes, dict]:
    """Select one exact artifact and retain its verification receipt."""
    matches = [item for item in files if item["name"] == name]
    if not matches:
        raise ValueError(f"missing {name}")
    if len(matches) != 1 or matches[0]["expired"]:
        raise ValueError(f"duplicate {name}" if len(matches) != 1 else f"expired {name}")
    item = matches[0]
    raw = verified_archive(run, item, audit)
    return raw, {"artifact_id": item["id"], "archive_digest": item["digest"]}


def read_results(blob: bytes) -> dict | list:
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        if archive.namelist() != ["mutation-results.json"]:
            raise ValueError("unexpected mutation report members")
        info = archive.getinfo("mutation-results.json")
        if info.file_size > 2_000_000:
            raise ValueError("oversized mutation report")
        return json.loads(archive.read(info))


def reports_for(runs: dict[int, dict], start: str, audit: Audit) -> Iterator[dict]:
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


def evidence(runs: dict[int, dict], artifacts: Iterable[dict], audit: Audit) -> Iterator[tuple[dict, list[dict]]]:
    for item in artifacts:
        run_id = (item.get("workflow_run") or {}).get("id")
        if type(run_id) is not int:
            continue
        run = runs.get(run_id)
        if not run or item["expired"]:
            continue
        nightly = run["event"] == "schedule" and run["head_branch"] == "main"
        if not nightly and run["event"] not in {"pull_request", "merge_group"}:
            continue
        attempt = run["run_attempt"]
        pattern = rf"mutation-nightly-[0-9]+-{attempt}" if nightly else f"mutation-pr-{attempt}"
        if re.fullmatch(pattern, item["name"]):
            path = f"artifacts/{item['id']}/zip"
            try:
                report = read_results(verified_archive(run, item, audit))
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
            except (KeyError, TypeError, ValueError, zipfile.BadZipFile, RuntimeError, OSError):
                audit.errors.append(path)
                continue
            yield dict(run, artifact=item["name"], checkout=checkout), rows


def coverage(
    runs: dict[int, dict], reports: Iterable[tuple[dict, list[dict]]], fetch_jobs: Callable[[dict], list[dict]]
) -> Iterator[dict]:
    """Infer the expected matrix from each scheduled attempt, never today's workflow."""
    observed: dict[int, dict] = {}
    checkouts: dict[int, dict] = {}
    seen: set[tuple[int, str]] = set()
    for run, rows in reports:
        if not has_attempt(run):
            continue
        current = runs.get(run["id"])
        if (
            current is None
            or not has_attempt(current)
            or any(current.get(k) != run.get(k) for k in ("id", "head_sha", "run_attempt", "event"))
        ):
            continue
        key = run["id"], run["artifact"]
        if key in seen:
            # Two receipts for one shard are ambiguous, even if one is complete.
            checkouts[run["id"]].pop(run["artifact"], None)
            observed[run["id"]].pop(run["artifact"], None)
            continue
        seen.add(key)
        checkouts.setdefault(run["id"], {})[run["artifact"]] = run.get("checkout")
        observed.setdefault(run["id"], {})[run["artifact"]] = dict(Counter(row["status"] for row in rows))
    for run in runs.values():
        if not has_attempt(run):
            continue
        event = run["event"]
        if event not in {"pull_request", "merge_group", "schedule"}:
            continue
        attempt = run["run_attempt"]
        expected = {f"mutation-pr-{attempt}"}
        if event == "schedule":
            totals = {
                int(match[1])
                for job in attempt_jobs(run, fetch_jobs(run))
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
def included(head: str, revision: str | None) -> bool:
    """An absent object, shallow clone or squash is insufficient evidence."""
    if not head or not revision:
        return False
    return subprocess.run(["git", "merge-base", "--is-ancestor", head, revision], capture_output=True).returncode == 0


def reconcile(
    reports: Iterable[tuple[dict, list[dict]]], contains: Callable[[str, str], bool] = included
) -> list[dict]:
    """Track each deferred change until a descendant nightly exercises it."""
    deferred: dict[tuple[str, str], dict] = {}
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


def _job_durations(required: list[dict]) -> dict[str, float]:
    """Job runtime excludes workflow and runner queue delays."""
    durations = {}
    for job in required:
        if job.get("started_at") and job.get("completed_at") and job["conclusion"] != "skipped":
            elapsed = (timestamp(job["completed_at"]) - timestamp(job["started_at"])).total_seconds()
            if elapsed >= 0:
                durations[job["name"]] = elapsed
    return durations


def receipt_gaps(commits: list[str], pushes: list[dict]) -> list[str]:
    """First-parent revisions between observed push heads with no test receipt.

    A push can include several commits. Absence between two observed heads
    describes a gap in evidence, not proof that a workflow failed to run.
    """
    heads = {run["head_sha"] for run in pushes}
    positions = [i for i, sha in enumerate(commits) if sha in heads]
    if len(positions) < 2:
        return []
    return [sha for sha in commits[positions[0] : positions[-1]] if sha not in heads]


def queue(
    runs: list[dict],
    commits: list[str],
    fetch_jobs: Callable[[dict], list[dict]] = jobs,
    *,
    observed_at: datetime | None = None,
) -> list[dict]:
    """Time each main push through the earliest observed verified descendant."""
    positions = {sha: index for index, sha in enumerate(commits)}
    verified = {}
    result: list[dict] = []
    observed_at = observed_at or datetime.now(timezone.utc)
    ordered = latest_attempts(runs)
    for index, run in enumerate(ordered):
        sha = run["head_sha"]
        start = timestamp(run["created_at"])
        attempt = attempt_jobs(run, fetch_jobs(run))
        required = [job for job in attempt if job["name"] in REQUIRED]
        # Since 2026-12-30 the offline tests run in shards; the required job only confirms they are complete.
        timed = required + [job for job in attempt if job["name"].startswith("pytest (offline, shard ")]
        started = [timestamp(j["started_at"]) for j in timed if j.get("started_at") and j["conclusion"] != "skipped"]
        exact = (
            sha in positions
            and run["conclusion"] == "success"
            and next(history([sha], [run], lambda _: attempt))[2] == "verified"
        )
        if exact:
            verified[sha] = max(timestamp(j["completed_at"]) for j in required)
        first = run["run_attempt"] == 1
        result.append(
            {
                "run": run["id"],
                "revision": sha,
                "attempt": run["run_attempt"],
                "previous_push_run": ordered[index + 1]["id"] if index + 1 < len(ordered) else None,
                "next_push_run": ordered[index - 1]["id"] if index else None,
                "exact_verified": exact,
                "job_seconds": _job_durations(timed),
                "pending_seconds": max(0.0, (observed_at - start).total_seconds())
                if first and not started and run.get("status") in ("queued", "pending", "waiting", "requested")
                else None,
                "workflow_start_seconds": (timestamp(run["run_started_at"]) - start).total_seconds()
                if first and run.get("run_started_at")
                else None,
                "first_job_seconds": (min(started) - start).total_seconds() if first and started else None,
                "job_wait_seconds": {
                    j["name"]: (timestamp(j["started_at"]) - timestamp(j["created_at"])).total_seconds()
                    for j in required
                    if j.get("started_at")
                    and j.get("created_at")
                    and j["conclusion"] != "skipped"
                    # GitHub can carry forward earlier successes on a failed-job rerun.
                    and timestamp(j["started_at"]) >= timestamp(j["created_at"])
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


def validation_contract(sha: str) -> tuple[set[str], set[str]]:
    """Read the dataset list and gated warning names at the validated revision."""
    if not isinstance(sha, str) or not re.fullmatch("[0-9a-f]{40}", sha):
        raise ValueError("invalid validation revision")

    def read(name: str) -> str:
        return subprocess.check_output(
            ["git", "show", f"{sha}:{name}"], cwd=Path(__file__).resolve().parents[1], stderr=subprocess.PIPE
        ).decode("utf-8")

    workflow = read(".github/workflows/validation-cron.yml")
    sources = json.loads(read("tools/validation/raw_sources.json"))["sources"]
    return validation_names(workflow, sources)


def validation_names(workflow: str, sources: dict) -> tuple[set[str], set[str]]:
    if not isinstance(sources, dict) or not sources:
        raise ValueError("no raw sources configured")

    def names(prefix: str) -> set[str]:
        # Both lists are simple string literals. Refuse a changed format rather
        # than interpreting workflow code or silently dropping a dataset.
        items = workflow.split(prefix, 1)[1].split("]", 1)[0]
        if not re.fullmatch(r"\s*'[a-z0-9_]+'(?:\s*,\s*'[a-z0-9_]+')*\s*,?\s*", items):
            raise ValueError("unknown validation contract")
        return set(re.findall(r"'([a-z0-9_]+)'", items))

    return names("const datasets = [").union(sources), names("const GATED_WARN = new Set([")


def validation_findings(blob: bytes, datasets: set[str], gated_warn: set[str]) -> dict:
    """Count gated findings per dataset, independent of the workflow conclusion."""
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        expected = {f"findings_{ds}.json" for ds in datasets}
        if set(archive.namelist()) != expected or len(archive.namelist()) != len(expected):
            raise ValueError("unexpected or missing validation datasets")
        counts = {}
        for ds in sorted(datasets):
            member = archive.getinfo(f"findings_{ds}.json")
            if member.file_size > 16_000_000:
                raise ValueError("oversized findings file")
            rows = json.loads(archive.read(member))
            if not isinstance(rows, list):
                raise ValueError("expected an array of findings")
            gates: Counter[str] = Counter()
            for row in rows:
                if (
                    not isinstance(row, dict)
                    or row.get("severity") not in ("info", "warn", "error")
                    or not isinstance(row.get("check"), str)
                    or not row["check"]
                ):
                    raise ValueError("malformed validation finding")
                if row["severity"] == "error" or (row["severity"] == "warn" and row["check"] in gated_warn):
                    gates[row["check"]] += 1
            counts[ds] = dict(gates)
    return counts


def latest_validation(audit: Audit) -> dict:
    """Fetch only the latest scheduled main run. Never replace missing evidence with an older green run."""
    path = "workflows/validation-cron.yml/runs?branch=main&event=schedule&per_page=1"
    report: dict = {"status": "unknown"}
    try:
        data = audit.read(path)
        if data is None:
            return report
        run = json.loads(data)["workflow_runs"][0]
        if run["event"] != "schedule" or run["head_branch"] != "main" or type(run["id"]) is not int:
            raise ValueError("unexpected validation run")
        rid = run["id"]
        report.update(
            run=rid,
            revision=run["head_sha"],
            attempt=run["run_attempt"],
            created=run["created_at"],
            workflow=run["conclusion"] or run["status"],
        )
        if run["conclusion"] != "success" or run["run_attempt"] != 1:
            # Artifact names omit attempt identity. A retry can leave the previous attempt's files.
            raise ValueError("incomplete or retried validation run")
        before = len(audit.errors)
        files = list(pages(f"runs/{rid}/artifacts", "artifacts", audit))
        if len(audit.errors) != before:
            return report
        blob, proof = artifact(run, audit, files, f"validation-findings-{rid}")
        report.update(proof)
        counts = validation_findings(blob, *validation_contract(run["head_sha"]))
        total = sum(sum(row.values()) for row in counts.values())
        report.update(status="drift" if total else "clean", gated_findings=total, by_dataset=counts)
    except (
        IndexError,
        KeyError,
        TypeError,
        ValueError,
        zipfile.BadZipFile,
        RuntimeError,
        OSError,
        subprocess.CalledProcessError,
        EOFError,
    ) as exc:
        audit.errors.append(f"validation: {type(exc).__name__} ({report.get('run', 'no run')})")
    return report


def coverage_step_passed(coverage: list[dict]) -> bool:
    coverage_steps = [s for job in coverage for s in job["steps"] if s["name"].startswith("coverage delta (")]
    return (
        len(coverage) == 1
        and coverage[0]["conclusion"] == "success"
        and len(coverage_steps) == 1
        and coverage_steps[0]["conclusion"] == "success"
    )


def _coverage_counts(summary: dict) -> tuple[int, ...]:
    values = tuple(summary[key] for key in ("covered_lines", "missing_lines", "num_statements"))
    if any(type(n) is not int or n < 0 for n in values) or values[0] + values[1] != values[2]:
        raise ValueError("invalid coverage counts")
    return values


def coverage_receipt(run: dict, audit: Audit, files: list[dict]) -> dict:
    """Reconcile the raw file denominators separately from the hand-written metric."""
    try:
        blob, proof = artifact(run, audit, files, f"coverage-scoreboard-{run['run_attempt']}")
        with zipfile.ZipFile(io.BytesIO(blob)) as archive:
            if sorted(archive.namelist()) != ["coverage.json", "scoreboard-ci.json"] or any(
                info.file_size > 64_000_000 for info in archive.infolist()
            ):
                raise ValueError("unexpected coverage archive")
            coverage = json.loads(archive.read("coverage.json"))
            board = json.loads(archive.read("scoreboard-ci.json"))
        percent = board["metrics"]["coverage_handwritten_percent"]["value"]
        if type(percent) not in (float, int) or not 0 <= percent <= 100:
            raise ValueError("invalid hand-written coverage")
        totals = _coverage_counts(coverage["totals"])
        rows = [_coverage_counts(row["summary"]) for row in coverage["files"].values()]
        if not totals[2] or tuple(map(sum, zip(*rows))) != totals:
            raise ValueError("coverage totals disagree with file counts")
        return dict(proof, files=len(rows), covered=totals[0], statements=totals[2], handwritten_percent=percent)
    except (AttributeError, KeyError, OSError, TypeError, ValueError, RuntimeError, zipfile.BadZipFile) as exc:
        return {"unverified": str(exc)}


def scheduled_coverage(runs: Iterable[dict], audit: Audit) -> list[dict]:
    """Only compare verified scheduled jobs. Keep raw counts separate from handwritten coverage."""
    series = []
    prior = None
    scheduled = [
        run
        for run in runs
        if run["event"] == "schedule"
        and run["head_branch"] == "main"
        and run["path"] == ".github/workflows/quality.yml"
    ]
    for run in sorted(latest_attempts(scheduled), key=lambda row: row["created_at"]):
        entry = dict(
            run=run["id"], attempt=run["run_attempt"], revision=run["head_sha"], scheduled_at=run["created_at"]
        )
        series.append(entry)
        jobs = [job for job in attempt_jobs(run, audit.jobs(run)) if job["name"] == "coverage delta (offline suite)"]
        if not coverage_step_passed(jobs):
            entry["unverified"] = "coverage job or delta step unsuccessful or incomplete"
            continue
        files = list(pages(f"runs/{run['id']}/artifacts", "artifacts", audit))
        entry.update(coverage_receipt(run, audit, files))
        if "unverified" in entry:
            continue
        if prior is not None:
            entry["change"] = {
                "from_run": prior["run"],
                "from_revision": prior["revision"],
                "files": entry["files"] - prior["files"],
                "statements": entry["statements"] - prior["statements"],
                "handwritten_points": round(entry["handwritten_percent"] - prior["handwritten_percent"], 4),
            }
        prior = entry
    return series


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--with-validation",
        action="store_true",
        help="include the latest scheduled validation findings alongside mutation evidence",
    )
    parser.add_argument("--with-coverage", action="store_true", help="compare verified scheduled coverage archives")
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
    extra: dict[str, dict | list[dict]] = {"validation": latest_validation(audit)} if args.with_validation else {}
    if args.with_coverage:
        extra["scheduled_coverage"] = scheduled_coverage(runs.values(), audit)
    print(
        json.dumps(
            {
                **extra,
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
                "unobserved_between_pushes": receipt_gaps(commits, pushes),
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
