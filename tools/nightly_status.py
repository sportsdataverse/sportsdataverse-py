"""Audit a scheduled quality run against the exact registry at its revision.

Run from a full clone with gh authenticated: python -m tools.nightly_status
"""

from __future__ import annotations

import argparse
import hashlib
import math
import re
from collections.abc import Iterable
import io
import zipfile
import json
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

import yaml

from tools.main_checks import api, attempt_jobs, has_attempt
from tools.run_mutants import load_registry
from tools.weekly_checks import WBB_EXPORT_REPAIR, Audit, artifact, evidence, included, pages, scheduled_exports

REPAIR = "77495af7d3b6"
UAB = "cfb-fumble-teams-kicker"
FOLLOW_UP = (
    "nhl-war-faceoff-null-player-dropped",
    "bb-lead-runner-advance-dropped",
    "bb-doubled-name-not-cut",
    "nfl-lead-ko-needs-no-down",
)


def registry_at(sha: str) -> list[dict]:
    """Read data only. Never import Python from the historical checkout."""
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "registry.yaml"
        path.write_bytes(subprocess.check_output(["git", "show", f"{sha}:tests/mutants/registry.yaml"]))
        return load_registry(path)


def shards_at(sha: str) -> int:
    """The width of the mutation matrix at that revision, so runs from before a change still verify."""
    text = subprocess.check_output(["git", "show", f"{sha}:.github/workflows/quality.yml"])
    return len(yaml.safe_load(text)["jobs"]["mutants"]["strategy"]["matrix"]["shard"])


def _digests(rows: list[dict]) -> dict[str, str]:
    return {
        row["id"]: hashlib.sha256(json.dumps(row, sort_keys=True, default=str).encode()).hexdigest() for row in rows
    }


# The final archive is authoritative. A cancelled job may only have these
# flushed lines. Never pass them to evidence(), even when every ID was logged.
_PROGRESS = re.compile(
    rb"^\d{4}-\d\d-\d\dT[\d:.]+Z (?:KILLED|SURVIVED|ERROR) +(\S+) +.+? +(\d{1,7}\.\d)s (?:rc=-?\d+ )? +\[",
    re.MULTILINE,
)


def _progress(log: bytes, expected: list[str]) -> dict:
    """Only accept an ordered prefix of this shard. A missing line breaks continuity."""
    elapsed = {}
    for match in _PROGRESS.finditer(log):
        key = match[1].decode("utf-8", errors="replace")
        if len(elapsed) >= len(expected) or key != expected[len(elapsed)]:
            return {"unverified": "unexpected case sequence"}
        elapsed[key] = float(match[2])
    return {"logged_seconds": elapsed, "unobserved": expected[len(elapsed) :]}


def _job_progress(valid: list[dict], name: str, keys: list[str]) -> dict:
    matching = [job.get("id") for job in valid if job["name"] == name]
    if len(matching) != 1 or type(matching[0]) is not int or matching[0] <= 0:
        return {"unverified": "missing or ambiguous job"}
    try:
        log = subprocess.check_output(
            [
                "gh",
                "api",
                "--allow-escape-sequences",
                f"repos/{{owner}}/{{repo}}/actions/jobs/{matching[0]}/logs",
            ],
            stderr=subprocess.PIPE,
            timeout=45,
        )
    except (OSError, subprocess.SubprocessError):
        return {"unverified": "job log unavailable"}
    return _progress(log, keys)


def timing_diagnostics(run: dict, jobs: list[dict], registry: list[dict], shards: int, result: dict) -> dict:
    """Fetch job logs for gaps in timing data only. Results cannot affect recovery."""
    timings = result["case_seconds"]
    valid = attempt_jobs(run, jobs)
    diagnostics = {}
    for index in range(shards):
        name = f"mutation registry ({index + 1}/{shards})"
        keys = [r["id"] for r in registry[index::shards]]
        archived = {key: timings[key] for key in keys if key in timings}
        progress = _job_progress(valid, name, keys) if len(archived) < len(keys) else {}
        # Logs round to tenths. Keep every verified timing, even on a partial
        # report or when the runner log has expired.
        supplement = {key: value for key, value in progress.get("logged_seconds", {}).items() if key not in archived}
        observed = {**archived, **supplement}
        source = "archive" if archived else "unavailable"
        if supplement:
            source = "archive and job log" if archived else "job log"
        diagnostics[name] = dict(
            source=source,
            from_log=sorted(supplement),
            expected=len(keys),
            verified_outcomes=len(set(keys).difference(result["missing_cases"])),
            seconds=round(sum(observed.values()), 3),
            slowest=sorted(observed, key=observed.__getitem__, reverse=True)[:5],
            unobserved=[key for key in keys if key not in observed],
            case_seconds=observed,
        )
        if "unverified" in progress:
            diagnostics[name]["unverified"] = progress["unverified"]
    return diagnostics


def forecast_shards(scheduled: list[dict], current: list[dict], width: int, diagnostics: dict) -> dict:
    """Project the current round-robin split. Logged seconds are rounded to tenths."""
    if width < 1:
        raise ValueError("expected a positive shard count")
    previous = _digests(scheduled)
    definitions = _digests(current)
    times = {}
    if len(previous) != len(scheduled) or len(definitions) != len(current):
        raise ValueError("duplicate mutation ID")
    for part in diagnostics.values():
        rounded = set(part["from_log"])
        for key, seconds in part["case_seconds"].items():
            if key in definitions and previous.get(key) == definitions[key]:
                times[key] = (seconds, max(0.0, seconds - 0.05) if key in rounded else seconds)

    shards = []
    for offset in range(width):
        keys = [case["id"] for case in current[offset::width]]
        known = [times[key] for key in keys if key in times]
        unknown = [key for key in keys if key not in times]
        slowest = sorted((key for key in keys if key in times), key=lambda key: (-times[key][0], key))[:5]
        shards.append(
            {
                "shard": offset + 1,
                "expected": len(keys),
                "unknown": unknown,
                "unknown_by_reason": {
                    "added": [key for key in unknown if key not in previous],
                    "changed": [key for key in unknown if key in previous and previous[key] != definitions[key]],
                    "unmeasured": [key for key in unknown if previous.get(key) == definitions[key]],
                },
                "slowest_observed": [{"id": key, "seconds": times[key][0]} for key in slowest],
                "observed_seconds": round(sum(t for t, _ in known), 3),
                "lower_bound_seconds": round(sum(t for _, t in known), 3),
            }
        )
    return {
        "shards": shards,
        "largest_observed_shard": max(shards, key=lambda row: row["observed_seconds"])["shard"] if times else None,
    }


def audit_nightly(
    run: dict, jobs: list[dict], reports: Iterable[tuple[dict, list[dict]]], registry: list[dict], shards: int
) -> dict:
    """Require all shard names, jobs, case IDs and definitions, even on green runs."""
    if (run["event"], run["head_branch"], run["path"]) != ("schedule", "main", ".github/workflows/quality.yml"):
        raise ValueError("expected a scheduled quality run on main")
    sha, attempt = run.get("head_sha"), run.get("run_attempt")
    expected = {key: (index % shards, digest) for index, (key, digest) in enumerate(_digests(registry).items())}
    missing = set(expected)
    names = {f"mutation-nightly-{i}-{attempt}": i for i in range(shards)}
    problems = []
    outcomes = {}
    case_seconds: dict[str, float] = {}
    seen = set()
    for source, rows in reports:
        name = source["artifact"]
        if (source["id"], source["run_attempt"], source["checkout"]) != (run.get("id"), attempt, sha):
            problems.append(f"wrong run, attempt or checkout for {name}")
            continue
        if name not in names or name in seen or not rows:
            problems.append(f"unexpected, repeated or empty shard {name}")
            continue
        seen.add(name)
        for row in rows:
            key = row["id"]
            if key not in missing or expected[key] != (names[name], row["definition"]):
                problems.append(f"unexpected, duplicate or mismatched case {key} in {name}")
                continue
            outcomes[key] = row["status"]
            missing.remove(key)
            seconds = row.get("seconds")
            if type(seconds) in (int, float) and 0 <= seconds <= 86400 and math.isfinite(seconds):
                case_seconds[key] = seconds

    expected_jobs = {f"mutation registry ({i + 1}/{shards})" for i in range(shards)}
    valid_jobs = attempt_jobs(run, jobs)
    counts = Counter(job["name"] for job in valid_jobs)
    ok = Counter(job["name"] for job in valid_jobs if job["conclusion"] == "success")
    coverage = [j for j in valid_jobs if j["name"] == "coverage delta (offline suite)"]
    coverage_steps = [s for job in coverage for s in job["steps"] if s["name"].startswith("coverage delta (")]
    coverage_passed = (
        len(coverage) == 1
        and coverage[0]["conclusion"] == "success"
        and len(coverage_steps) == 1
        and coverage_steps[0]["conclusion"] == "success"
    )
    failures = {k: status for k, status in outcomes.items() if status != "killed"}
    # A selector can change after the scheduled run. Keep its historical
    # outcome, but do not assign that result to a different local test.
    after_repair = included(REPAIR, sha)
    follow_up = {key: outcomes.get(key) for key in FOLLOW_UP}
    incomplete = sorted(job for job in expected_jobs if counts[job] != 1 or ok[job] != 1)
    export = scheduled_exports(run, jobs, coverage)
    includes_wbb = included(WBB_EXPORT_REPAIR, sha)
    recovered = (
        after_repair
        and includes_wbb
        and export == "success"
        and run["conclusion"] == "success"
        and coverage_passed
        and seen == names.keys()
        and outcomes.get(UAB) == "killed"
        and all(status == "killed" for status in follow_up.values())
        and not (incomplete or problems or missing or failures)
    )
    return {
        "run": run.get("id"),
        "attempt": attempt,
        "revision": sha,
        "includes_repair": after_repair,
        "includes_wbb_export_repair": includes_wbb,
        "wbb_export": export,
        "coverage_passed": coverage_passed,
        "missing_artifacts": sorted(names.keys() - seen),
        "unverified_jobs": incomplete,
        "outcomes": dict(Counter(outcomes.values())),
        "uab": outcomes.get(UAB),
        "follow_up": follow_up,
        "case_seconds": case_seconds,
        "scheduled_cases": len(expected),
        "matched_cases": len(outcomes),
        "not_killed": failures,
        "missing_cases": sorted(missing),
        # Job labels use one-based ordinals, while artifact names start at zero.
        "missing_by_job": dict(
            Counter(f"mutation registry ({expected[key][0] + 1}/{shards})" for key in sorted(missing))
        ),
        "problems": problems,
        "recovered": recovered,
    }


def changed_failures(result: dict, scheduled: list[dict], current: list[dict]) -> dict:
    """Report survivors whose definition differs from the one under review."""
    at_run = _digests(scheduled)
    at_head = _digests(current)
    return {
        key: "removed" if key not in at_head else "changed"
        for key in sorted(result["not_killed"])
        if key in at_run and (key not in at_head or at_run[key] != at_head[key])
    }


def compare_current(result: dict, scheduled: list[dict]) -> dict:
    """Keep the historical decision available if the local comparison cannot run."""
    if not result["not_killed"] and not result.get("follow_up"):
        return {"changed_since_run": {}}
    try:
        current = registry_at("HEAD")
        # A killed case with a changed selector also needs another schedule.
        at_run = _digests(scheduled)
        at_head = _digests(current)
        same = {
            key: key in at_head and key in at_run and at_head[key] == at_run[key] for key in result.get("follow_up", {})
        }
        # A replaced definition must earn its own scheduled kill, even if its predecessor
        # passed. Moving an identical definition to another shard does not invalidate it.
        pending = sorted(key for key, digest in at_head.items() if at_run.get(key) != digest)
        return {
            "changed_since_run": changed_failures(result, scheduled, current),
            "same_follow_up_definitions": same,
            "awaiting_scheduled_evidence": pending,
        }
    except (
        OSError,
        subprocess.CalledProcessError,
        yaml.YAMLError,
        ValueError,
        TypeError,
        AttributeError,
        SystemExit,
    ) as error:
        # The registry loader uses SystemExit for schema errors.
        return {"changed_since_run": None, "comparison_unavailable": str(error)}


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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", type=int, help="inspect a previous scheduled quality run")
    parser.add_argument("--timings", action="store_true", help="also read progress from incomplete or older job logs")
    args = parser.parse_args()
    run = (
        api(f"actions/runs/{args.run_id}")
        if args.run_id is not None
        else api("actions/workflows/quality.yml/runs?event=schedule&branch=main&per_page=1")["workflow_runs"][0]
    )
    if not has_attempt(run):
        print(json.dumps({"recovered": False, "unavailable": ["incomplete workflow run identity"]}))
        return 1
    audit = Audit()
    files = list(pages(f"runs/{run['id']}/artifacts", "artifacts", audit))
    reports = evidence({run["id"]: run}, files, audit)
    scheduled = registry_at(run["head_sha"])
    jobs = audit.jobs(run)
    shards = shards_at(run["head_sha"])
    result = audit_nightly(run, jobs, reports, scheduled, shards)
    if args.timings:
        diagnostics = timing_diagnostics(run, jobs, scheduled, shards, result)
        result["shard_diagnostics"] = diagnostics
        try:
            result["forecast"] = forecast_shards(scheduled, registry_at("HEAD"), shards_at("HEAD"), diagnostics)
        except (
            OSError,
            subprocess.CalledProcessError,
            yaml.YAMLError,
            KeyError,
            ValueError,
            TypeError,
            SystemExit,
        ) as exc:
            result["forecast_unavailable"] = str(exc)
    result.update(compare_current(result, scheduled))
    receipt = coverage_receipt(run, audit, files)
    result["coverage_receipt"] = receipt
    if "unverified" in receipt:
        result["recovered"] = False
    # Historical results remain intact. Report current applicability separately.
    comparisons = result.get("same_follow_up_definitions")
    result["follow_up_verified"] = bool(
        comparisons
        and all(comparisons.values())
        and not (audit.errors or result["problems"] or result["missing_cases"])
        and all(value == "killed" for value in result["follow_up"].values())
    )
    if audit.errors:
        result.update(recovered=False, unavailable=audit.errors)
    print(json.dumps(result, indent=2))
    return (
        0
        if result["recovered"] and result["follow_up_verified"] and result.get("awaiting_scheduled_evidence") == []
        else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
