"""Collect the four most recent weekly box reports without substituting manual runs.

Run python -m tools.validation.box_history DIRECTORY with gh authenticated.
The directory retains an immutable run manifest beside each verified report.
The JSON summary is informational. A full window permits review, never a new floor.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
import hashlib
import io
import json
import math
import re
import zipfile
import zlib

import polars as pl
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from tools.main_checks import has_attempt, timestamp
from tools.validation.box_audit import verified_detail
from tools.validation.box_report import ESPN_BASKETBALL, SOURCES, trend, valid_asset_metadata
from tools.weekly_checks import Audit, artifact, pages


Ledger = dict[str, set[tuple[str, ...]]]
# Corrupt compressed streams can fail on read despite a valid ZIP index.
_BAD_EVIDENCE = (OSError, ValueError, KeyError, TypeError, zipfile.BadZipFile, RuntimeError, zlib.error, EOFError)


def _evidence_json(raw: bytes) -> dict:
    """Never pick a winning value from two conflicting receipts."""

    def unique(pairs: list[tuple[str, object]]) -> dict:
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("duplicate JSON key")
        return result

    def finite(value: str) -> float:
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("non-finite JSON value")
        return number

    result = json.loads(raw, object_pairs_hook=unique, parse_constant=finite, parse_float=finite)
    if not isinstance(result, dict):
        raise ValueError("expected a JSON object")
    return result


def _recurring(ledgers: Iterable[set[tuple[str, ...]]]) -> list[dict]:
    """Summarize findings present on distinct dates, counting duplicate rows once."""
    from collections import Counter

    counts: Counter[tuple[str, ...]] = Counter()
    for records in ledgers:
        counts.update(set(records))
    return [
        {"key": key, "weeks": weeks}
        for key, weeks in sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))
        if weeks > 1
    ][:20]


def _inventory(archive: zipfile.ZipFile, sources: dict, *, legacy: bool = False) -> None:
    """Match the complete run to its graded levels before any ledger updates."""
    entries = archive.infolist()
    names = {info.filename for info in entries}
    if len(names) != len(entries) or sum(i.file_size for i in entries) > 256_000_000:
        raise ValueError("duplicate or oversized discrepancy archive")
    if any(info.orig_filename != info.filename or "/" in info.filename or chr(92) in info.filename for info in entries):
        raise ValueError("invalid discrepancy member path")
    expected: set[str] = set()
    for name, source in sources.items():
        levels = source.get("levels", {})
        if not isinstance(levels, dict) or set(levels) - {"team", "player"}:
            raise ValueError("unexpected discrepancy level")
        expected.update(f"{name}-{level}.{suffix}" for level in levels for suffix in ("json", "parquet"))
    if missing := expected - names:
        raise KeyError(min(missing))
    # Earlier runs did not enumerate every basketball sample in the report.
    if not legacy and names != expected:
        raise ValueError("unexpected discrepancy member")


def _check_rows(raw: bytes, sources: dict, ledger: Ledger | None = None, *, legacy: bool = False) -> dict:
    """Read in memory, never extract paths supplied by an artifact."""
    counts = {}
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        _inventory(archive, sources, legacy=legacy)
        pending: Ledger = {}
        for name in sources:
            levels = sources[name].get("levels", {})
            for level in ("team", "player"):
                if level not in levels:
                    continue
                stem = f"{name}-{level}"
                summary = _evidence_json(archive.read(stem + ".json"))
                keys = ["game_id", "team_id"] + (["player_id"] if level == "player" else [])
                # Older archives carry the verified run digest only.
                rows, counts[stem] = verified_detail(
                    summary, archive.read(stem + ".parquet"), level, stem, legacy=legacy
                )
                # The grade counts shared games. Each also needs a row on both
                # sides of the audit, in addition to unpaired games and repeats.
                grade = levels[level]
                games = grade.get("games", 0)
                # Each official stat counted by grade must fit within the
                # unique shared rows, even when some games have many players.
                graded = max((metric["n"] for metric in grade.get("stats", {}).values()), default=0)
                official = max(games, graded) + grade.get("games_without_plays", 0) + grade.get("repeated_rows", 0)
                rebuilt = games + grade.get("games_without_box", 0)
                if "official_only_rows" in grade:
                    # Within shared games, removing each side's unmatched keys leaves
                    # the same paired rows. Unpaired games can only raise the totals.
                    box_only, plays_only = grade["official_only_rows"], grade["rebuilt_only_rows"]
                    paired = max(
                        games - box_only,
                        games - plays_only,
                        graded - box_only,
                        int(bool(grade["missing_rebuilt_values"])),
                    )
                    official = max(
                        official,
                        box_only + paired + grade.get("games_without_plays", 0) + grade.get("repeated_rows", 0),
                    )
                    rebuilt = max(rebuilt, plays_only + paired + grade.get("games_without_box", 0))
                if summary["official"] < official or summary["rebuilt"] < rebuilt:
                    raise ValueError(f"detail rows cannot cover reported games for {stem}")
                # Samples and failed grades have no comparison schema. A usable
                # grade names both the rated and the entirely unreported fields.
                if "stats" in grade:
                    known = set(grade["stats"]).union(grade.get("stats_without_numbers", ()))
                    if not set(rows["stat"].drop_nulls().unique()) <= known:
                        raise ValueError(f"unknown detail statistic for {stem}")
                if ledger is not None:
                    # Review identity is independent of changes to the reported
                    # values. Never combine players, teams or finding kinds.
                    valid = rows.drop_nulls(keys)
                    pending.setdefault(name, set()).update(
                        (level, *map(str, row)) for row in valid.select(*keys, "kind", "stat").unique().iter_rows()
                    )
    if not counts:
        raise ValueError("no comparable discrepancy tables")
    if ledger is not None:
        for name, keys_seen in pending.items():
            ledger.setdefault(name, set()).update(keys_seen)
    return counts


# Stems in the same order as the release tags in SOURCES. A relabelled
# play file must never count as evidence of a team or player box.
_STEMS = {
    "NBA.com": ("nba_play_by_play", "team_boxscores", "player_boxscores"),
    "WNBA.com": ("wnba_play_by_play", "team_boxscores", "player_boxscores"),
    "NHL.com": ("play_by_play", "team_box", "skater_box"),
    "PWHL": ("play_by_play", "team_box", "skater_box"),
    "NCAA baseball": ("ncaa_baseball_pbp", "ncaa_baseball_player_stats"),
    "ESPN NFL players": ("play_by_play", "player_box"),
}


def _input_problem(name: str, source: dict) -> str | None:
    """Validate recorded release metadata. The Actions digest covers the report, not the source bytes."""
    if "error" in source:
        return "source unavailable"
    season = source.get("season")
    if (
        type(season) is not int
        or not 1000 <= season <= 9999
        or type(source.get("newest")) is not int
        or season != source["newest"]
    ):
        return "missing or stale season"
    inputs = source.get("inputs")
    if not isinstance(inputs, list) or not inputs:
        return "missing receipts"
    tags, _ = SOURCES[name]
    stems = dict(zip(tags, _STEMS[name], strict=True))
    digests: set[str] = set()
    seen: set[str] = set()
    for item in inputs:
        if not isinstance(item, dict) or item.get("tag") not in tags:
            return "unexpected receipt"
        tag = item["tag"]
        if tag in seen:
            return f"duplicate receipt for {tag}"
        seen.add(tag)
        if item.get("name") != f"{stems[tag]}_{season}.parquet":
            return f"invalid filename or wrong season for {tag}"
        if not valid_asset_metadata(item.get("size"), item.get("digest")):
            return f"invalid size or digest for {tag}"
        if item["digest"] in digests:
            return f"duplicate file digest for {tag}"
        digests.add(item["digest"])
        if type(item.get("rows")) is not int or item["rows"] <= 0:
            return f"missing or invalid row count for {tag}"
    missing = sorted(set(tags) - seen)
    if missing:
        return "missing receipts for " + ", ".join(missing)
    # Every represented game needs at least one input row on that side.
    # Baseball derives both official levels from the same player stats file.
    rows = {item["tag"]: item["rows"] for item in inputs}
    for level, grade in source.get("levels", {}).items():
        if "error" in grade:
            continue
        box = tags[1] if level == "team" else tags[-1]
        if rows[tags[0]] < grade["games"] + grade["games_without_box"]:
            return f"too few play rows for {level} games"
        if rows[box] < grade["games"] + grade["games_without_plays"]:
            return f"too few official rows for {level} games"
    return None


def _check_rate(value: object, count: int, missed: int, label: str) -> None:
    if count == 0 and value is None and missed == 0:
        return  # The producer records no rate for a stat with only zeros.
    if (
        not isinstance(value, (int, float))
        or isinstance(value, bool)
        or not 0 <= value <= 100
        or not count
        or not math.isclose(value, 100 * (count - missed) / count, rel_tol=0, abs_tol=1e-9)
    ):
        raise ValueError(f"rate disagrees with miss count for {label}")


def _check_example(label: str, grade: dict) -> None:
    """Match box_report._misses, including its tie break and missing-row zero rule."""
    misses, example, kind = grade["misses"], grade.get("example"), grade.get("example_kind")
    if not misses:
        if example is not None or kind is not None:
            raise ValueError(f"example without misses for {label}")
        return
    expected = min(misses, key=lambda stat: (-misses[stat], stat))
    if not isinstance(example, dict) or example.get("stat") != expected:
        raise ValueError(f"missing or unrelated example for {label}")
    player = label.rsplit("-", 1)[-1] == "player"
    keys = ["game_id", "team_id"] + (["player_id"] if player else [])
    if (not player and "player_id" in example) or any(
        type(example.get(key)) not in (int, str) or not str(example[key]).strip() for key in keys
    ):
        raise ValueError(f"invalid example identity for {label}")
    official, rebuilt = example.get("official"), example.get("rebuilt")
    if (
        type(official) is not int
        or type(rebuilt) is not int
        or official == rebuilt
        or kind not in ("missing rebuilt row", "different value")
        or (kind == "missing rebuilt row" and rebuilt != 0)
    ):
        raise ValueError(f"invalid example values for {label}")


def _check_coverage(label: str, grade: dict, total: int, nonzero: int) -> None:
    """Legacy reports have no coverage block. A partial block cannot establish a clean week."""
    counts = {
        "conflicting_keys",
        "official_only_rows",
        "rebuilt_only_rows",
        "missing_rebuilt_values",
        "unobserved_zero_matches",
    }
    if counts.isdisjoint(grade):
        if "games_only_at_level" not in grade:
            return
        if "error" in grade:
            # No shared games or a repeated rebuilt key stops grading before coverage.
            _check_games(label, grade)
            return
    if any(type(grade.get(key)) is not int or grade[key] < 0 for key in counts):
        raise ValueError(f"invalid coverage counts for {label}")
    if (
        grade["conflicting_keys"] > grade.get("repeated_rows", -1)
        or grade["missing_rebuilt_values"] > total
        or grade["unobserved_zero_matches"] > total - nonzero
    ):
        raise ValueError(f"impossible coverage for {label}")
    if "stats" in grade:
        # A null on a paired row is either a missed nonzero or an unobserved zero.
        # Other unobserved zeros must fit in the official-only rows.
        missing = grade["missing_rebuilt_values"]
        zeros = grade["unobserved_zero_matches"]
        absent = grade["official_only_rows"]
        if (
            missing > zeros + sum(grade["misses"].values())
            or zeros > missing + absent * len(grade["stats"])
            or (grade.get("example_kind") == "missing rebuilt row" and not absent)
        ):
            raise ValueError(f"inconsistent sparse coverage for {label}")
    _check_games(label, grade)


def _check_games(label: str, grade: dict) -> None:
    games = grade.get("games_only_at_level", [])
    if (
        not isinstance(games, list)
        or any(type(game) not in (int, str) or not str(game).strip() for game in games)
        or len(games) != len(set(games))
        or len(games) > grade.get("games", 0)
    ):
        raise ValueError(f"invalid game coverage for {label}")


def _check_grade(label: str, grade: dict) -> None:
    """Verify the arithmetic used by box_report.grade, including NFL's player-only report."""
    for field in ("games", "games_without_box", "games_without_plays", "repeated_rows", "ours_only"):
        if type(grade.get(field)) is not int or grade[field] < 0:
            raise ValueError(f"invalid {field} for {label}")
    stats, misses = grade.get("stats"), grade.get("misses")
    if not grade["games"] or not isinstance(stats, dict) or not stats or not isinstance(misses, dict):
        raise ValueError(f"missing games, statistics or misses for {label}")
    absent = grade.get("stats_without_numbers")
    if (
        not isinstance(absent, list)
        or any(not isinstance(field, str) or not field.strip() for field in absent)
        or len(set(absent)) != len(absent)
        or not set(absent).isdisjoint(stats)
    ):
        raise ValueError(f"invalid unreported statistics for {label}")
    if not misses.keys() <= stats.keys() or any(value == 0 for value in misses.values()):
        raise ValueError(f"unknown or empty missed statistic for {label}")
    total = nonzero = missed = 0
    for stat, metric in stats.items():
        if not stat.strip() or not isinstance(metric, dict):
            raise ValueError(f"invalid statistic for {label}")
        n, nz, diff = metric.get("n"), metric.get("nonzero_n"), misses.get(stat, 0)
        # Any difference implies at least one side was nonzero.
        if type(n) is not int or type(nz) is not int or type(diff) is not int or not 0 <= diff <= nz <= n or not n:
            raise ValueError(f"invalid counts for {label}.{stat}")
        _check_rate(metric.get("exact_pct"), n, diff, f"{label}.{stat}")
        _check_rate(metric.get("nonzero_exact_pct"), nz, diff, f"{label}.{stat}")
        total += n
        nonzero += nz
        missed += diff
    _check_rate(grade.get("exact_pct"), total, missed, label)
    _check_rate(grade.get("nonzero_exact_pct"), nonzero, missed, label)
    _check_example(label, grade)
    _check_coverage(label, grade, total, nonzero)


def _check_cohorts(name: str, levels: dict) -> None:
    """The two exclusive game lists describe opposite sides of one set difference."""
    field = "games_only_at_level"
    if "team" not in levels:
        if levels["player"].get(field):
            raise ValueError(f"unexpected exclusive games for {name}")
        return
    team, player = levels["team"], levels["player"]
    if "error" in team or "error" in player:
        return
    if not any(field in row or "conflicting_keys" in row for row in (team, player)):
        return  # Legacy archives predate game cohort evidence.
    if field not in team or field not in player:
        raise ValueError(f"missing game cohort for {name}")
    teams, players = set(team[field]), set(player[field])
    if teams & players or team["games"] - len(teams) != player["games"] - len(players):
        raise ValueError(f"inconsistent game cohorts for {name}")


def _check_sources(sources: dict) -> None:
    for name, source in sources.items():
        if "error" in source:
            if not isinstance(source["error"], str) or not source["error"].strip() or "levels" in source:
                raise ValueError(f"ambiguous source for {name}")
            continue  # Retain the failed source for trend reporting.
        levels = source.get("levels")
        expected = {"player"} if name == "ESPN NFL players" else {"team", "player"}
        if not isinstance(levels, dict) or set(levels) != expected:
            raise ValueError(f"invalid levels for {name}")
        for level, grade in levels.items():
            label = f"{name}-{level}"
            if not isinstance(grade, dict):
                raise ValueError(f"invalid grade for {label}")
            if "error" in grade:
                results = {
                    "stats",
                    "misses",
                    "exact_pct",
                    "nonzero_exact_pct",
                    "example",
                    "example_kind",
                    "stats_without_numbers",
                }
                if not isinstance(grade["error"], str) or not grade["error"].strip() or results.intersection(grade):
                    raise ValueError(f"ambiguous grade for {label}")
                for field in ("games", "games_without_box", "games_without_plays", "repeated_rows", "ours_only"):
                    if field in grade and (type(grade[field]) is not int or grade[field] < 0):
                        raise ValueError(f"invalid failed grade count for {label}")
                _check_coverage(label, grade, 0, 0)
                continue
            _check_grade(label, grade)
        _check_cohorts(name, levels)


def _detail_sources(report: dict) -> dict:
    """Current archives also cover eight basketball tables outside the six-source trend."""
    if "detail_format" not in report:
        return report["sources"]
    if report["detail_format"] != "sha256":
        raise ValueError("unknown detail format")
    samples: dict[str, dict] = {name: {"levels": {"team": {}, "player": {}}} for name in ESPN_BASKETBALL}
    return {**report["sources"], **samples}


_ACCEPTED_REPLAYS = {"no_examples", "reproduced"}


def _replay_games(raw: bytes, report: dict, pending: list[str], results: dict) -> None:
    """Check the archive layout before copying any bytes to fixed local paths."""
    from tools.validation import box_capture, box_replay

    expected = {}
    for name in pending:
        tags = SOURCES[name][0]
        expected[f"{tags[0]}/manifest.json"] = box_capture.MAX_MANIFEST_BYTES
        for tag in tags:
            expected[f"{tags[0]}/{tag}.parquet"] = box_capture.MAX_FILE_BYTES
    with zipfile.ZipFile(io.BytesIO(raw)) as archive, TemporaryDirectory() as temp:
        infos = archive.infolist()
        members = {info.filename for info in infos}
        if len(members) != len(infos) or members != set(expected):
            raise ValueError("unexpected, missing or repeated game archive members")
        for info in infos:
            if info.orig_filename != info.filename or not 0 < info.file_size <= expected[info.filename]:
                raise ValueError("invalid game archive member")
        root = Path(temp)
        for name in pending:
            tags = SOURCES[name][0]
            try:
                folder = root / tags[0]
                folder.mkdir()
                for filename in ["manifest.json", *(f"{tag}.parquet" for tag in tags)]:
                    member = f"{tags[0]}/{filename}"
                    (folder / filename).write_bytes(archive.read(member))
                replay = box_replay.replay_source(report["sources"][name], root, name)
                status = "reproduced"
                if any(item["status"] != "reproduced" for item in replay["levels"].values()):
                    status = "changed"
                elif replay["original_rules"] != replay["current_rules"]:
                    status = "rules_changed"
                if results[name]["status"] == "incomplete":
                    status = "incomplete"
                results[name] = {"status": status, **replay}
            except (Exception, pl.exceptions.PanicException) as exc:  # noqa: BLE001 -- retain independent games
                results[name] = {"status": "unverified", "reason": type(exc).__name__}


def _game_evidence(run: dict, audit: Audit, files: list[dict], directory: Path, report: dict) -> dict:
    """Separate the delivery proof from replay results, which can change under new grading rules."""
    from tools.validation import box_report

    results = {}
    pending = []
    for name, source in report["sources"].items():
        levels = source.get("levels", {})
        selected = any(grade.get("example") is not None for grade in levels.values())
        capture = source.get("capture")
        if "error" in source or any("error" in grade for grade in levels.values()):
            status = "incomplete"
        elif "capture" not in source:
            status = "legacy"
        elif not selected and capture == {"status": "no_examples"}:
            status = "no_examples" if source.get("credit_rules") == box_report.credit_rules(name) else "rules_changed"
        else:
            status = "unavailable"
        if isinstance(capture, dict) and capture.get("status") == "captured":
            pending.append(name)
        results[name] = {"status": status}

    evidence: dict = {"sources": results}
    if not pending:
        return evidence
    rid = run["id"]
    name = f"box-games-{rid}-{run['run_attempt']}"
    try:
        raw, proof = artifact(run, audit, files, name)
        receipt = dict(proof, file=f"games-{rid}.zip", run=rid, attempt=run["run_attempt"], revision=run["head_sha"])
        _retain(directory / receipt["file"], raw)
        _retain(directory / f"games-{rid}.json", (json.dumps(receipt, indent=2, sort_keys=True) + "\n").encode())
        evidence["artifact"] = receipt
        _replay_games(raw, report, pending, results)
    except (Exception, pl.exceptions.PanicException) as exc:  # noqa: BLE001 -- preserve aggregate and row ledger
        evidence["error"] = str(exc)[:200]
        for source_name in pending:
            results[source_name] = {"status": "unverified"}
    return evidence


def _report(run: dict, audit: Audit, directory: Path, ledger: Ledger) -> tuple[date, bytes, dict]:
    if run["run_attempt"] != 1 or run["status"] != "completed":
        raise ValueError("retried or incomplete run")
    rid = run["id"]
    files = list(pages(f"runs/{rid}/artifacts", "artifacts", audit))
    raw, provenance = artifact(run, audit, files, f"box-report-{rid}")
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        if archive.namelist() != ["box_report.json"] or archive.infolist()[0].file_size > 4_000_000:
            raise ValueError("unexpected box report archive")
        content = archive.read("box_report.json")
    report = _evidence_json(content)
    day = date.fromisoformat(report["date"])
    if not isinstance(run.get("updated_at"), str):
        raise ValueError("missing update time")
    created, updated = timestamp(run["created_at"]), timestamp(run["updated_at"])
    if updated < created or not created.date() <= day <= updated.date():
        raise ValueError("report outside run dates")
    if (
        not isinstance(report["complete"], bool)
        or not isinstance(report["sources"], dict)
        or set(report["sources"]) != set(SOURCES)
        or not all(isinstance(row, dict) for row in report["sources"].values())
    ):
        raise ValueError("inconsistent sources or completion flag")
    _check_sources(report["sources"])
    # Keep the aggregate even when the optional row audit failed or was not yet published.
    try:
        name = f"box-audit-{rid}-{run['run_attempt']}"
        details, proof = artifact(run, audit, files, name)
        path = directory / f"{name}.zip"
        _retain(path, details)
        verified = dict(
            proof,
            file=path.name,
            counts=_check_rows(details, _detail_sources(report), ledger, legacy="detail_format" not in report),
            revision=run["head_sha"],
            run=rid,
            attempt=run["run_attempt"],
        )
        _retain(directory / f"details-{rid}.json", (json.dumps(verified, indent=2, sort_keys=True) + "\n").encode())
        provenance["details"] = verified
    except (*_BAD_EVIDENCE, pl.exceptions.PolarsError, pl.exceptions.PanicException) as exc:
        provenance["details_unverified"] = str(exc)
    provenance["games"] = _game_evidence(run, audit, files, directory, report)
    provenance["report_complete"] = report["complete"]
    provenance["source_errors"] = {name: row["error"] for name, row in report["sources"].items() if row.get("error")}
    provenance["input_errors"] = {
        name: problem for name, row in report["sources"].items() if (problem := _input_problem(name, row))
    }
    return day, content, provenance


def _retain(path: Path, content: bytes) -> None:
    """Never replace evidence from an earlier audit or accept a different local copy."""
    try:
        with path.open("xb") as stream:
            stream.write(content)
    except FileExistsError:
        if path.read_bytes() != content:
            raise ValueError(f"local copy differs: {path.name}") from None


def _run_issues(run: dict) -> list[str]:
    """Keep readable evidence from failed runs without counting it toward a review."""
    issues = []
    if run.get("conclusion") != "success":
        issues.append("run_not_successful")
    if not re.fullmatch(r"[0-9a-f]{40}", run["head_sha"]):
        issues.append("invalid_revision")
    times = {}
    for field in ("created_at", "updated_at"):
        raw = run.get(field)
        try:
            if not isinstance(raw, str) or not re.fullmatch(
                r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+]00:00)", raw
            ):
                raise ValueError
            times[field] = timestamp(raw)
        except ValueError:
            issues.append("invalid_" + field)
    if len(times) == 2 and times["created_at"] > times["updated_at"]:
        issues.append("reversed_run_times")
    return issues


def collect(runs: list[dict], audit: Audit, directory: Path) -> dict:
    directory.mkdir(parents=True, exist_ok=True)
    entries: list[dict] = []
    paths = []
    seen = set()
    seen_runs: set[int] = set()
    ledgers = []
    for run in runs:
        if not isinstance(run, dict) or (run.get("path"), run.get("head_branch"), run.get("event")) != (
            ".github/workflows/validation-cron.yml",
            "main",
            "schedule",
        ):
            raise ValueError("expected scheduled validation on main")
        entry: dict = {"run": run.get("id"), "revision": run.get("head_sha"), "created": run.get("created_at")}
        entries.append(entry)
        if not has_attempt(run) or not isinstance(run.get("created_at"), str):
            entry["unverified"] = "invalid run identity, attempt or creation time"
            continue
        if run["id"] in seen_runs:
            entry["unverified"] = "duplicate scheduled run"
            continue
        seen_runs.add(run["id"])
        entry["run_issues"] = _run_issues(run)
        entry.update(
            workflow=run["path"],
            attempt=run["run_attempt"],
            expected_report=f"box-report-{run['id']}",
            expected_games=f"box-games-{run['id']}-{run['run_attempt']}",
            expected_details=f"box-audit-{run['id']}-{run['run_attempt']}",
        )
        try:
            ledger: Ledger = {}
            day, content, provenance = _report(run, audit, directory, ledger)
            if day in seen:
                raise ValueError("duplicate report date")
            seen.add(day)
            path = directory / f"box-{day}-{int(run['id'])}.json"
            _retain(path, content)
            manifest = {
                "run": entry["run"],
                "revision": entry["revision"],
                "created": entry["created"],
                "archive_digest": provenance["archive_digest"],
                "artifact_id": provenance["artifact_id"],
                "attempt": run["run_attempt"],
                "date": day.isoformat(),
                "report": path.name,
                "sha256": hashlib.sha256(content).hexdigest(),
            }
            # A sidecar must not match the box-*.json report glob.
            proof = directory / f"provenance-{int(run['id'])}.json"
            _retain(proof, (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode())
            paths.append(path)
            ledgers.append(ledger)
            entry.update(manifest)
            entry.update(provenance)
            if not provenance["report_complete"] or provenance["source_errors"] or provenance["input_errors"]:
                entry["incomplete"] = "incomplete report, unavailable source or invalid inputs"
        except _BAD_EVIDENCE as exc:
            entry["unverified"] = str(exc)

    result = trend(paths)
    # Missing the newest week must not leave an earlier window looking current.
    full = len(entries) == len(paths) == 4 and not audit.errors
    qualified = full and all(not entry["run_issues"] for entry in entries)
    full_details = full and all("details" in entry and entry["report_complete"] for entry in entries)
    for source, row in result.items():
        row["invalid_input_runs"] = [entry["run"] for entry in entries if source in entry.get("input_errors", {})]
        row["unverified_game_runs"] = [
            entry["run"]
            for entry in entries
            if entry.get("games", {}).get("sources", {}).get(source, {}).get("status") not in _ACCEPTED_REPLAYS
        ]
        row["review_eligible"] = (
            row["review_eligible"]
            and qualified
            and full_details
            and not row["invalid_input_runs"]
            and not row["unverified_game_runs"]
        )
        row["weeks_short"] = max(0, 4 - row["comparable_weeks"])
        row["recurring_findings"] = _recurring(ledger[source] for ledger in ledgers) if row["review_eligible"] else None
    # Historical observations remain useful even when the latest artifact is absent.
    return {
        "runs": entries,
        "unavailable": audit.errors,
        "sources": result,
        "verified_reports": len(paths),
        "missing_detail_runs": [entry["run"] for entry in entries if "details_unverified" in entry],
        "ineligible_runs": [entry["run"] for entry in entries if entry.get("run_issues") or "unverified" in entry],
        "unverified_runs": [entry["run"] for entry in entries if "unverified" in entry],
        "all_artifacts_verified": full_details and all(not row["unverified_game_runs"] for row in result.values()),
        "all_inputs_documented": full and all(not entry["input_errors"] for entry in entries),
        "verified_details": sum("details" in entry for entry in entries),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    audit = Audit()
    listing = audit.read("workflows/validation-cron.yml/runs?branch=main&event=schedule&per_page=4")
    if listing is None:
        raise SystemExit("scheduled validation listing unavailable")
    runs = json.loads(listing)["workflow_runs"]
    result = collect(runs, audit, args.directory)
    print(json.dumps(result, indent=2))
    return 0 if len(runs) == 4 and all(s["review_eligible"] for s in result["sources"].values()) else 2


if __name__ == "__main__":
    raise SystemExit(main())
