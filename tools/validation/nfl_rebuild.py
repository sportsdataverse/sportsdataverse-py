"""Record the NFL producer's installed revision and review differences between two season files.

Run ``python -m tools.validation.nfl_rebuild --help`` with the producer's
interpreter. A release stamp abbreviates the sdv-py revision to eight
characters. Only a capture from the actual build environment records the
full pin. This tool never fetches, writes or republishes release data.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
from collections import Counter
from importlib import metadata
from io import BytesIO
from pathlib import Path
from typing import Any, TypeGuard

import polars as pl

_KEYS = ["game_id", "play_id"]
_PUNT = "sportsdataverse/nfl/models/punt_data.parquet"
# These are the only punt-table bytes with the 606-play sample exceptions.
_APPROVED_PUNT = "1325157d400287936768171243565cbf4d00aa084511e5ad17f1c3248d75bb3c"

# polars panics on some damaged files, and a panic is not an Exception
_BAD_INPUT = (
    ValueError,
    KeyError,
    OSError,
    metadata.PackageNotFoundError,
    pl.exceptions.PolarsError,
    pl.exceptions.PanicException,
)


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate provenance field")
    return fields


def _stamp(pins: Any) -> str:
    if not isinstance(pins, dict):
        raise ValueError("Expected a pin record")
    for key in ("sdv_py", "producer", "raw"):
        if not isinstance(pins.get(key), str) or not re.fullmatch(r"[0-9a-f]{40}", pins[key]):
            raise ValueError(f"Expected a full Git revision for {key}")
    if pins.get("punt_sha256") != _APPROVED_PUNT:
        raise ValueError("Review the 606-play punt limits before evaluating a new table")
    rev = pins.get("schema_rev")
    if type(rev) is not int or rev < 1:
        raise ValueError("Expected a positive schema revision")
    if not isinstance(pins.get("version"), str) or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)+", pins["version"]):
        raise ValueError("Missing or unsupported installed version")
    return f"{pins['version']}+{pins['sdv_py'][:8]}.{rev}"


def capture(producer: str, raw: str, schema_rev: int) -> dict[str, Any]:
    """Read PEP 610 provenance from the installed wheel rather than resolving a moving branch."""
    dist = metadata.distribution("sportsdataverse")
    direct = json.loads(dist.read_text("direct_url.json") or "{}", object_pairs_hook=_unique_fields)
    if not isinstance(direct, dict) or "archive_info" in direct or "dir_info" in direct:
        raise ValueError("Ambiguous installation origin")
    vcs = direct.get("vcs_info")
    repo = "https://github.com/sportsdataverse/sportsdataverse-py"
    if not isinstance(vcs, dict) or vcs.get("vcs") != "git" or direct.get("url") not in (repo, repo + ".git"):
        raise ValueError("Expected the producer's Git installation of sportsdataverse")
    pins = {
        "sdv_py": vcs.get("commit_id"),
        "version": dist.version,
        "schema_rev": schema_rev,
        "producer": producer,
        "raw": raw,
        "punt_sha256": hashlib.sha256(Path(str(dist.locate_file(_PUNT))).read_bytes()).hexdigest(),
    }
    pins["processing_version"] = _stamp(pins)
    return pins


def _positions(frame: pl.DataFrame) -> dict[tuple[str, int], int]:
    keys = frame.select(_KEYS)
    if any(keys.null_count().row(0)) or keys.is_duplicated().any():
        raise ValueError("Missing or repeated game_id/play_id")
    return {key: pos for pos, key in enumerate(keys.iter_rows())}


def play_differences(before: pl.DataFrame, after: pl.DataFrame) -> list[dict[str, Any]]:
    """Compare all columns by play key, recording order changes independently of value changes."""
    if list(before.schema.items()) != list(after.schema.items()):
        raise ValueError("Column order, names or types differ. Review the schema before comparing plays.")
    old = _positions(before)
    new = _positions(after)
    shared = [key for key in old if key in new]
    old_rows = [old[key] for key in shared]
    new_rows = [new[key] for key in shared]
    changed: dict[int, dict[str, list[str]]] = {}
    # Compare one column at a time so two wide season files need no full-width join.
    for col in before.columns:
        left = before[col].gather(old_rows)
        right = after[col].gather(new_rows)
        differs = left.ne_missing(right)
        if left.dtype.is_float():
            differs |= (1 / left).ne_missing(1 / right)  # -0.0 equals 0.0, their reciprocals don't
        for i in differs.arg_true():
            # A list cell comes back as a Series, whose repr leaves out the middle.
            changed.setdefault(i, {})[col] = [
                repr(v.to_list() if isinstance(v, pl.Series) else v) for v in (left[i], right[i])
            ]
    rows = []
    for i, key in enumerate(shared):
        if i in changed or old[key] != new[key]:
            rows.append(
                dict(game_id=key[0], play_id=key[1], before=old[key], after=new[key], changes=changed.get(i, {}))
            )
    for key in sorted(old.keys() ^ new.keys()):
        rows.append(dict(game_id=key[0], play_id=key[1], before=old.get(key), after=new.get(key)))
    return rows


def _game_changes(plays: list[dict[str, Any]]) -> dict[str, Any]:
    """Separate coverage loss from edits and positional shifts, keeping the original play detail."""
    games: dict[str, Counter[str]] = {}
    fields: dict[str, Counter[str]] = {}
    for play in plays:
        counts = games.setdefault(play["game_id"], Counter())
        if play["before"] is None:
            counts["added"] += 1
        elif play["after"] is None:
            counts["removed"] += 1
        elif play["changes"]:
            counts["edited"] += 1
            for column, (old, new) in play["changes"].items():
                # These are repr strings. A literal text value "None" includes its quotes.
                kind = "lost" if new == "None" else "filled" if old == "None" else "changed"
                fields.setdefault(column, Counter())[kind] += 1
        else:
            counts["position_only"] += 1
    return {"games": games, "fields": fields}


_IDENTITY = ("week", "season_type", "home_team", "away_team", "posteam", "defteam")
_CLOCKS = ("quarter_seconds_remaining", "half_seconds_remaining", "game_seconds_remaining")
_MODEL_LIMITS: dict[str, tuple[float, float] | None] = {
    "wp": (0, 1),
    "xpass": (0, 1),
    "fg_make_prob": (0, 1),
    "cpoe": (-100, 100),
    "epa": None,
}


def _game_key(game: str, season: int, source: str) -> tuple[int, str, str]:
    match = re.fullmatch(rf"{season}_(0[1-9]|1[0-9]|2[0-2])_([A-Z]+)_([A-Z]+)", game)
    if not match or match[2] == match[3]:
        raise ValueError(f"{source}: missing game ID or game key inconsistent with {season}")
    return int(match[1]), match[2], match[3]


def _whole(value: Any) -> TypeGuard[int | float]:
    return type(value) is int or (type(value) is float and value.is_integer())


def _regular_season(season: int, week: int) -> bool:
    """The NFL release panel spans the 2021 move to an 18-week regular season."""
    return week <= (18 if season >= 2021 else 17)


def _clock_issues(row: dict[str, Any], season: int, week: int) -> list[str]:
    """Normalize regulation and overtime clocks to seconds left in the period, including both boundary values."""
    issues = []
    raw_period = row.get("qtr")
    period = int(raw_period) if raw_period is not None and _whole(raw_period) else 0
    regular = _regular_season(season, week)
    valid = period >= 1 and (not regular or period <= 5)
    if not valid:
        issues.append("qtr")
    if valid and period > 4 and not any(key in row for key in _CLOCKS):
        issues.append("missing_overtime_clock")
    remaining = set()
    for key, length in zip(_CLOCKS, (1, 2, 4), strict=True):
        if key not in row:
            continue
        value = row[key]
        if not _whole(value) or value < 0:
            issues.append(key)
        elif valid and period <= 4:
            seconds = value - (length - 1 - (period - 1) % length) * 900
            if not 0 <= seconds <= 900:
                issues.append(key)
            else:
                remaining.add(seconds)
        elif valid:
            # In overtime all three release clocks restart at the period boundary.
            # Postseason periods still allow 15 minutes, including multiple OTs.
            maximum = 600 if regular and season >= 2017 else 900
            if value > maximum:
                issues.append(key)
            else:
                remaining.add(value)
        elif value > length * 900 or (length == 1 and regular and season >= 2017 and value > 600):
            issues.append(key)
    if len(remaining) > 1:
        issues.append("clock_disagreement")
    return issues


def _valid_model(key: str, value: Any) -> bool:
    limits = _MODEL_LIMITS[key]
    return type(value) in (int, float) and math.isfinite(value) and (limits is None or limits[0] <= value <= limits[1])


_SNAP_FLAGS = ("shotgun", "no_huddle", "qb_dropback", "success")
_SNAP_FIELDS = ("down", "ydstogo", "yardline_100", "fixed_drive")


def _snap_issues(row: dict[str, Any]) -> list[str]:
    """Check supplied scrimmage context without requiring all columns on historical projections."""
    if row.get("play_type") not in ("pass", "run", "qb_kneel", "qb_spike"):
        return []
    issues = []
    for key in _SNAP_FLAGS:
        if key in row and (type(row[key]) not in (int, float) or row[key] not in (0, 1)):
            issues.append(key)
    if "success" in row and "success" not in issues and "epa" in row:
        if row["epa"] is None:
            issues.append("missing_success_epa")
        elif _valid_model("epa", row["epa"]) and row["success"] != int(row["epa"] > 0):
            issues.append("success_epa_disagreement")
    down, distance, spot = row.get("down"), row.get("ydstogo"), row.get("yardline_100")
    if "fixed_drive" in row and (not _whole(row["fixed_drive"]) or row["fixed_drive"] < 1):
        issues.append("fixed_drive")
    if "down" in row:
        # Two-point plays have a null down and zero distance in the model file.
        if down is None:
            if _whole(distance) and distance > 0:
                issues.append("missing_snap_down")
        elif not _whole(down) or not 1 <= down <= 4:
            issues.append("down")
    if "ydstogo" in row and (not _whole(distance) or distance < 0 or (down is not None and distance == 0)):
        issues.append("ydstogo")
    if "yardline_100" in row:
        if not _whole(spot) or not 1 <= spot <= 99:
            issues.append("yardline_100")
        elif _whole(distance) and distance > spot:
            issues.append("distance_beyond_goal")
    return issues


_Findings = dict[tuple[str, int], set[str]]


def _clock_coverage(row: dict[str, Any], issues: list[str]) -> tuple[str, str]:
    """Count corroborating clocks without treating an omitted column as an invalid value."""
    if "qtr" in issues or "qtr" not in row:
        return "unknown_period", "unverified"
    period = "regulation" if row["qtr"] <= 4 else "overtime"
    present = [k for k in _CLOCKS if k in row]
    if not present:
        return period, "no_clock_columns"
    if all(row[k] is None for k in present):
        return period, "all_missing"
    if "clock_disagreement" in issues:
        return period, "conflict"
    usable = sum(k not in issues for k in present)
    if not usable:
        return period, "invalid"
    if usable < len(present):
        return period, "partial"
    return period, "single_source" if usable == 1 else "corroborated"


def _clock_windows(frame: pl.DataFrame, gaps: list[dict[str, Any]], season: int) -> None:
    """Play IDs order source records, not necessarily game time. Never backfill a clock."""
    if not gaps:
        return
    missing = {(r["game_id"], r["play_id"]): r for r in gaps}
    games = {g for g, _ in missing}
    clocks = [k for k in _CLOCKS if k in frame]
    panel = frame.filter(pl.col("game_id").is_in(list(games))).select(*_KEYS, "qtr", *clocks).sort(*_KEYS)
    for group in panel.partition_by("game_id"):
        rows = group.to_dicts()
        game = rows[0]["game_id"]
        week = int(game.split("_")[1])
        i = 0
        while i < len(rows):
            if (game, rows[i]["play_id"]) not in missing:
                i += 1
                continue
            start = i
            while i < len(rows) and (game, rows[i]["play_id"]) in missing:
                i += 1
            edges = [rows[start - 1] if start else None, rows[i] if i < len(rows) else None]
            observed = [e for e in edges if e is not None]
            periods = {r["qtr"] for r in rows[start:i]}
            if any(_clock_coverage(r, _clock_issues(r, season, week))[1] != "corroborated" for r in observed):
                state = "unverified_edge"
            elif len(periods) != 1 or any(e["qtr"] not in periods for e in observed):
                state = "different_period"
            elif len(observed) != 2:
                state = "open_edge"
            else:
                change = observed[1][clocks[0]] - observed[0][clocks[0]]
                state = "increasing" if change > 0 else "decreasing" if change < 0 else "same_clock"
            for r in rows[start:i]:
                missing[game, r["play_id"]]["window"] = dict(
                    state=state,
                    rows=i - start,
                    previous=edges[0] and edges[0]["play_id"],
                    following=edges[1] and edges[1]["play_id"],
                )


def _quality(frame: pl.DataFrame, season: int, source: str, *, findings: _Findings | None = None) -> dict[str, Any]:
    """Inspect each file on its own so two identical bad values cannot establish parity."""
    columns = (*_IDENTITY, "qtr", "play_type", *_SNAP_FIELDS, *_SNAP_FLAGS, *_CLOCKS, *_MODEL_LIMITS)
    selected = [key for key in columns if key in frame]
    keys = {game: _game_key(game or "", season, source) for game in frame["game_id"].unique()}
    counts: Counter[str] = Counter()
    affected: Counter[str] = Counter()
    examples: dict[str, list[dict[str, Any]]] = {}
    models = [key for key in _MODEL_LIMITS if key in frame]
    observed: Counter[str] = Counter()
    with_wp: set[str] = set()
    clock_counts: dict[str, Counter[str]] = {}
    missing_clocks: list[dict[str, Any]] = []
    overtime = 0
    overtime_wp: dict[str, Counter[str]] = {}
    for row in frame.select(*_KEYS, *selected).iter_rows(named=True):
        game = row["game_id"]
        week, away, home = keys[game]
        issues = _snap_issues(row)
        for key, expected in (("home_team", home), ("away_team", away)):
            if key in row and row[key] != expected:
                issues.append(key)
        if "week" in row and (not _whole(row["week"]) or row["week"] != week):
            issues.append("week")
        phase = "REG" if _regular_season(season, week) else "POST"
        if "season_type" in row and row["season_type"] != phase:
            issues.append("season_type")
        offense, defense = row.get("posteam"), row.get("defteam")
        for key in ("posteam", "defteam"):
            if row.get(key) is not None and row[key] not in (away, home):
                issues.append(key)
        if offense is not None and offense == defense:
            issues.append("same_side")
        if "qtr" in row or any(key in row for key in _CLOCKS):
            issues.extend(_clock_issues(row, season, week))
            if "qtr" not in issues and row["qtr"] > 4:
                overtime += 1
                coverage = overtime_wp.setdefault(game, Counter())
                kind = row.get("play_type")
                if "play_type" not in row or (kind is not None and (not isinstance(kind, str) or not kind.strip())):
                    coverage["unclassified"] += 1
                    issues.append("overtime_play_type")
                elif kind is None:
                    # Captured end-of-game markers carry neither a play type nor a model score.
                    coverage["unclassified"] += 1
                elif row.get("wp") is None:
                    coverage["missing"] += 1
                    issues.append("missing_overtime_wp")
                else:
                    coverage["scored" if _valid_model("wp", row["wp"]) else "invalid"] += 1
        period, coverage_state = _clock_coverage(row, issues)
        clock_counts.setdefault(period, Counter())[coverage_state] += 1
        if coverage_state == "all_missing":
            missing_clocks.append(
                dict(
                    game_id=game,
                    play_id=row["play_id"],
                    qtr=row["qtr"],
                    has_play_type=isinstance(row.get("play_type"), str) and bool(row["play_type"].strip()),
                )
            )
        for key in models:
            value = row[key]
            if value is None:
                continue  # Many models score only eligible plays.
            if not _valid_model(key, value):
                issues.append(key)
            else:
                observed[key] += 1
                if key == "wp":
                    with_wp.add(game)
        if issues:
            affected[game] += 1
            if findings is not None:
                findings[game, row["play_id"]] = set(issues)
        for issue in issues:
            counts[issue] += 1
            sample = examples.setdefault(issue, [])
            if len(sample) < 3:
                sample.append({k: row[k] for k in _KEYS})
    _clock_windows(frame, missing_clocks, season)
    return {
        "absent_columns": [key for key in columns if key not in frame],
        "valid_model_values": {key: observed[key] for key in models},
        "clock_coverage": clock_counts,
        "missing_clocks": sorted(missing_clocks, key=lambda item: (item["game_id"], item["play_id"])),
        "overtime_rows": overtime,
        "overtime_wp": overtime_wp,
        "no_valid_overtime_wp": sorted(game for game, data in overtime_wp.items() if not data["scored"]),
        "no_valid_wp": sorted(keys.keys() - with_wp),
        "issues": counts,
        "affected_games": affected,
        "examples": examples,
    }


def _model_changes(left: pl.DataFrame, right: pl.DataFrame, plays: list[dict]) -> dict:
    """Locate retained model changes with recorded context. No attribution is inferred."""
    fields = (*_CLOCKS, "qtr", "posteam", "defteam", "down", "ydstogo", "yardline_100", "play_type")
    result: dict[str, dict] = {}
    for play in plays:
        if play["before"] is None or play["after"] is None:
            continue
        changed = play["changes"]
        for key in _MODEL_LIMITS:
            if key not in changed:
                continue
            entry = result.setdefault(key, dict(counts=Counter(), examples=[]))
            a = left[key][play["before"]]
            b = right[key][play["after"]]
            if any(x is not None and not _valid_model(key, x) for x in (a, b)):
                state = "invalid"
            elif a is None or b is None:
                state = "lost" if b is None else "filled"
            else:
                state = "higher" if b > a else "lower" if b < a else "representation"
            entry["counts"][state] += 1
            if state not in ("higher", "lower"):
                continue
            delta = b - a
            if not math.isfinite(delta):
                entry["counts"]["unrepresentable_delta"] += 1
                continue
            context = [name for name in fields if name in changed]
            item = dict(
                game_id=play["game_id"],
                play_id=play["play_id"],
                before=a,
                after=b,
                delta=delta,
                changed_context=context,
            )
            entry["examples"].append(item)
            entry["examples"].sort(key=lambda r: (-abs(r["delta"]), r["game_id"], r["play_id"]))
            del entry["examples"][5:]
    return result


def _issue_transitions(before: _Findings, after: _Findings, plays: list[dict[str, Any]]) -> dict[str, Any]:
    """Track failed checks by actual play. A check may stop firing if its input becomes ineligible."""
    added = {(p["game_id"], p["play_id"]) for p in plays if p["before"] is None}
    removed = {(p["game_id"], p["play_id"]) for p in plays if p["after"] is None}
    counts: dict[str, Counter[str]] = {}
    samples: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for key in sorted(before.keys() | after.keys()):
        prior = before.get(key, set())
        current = after.get(key, set())
        for issue in sorted(prior | current):
            if issue in prior and issue in current:
                state = "persistent"
            elif issue in prior:
                state = "play_removed" if key in removed else "no_longer_flagged"
            else:
                state = "play_added" if key in added else "newly_flagged"
            counts.setdefault(issue, Counter())[state] += 1
            examples = samples.setdefault(issue, {}).setdefault(state, [])
            if len(examples) < 3:
                examples.append({"game_id": key[0], "play_id": key[1]})
    return {"counts": counts, "examples": samples}


def _coverage(left: pl.DataFrame, right: pl.DataFrame, season: int, expected_games: Path | None) -> dict[str, Any]:
    previous = Counter(left["game_id"].to_list())
    current = Counter(right["game_id"].to_list())
    coverage: dict[str, Any] = {
        "games": [len(previous), len(current)],
        "removed": sorted(previous.keys() - current.keys()),
        "added": sorted(current.keys() - previous.keys()),
        "changed_counts": {
            game: [previous[game], current[game]]
            for game in sorted(previous.keys() & current.keys())
            if previous[game] != current[game]
        },
        "schedule": None,
    }
    if expected_games is not None:
        raw = expected_games.read_bytes()
        games = raw.decode("utf-8-sig").splitlines()
        if not games or len(games) != len(set(games)):
            raise ValueError("Empty or duplicate expected game list")
        for game in games:
            _game_key(game, season, "schedule")
        coverage["schedule"] = {
            "sha256": hashlib.sha256(raw).hexdigest(),
            "count": len(games),
            "missing": sorted(set(games) - current.keys()),
            "unexpected": sorted(current.keys() - set(games)),
        }
    return coverage


def compare(before: Path, after: Path, stamp: str, *, expected_games: Path | None = None) -> dict[str, Any]:
    """Compare one rebuilt season against its predecessor and reject stale or mixed inputs."""
    if not stamp:
        raise ValueError("A processing stamp is required")
    # One read per file: the digest, metadata and rows describe the same bytes even if the file is replaced meanwhile.
    old, new = before.read_bytes(), after.read_bytes()
    left_meta, right_meta = (pl.read_parquet_metadata(BytesIO(data)) for data in (old, new))
    if right_meta.get("processing_version") != stamp:
        raise ValueError(f"Candidate is not stamped {stamp}")
    season = right_meta.get("season")
    if not season or season != left_meta.get("season") or not left_meta.get("processing_version"):
        raise ValueError("Expected two stamped releases of the same season")
    left, right = pl.read_parquet(BytesIO(old)), pl.read_parquet(BytesIO(new))
    for name, frame in (("before", left), ("after", right)):
        if not {"season", *_KEYS}.issubset(frame.columns):
            raise ValueError(f"{name}: missing a season or play identity column")
        if not frame.schema["season"].is_integer() or frame["season"].unique().to_list() != [int(season)]:
            raise ValueError(f"{name}: missing rows or season values inconsistent with the metadata")
        if frame.schema["game_id"] != pl.String or not frame.schema["play_id"].is_integer():
            raise ValueError(f"{name}: expected NFL game strings and integer play IDs")
    prior: _Findings = {}
    current: _Findings = {}
    quality = {
        "before": _quality(left, int(season), "before", findings=prior),
        "after": _quality(right, int(season), "after", findings=current),
    }
    coverage = _coverage(left, right, int(season), expected_games)
    schedule = coverage["schedule"] or {}
    schedule_gap = bool(schedule.get("missing") or schedule.get("unexpected"))
    plays = play_differences(left, right)
    return {
        "after_stamp": stamp,
        "season": int(season),
        "before_stamp": left_meta["processing_version"],
        "before_sha256": hashlib.sha256(old).hexdigest(),
        "after_sha256": hashlib.sha256(new).hexdigest(),
        "row_counts": [left.height, right.height],
        "coverage": coverage,
        "quality": quality,
        "issue_transitions": _issue_transitions(prior, current, plays),
        "model_changes": _model_changes(left, right, plays),
        "review_required": bool(plays)
        or schedule_gap
        or any(row["issues"] or row["no_valid_wp"] or row["no_valid_overtime_wp"] for row in quality.values()),
        "summary": _game_changes(plays),
        "plays": plays,
    }


def _read_pins(path: Path) -> dict[str, Any]:
    pins = json.loads(path.read_text(encoding="utf-8-sig"), object_pairs_hook=_unique_fields)
    if not isinstance(pins, dict) or pins.get("processing_version") != _stamp(pins):
        raise ValueError("Inconsistent pin record")
    return pins


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest="command")
    pin = commands.add_parser("pin", help="Capture from the producer's active environment before processing")
    pin.add_argument("--producer", required=True, help="Full nfl-data revision")
    pin.add_argument("--raw", required=True, help="Full nfl-raw revision")
    pin.add_argument("--schema-rev", type=int, required=True)
    diff = commands.add_parser("compare", help="Review one season with the previously captured pins")
    diff.add_argument("pins", type=Path)
    diff.add_argument("before", type=Path)
    diff.add_argument("after", type=Path)
    diff.add_argument("--after-pins", type=Path, help="Require a matching full pin capture after processing")
    diff.add_argument("--expected-games", type=Path, help="Independent final game IDs, one per line")
    args = parser.parse_args()
    try:
        if args.command == "pin":
            print(json.dumps(capture(args.producer, args.raw, args.schema_rev), indent=2))
            return 0
        pins = _read_pins(args.pins)
        if args.after_pins is not None:
            if args.after_pins.samefile(args.pins):
                raise ValueError("Expected separate pin captures")
            if _read_pins(args.after_pins) != pins:
                raise ValueError("Producer pins changed during processing")
        report = {"pins": pins, "pins_rechecked": args.after_pins is not None}
        report.update(compare(args.before, args.after, pins["processing_version"], expected_games=args.expected_games))
    except _BAD_INPUT as exc:
        parser.error(str(exc))  # exit 2: 1 means that review is required
    print(json.dumps(report, indent=2))
    return int(bool(report["review_required"]))


if __name__ == "__main__":
    raise SystemExit(main())
