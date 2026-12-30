"""Audit the frozen December 2026 football exceptions using only local evidence.

Run python -m tools.validation.football_preflight --help for the input layout.
Exit 2 means invalid or absent evidence, 1 means review required. This audit
never authorizes a rebuild. Compare actual candidate files separately with
tools.validation.nfl_rebuild and the producer's regression suite.

Export uv.lock from DATA #228 (38f80cac5), RAW #50 (909226de8),
DB #479 (bfc10e85f) and NFL post-#161 (45494bcc). These are snapshot
references. Before execution recheck the staged trees and dependencies:
DATA must retain #259 (d71d80222) play metadata and partial-release guards.
At the R #30 stage (f5b150a), preserve text IDs and a unique athlete-season
roster. At Rates #255 (d83c2a84), verify catches and attempts including
interceptions as denominators, with null rates for zero opportunities.

The optional WAR assets reveal whether the collapse precedes replacement
adjustment. All-zero QB impact per attempt means the exported player effects
are already zero, even when attempts and receiver effects are present.
Missing effect keys and boundary variance fits both require investigation.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import re
import sys
from collections import Counter
from collections.abc import Callable
from functools import partial
from io import BytesIO
from itertools import product
from pathlib import Path
from typing import Any

import polars as pl

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

CFB_PIN = "c92bd1b6bcb9963e35c7f0682f37813a5aafc6f9"
# The archived clock audit predates the producer bump. Never relabel those measurements.
CLOCK_PIN = "19cd0973882fe07ad8503eab2823ccc18687a8b7"
# Frozen scoring audit at CLOCK_PIN, by year. Historical totals alone cannot
# detect exchanged seasons. Columns are scores, unmatched, matched but different
# and feed differences from the oracle (all five are in the 2026 control).
_SCORING_PANEL = {
    2014: (2236, 11, 13, 0),
    2015: (2260, 3, 14, 0),
    2016: (2284, 2, 15, 0),
    2017: (2201, 1, 18, 0),
    2018: (2272, 0, 19, 0),
    2019: (2245, 2, 20, 0),
    2020: (2424, 1, 27, 0),
    2021: (2421, 0, 24, 0),
    2022: (2347, 0, 9, 0),
    2023: (2346, 2, 6, 0),
    2024: (2461, 2, 3, 0),
    2025: (2448, 1, 1, 0),
    2026: (1990, 1, 1, 5),
}
NFL_PIN = "bbe42204f67dde3c7539b1e59f35090366c551ec"
# Require exact school names. For example, Texas is not Texas State.
PANEL = {
    401628396: ("Oklahoma", "South Carolina"),
    401628492: ("Ohio State", "Marshall"),
    401628504: ("Ohio State", "Iowa"),
    401628508: ("Nebraska", "Rutgers"),
    401628511: ("Illinois", "Purdue"),
    401635541: ("California", "San Diego State"),
    401636867: ("Texas State", "Arizona State"),
    401641034: ("Sam Houston", "New Mexico State"),
    401643730: ("Fresno State", "Washington State"),
    401643737: ("Utah State", "New Mexico"),
    401643783: ("Texas State", "UTSA"),
    401643813: ("Old Dominion", "Texas State"),
    401644689: ("Miami (OH)", "Kent State"),
    401644780: ("Western Michigan", "Eastern Michigan"),
    401778314: ("Minnesota", "New Mexico"),
}
PLAY_FIELDS = (
    "game_id",
    "year",
    "home",
    "away",
    "pos_team",
    "def_pos_team",
    "pos_team_score",
    "def_pos_team_score",
    "game_row_number",
    "id_play",
    "period",
    "clock_minutes",
    "clock_seconds",
    "play_type",
)
Row = dict[str, str]


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _rows(path: Path, *keys: str) -> list[Row]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        header = reader.fieldnames or []
        rows = list(reader)
    _require(bool(rows) and len(header) == len(set(header)), f"{path.name}: empty or duplicate headers")
    for row in rows:
        _require(
            None not in row and None not in row.values() and all(row[k].strip() for k in keys),
            f"{path.name}: malformed or unkeyed record",
        )
    _require(len({tuple(row[k] for k in keys) for row in rows}) == len(rows), f"{path.name}: duplicate key")
    return rows


def _count(row: Row, key: str) -> int:
    value = int(row[key])
    _require(value >= 0, f"negative {key}")
    return value


def _number(value: str) -> float:
    result = float(value)
    _require(math.isfinite(result), "nonfinite measurement")
    return result


def _lock(path: Path, expected: str) -> str:
    packages = tomllib.loads(path.read_text(encoding="utf-8-sig"))["package"]
    sources = [p["source"]["git"] for p in packages if p["name"] == "sportsdataverse"]
    _require(
        len(sources) == 1
        and bool(
            re.fullmatch(
                r"https://github\.com/sportsdataverse/sportsdataverse-py(?:\.git)?(?:\?[^#]*)?#" + expected, sources[0]
            )
        ),
        f"{path.name}: expected exactly one sportsdataverse-py lock at {expected}",
    )
    return expected


def _unique_metadata(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    data = dict(pairs)
    _require(len(data) == len(pairs), "duplicate installation metadata key")
    return data


def _installed_nfl(site_packages: Path, expected: str) -> str:
    """Check the producer environment without importing code from it or exposing its URL."""
    installs = list(site_packages.glob("sportsdataverse-*.dist-info"))
    _require(len(installs) == 1, "expected exactly one sportsdataverse installation")
    metadata = json.loads((installs[0] / "direct_url.json").read_bytes(), object_pairs_hook=_unique_metadata)
    _require(isinstance(metadata, dict), "invalid installation metadata")
    vcs = metadata.get("vcs_info", {})
    _require(
        isinstance(vcs, dict)
        and "archive_info" not in metadata
        and "dir_info" not in metadata
        and metadata.get("url")
        in (
            "https://github.com/sportsdataverse/sportsdataverse-py",
            "https://github.com/sportsdataverse/sportsdataverse-py.git",
        )
        and vcs.get("vcs") == "git",
        "unverified sportsdataverse-py installation origin",
    )
    _require(vcs.get("commit_id") == expected, f"NFL producer installation does not match {expected}")
    return expected


def _whole_number(value: object) -> bool:
    # CFBD exports signed play IDs as floats. Reject booleans, fractions and
    # floats outside the consecutive-integer range instead of rounding them.
    return type(value) is int or (isinstance(value, float) and value.is_integer() and abs(value) < 2**53)


def _score_step(kind: Any, offense: int, defense: int) -> set[str]:
    """Review only consecutive trusted observations. A conversion return can put both teams on the board."""
    flags = set()
    if max(offense, defense) > 8:
        flags.add("score_jump")
    if offense in (4, 5) or defense in (4, 5):
        flags.add("unexplained_score_step")
    if min(offense, defense) > 0 and sorted((offense, defense)) not in ([1, 6], [2, 6]):
        flags.add("both_teams_scored")
    if kind in ("Rushing Touchdown", "Passing Touchdown") and offense not in (6, 7, 8):
        flags.add("touchdown_score")
    if kind == "Field Goal Good" and (offense, defense) != (3, 0):
        flags.add("field_goal_score")
    if kind in ("Timeout", "End of Game", "End of Half", "End of Period") and (offense or defense):
        flags.add("administrative_score_change")
    if kind == "Pass Incompletion" and max(offense, defense) > 0:
        flags.add("incomplete_pass_score")
    return flags


def _score_path(summary: Row, plays: list[dict[str, Any]], samples: dict[str, list[int]] | None = None) -> set[str]:
    """Trace the frozen CFB scoreboard by school, even when possession flips.

    Corrections and combined conversion rows need review. Never infer credits from
    a gap, or assume the team in possession scored on a defensive return.
    """
    game = int(summary["game_id"])
    home, away = PANEL[game]
    limits = {home: _count(summary, "home_score"), away: _count(summary, "away_score")}
    prior = {home: 0, away: 0}
    prior_row: int | None = 0
    flags = set()
    for play in plays:
        possession = play["pos_team"]
        scores = {possession: play["pos_team_score"], play["def_pos_team"]: play["def_pos_team_score"]}
        offensive_td = play["play_type"] in ("Rushing Touchdown", "Passing Touchdown")
        ordinal = play["game_row_number"]
        if (
            scores.keys() != limits.keys()
            or (play["home"], play["away"]) != (home, away)
            or play["game_id"] != game
            or play["year"] != int(summary["season"])
            or any(type(score) is not int or score < 0 for score in scores.values())
        ):
            prior_row = None
            if offensive_td:
                flags.add("touchdown_unverified")
            continue
        if any(scores[team] > limits[team] for team in limits):
            flags.add("score_above_final")
        if any(scores[team] < prior[team] for team in limits):
            flags.add("score_reversal")
        if _whole_number(ordinal) and prior_row is not None and ordinal == prior_row + 1:
            other = play["def_pos_team"]
            findings = _score_step(
                play["play_type"], scores[possession] - prior[possession], scores[other] - prior[other]
            )
            flags.update(findings)
            if samples is not None:
                for reason in sorted(findings):
                    examples = samples.setdefault(reason, [])
                    if len(examples) < 3:
                        examples.append(int(ordinal))
        elif offensive_td:
            flags.add("touchdown_unverified")
        prior, prior_row = scores, int(ordinal) if _whole_number(ordinal) else None
    return flags


def _sequence(summary: Row, frame: pl.DataFrame, *, samples: dict[str, list[int]] | None = None) -> list[str]:
    """Test necessary conditions only. Even contiguous row numbers can hide upstream omissions."""
    flags: set[str] = set()
    # The frozen panel has one 2025 exception. A season swap preserves the
    # overall set of years, even for the game with no CFBD rows.
    if summary["season"] != ("2025" if summary["game_id"] == "401778314" else "2024"):
        flags.add("season_identity")
    if frame.height != _count(summary, "cfbd_r_rows"):
        flags.add("row_count")
    if not frame.height:
        return sorted(flags | {"no_plays"})
    plays = frame.sort("game_row_number").to_dicts()
    flags.update(_score_path(summary, plays, samples))
    last_period = int(summary["last_period"])
    periods = {p["period"] for p in plays}
    if periods != set(range(1, last_period + 1)):
        flags.add("period_coverage")
    ids = {p["id_play"] for p in plays}
    if len(ids) != len(plays) or not all(map(_whole_number, ids)):
        flags.add("play_ids")
    previous = (0, 0)
    final = {}
    end = []
    for n, p in enumerate(plays, 1):
        if p["game_id"] != int(summary["game_id"]):
            flags.add("game_identity")
        if not _whole_number(p["game_row_number"]) or p["game_row_number"] != n:
            flags.add("ordinal")
        h, a = p["home"], p["away"]
        if (
            not h
            or not a
            or (h, a) != PANEL[int(summary["game_id"])]
            or p["year"] != int(summary["season"])
            or not summary["home_team"].startswith(f"{h} ")
            or not summary["away_team"].startswith(f"{a} ")
            or {h, a} != {p["pos_team"], p["def_pos_team"]}
        ):
            flags.add("team_identity")
        final = {p["pos_team"]: p["pos_team_score"], p["def_pos_team"]: p["def_pos_team_score"]}
        if any(type(score) is not int or score < 0 for score in final.values()):
            flags.add("score")
        q, m, s = p["period"], p["clock_minutes"], p["clock_seconds"]
        if not all(map(_whole_number, (q, m, s))) or not (
            1 <= q <= last_period and 0 <= m <= 15 and 0 <= s < 60 and m * 60 + s <= 900
        ):
            flags.add("clock")
        else:
            order = (q, -m * 60 - s)
            if order < previous:
                flags.add("out_of_order")
            previous = order
        if n > 1 and (h, a) != (plays[0]["home"], plays[0]["away"]):
            flags.add("team_identity")
        if not isinstance(p["play_type"], str) or not p["play_type"].strip():
            flags.add("missing_type")
        if p["play_type"] == "End of Game":
            end.append(n)
    if len(end) > 1:
        flags.add("multiple_end_markers")
    if end != [len(plays)] or plays[-1]["period"] != last_period:
        flags.add("end_marker")
    if final != {plays[-1]["home"]: _count(summary, "home_score"), plays[-1]["away"]: _count(summary, "away_score")}:
        flags.add("final_score")
    return sorted(flags)


def _coverage(csv_file: Path, directory: Path) -> dict[str, Any]:
    records = _rows(csv_file, "game_id")
    panel = {int(r["game_id"]): r for r in records}
    _require(len(panel) == len(records), "duplicate CFB game")
    _require(
        set(panel) == set(PANEL) and {int(r["season"]) for r in panel.values()} == {2024, 2025}, "CFB panel incomplete"
    )
    results = {}
    examples: dict[str, dict[str, list[int]]] = {}
    for year in (2024, 2025):
        games = [g for g, r in panel.items() if int(r["season"]) == year]
        frame = (
            pl.scan_parquet(directory / f"play_by_play_{year}.parquet")
            .filter(pl.col("game_id").is_in(games))
            .select(*PLAY_FIELDS)
            .collect()
        )
        for game in sorted(games):
            row = panel[game]
            _require(
                row["status"] == "STATUS_FINAL"
                and row["summary_teams_score_ok"] == "True"
                and row["final_flag"] == "true"
                and 4 <= int(row["last_period"]) <= 20
                and all(_count(row, k) == 0 for k in ("summary_plays", "raw_drive_plays", "final_plays")),
                f"{game}: expected confirmed final with no ESPN plays",
            )
            samples: dict[str, list[int]] = {}
            results[str(game)] = _sequence(row, frame.filter(pl.col("game_id") == game), samples=samples)
            if samples:
                examples[str(game)] = samples
    return {
        "games": results,
        "scoring_step_rows": examples,
        "needs_source_confirmation": len(results),
        "flags": dict(Counter(f for flags in results.values() for f in flags)),
    }


def _effects(directory: Path, row: Row) -> dict[str, Any]:
    """Locate the collapse upstream of replacement adjustment, without a refit."""
    asset = directory / f"nfl_player_war_{int(row['year'])}.parquet"
    data = asset.read_bytes()
    _require(
        hashlib.sha256(data).hexdigest() == row["published_sha256"].removeprefix("sha256:"),
        f"{asset.name}: published digest mismatch",
    )
    frame = pl.read_parquet(BytesIO(data))
    _require(
        frame["season"].dtype.is_integer()
        and frame["season"].unique().to_list() == [int(row["year"])]
        and frame["position"].dtype == frame["player_id"].dtype == pl.String
        and frame["position"].null_count() == 0
        and frame["position"].str.strip_chars().ne("").all()
        and frame["player_id"].null_count() == 0
        and frame["player_id"].str.strip_chars().ne("").all()
        and all(frame[k].eq(frame[k].str.strip_chars()).all() for k in ("player_id", "position"))
        and frame["player_id"].n_unique() == frame.height,
        f"{asset.name}: invalid player-season identity",
    )
    paired = _count(row, "matched_players")
    _require(frame.height >= paired, f"{asset.name}: fewer players than matched pairs")
    qbs = frame.filter(pl.col("position") == "QB")
    part = row["component"]
    war, effect = part + "_war", part + "_ipa"
    _require(all(frame[k].dtype.is_numeric() for k in (war, effect)), "non-numeric WAR evidence")
    _require(
        qbs.height == _count(row, "group_paired") and qbs[war].to_list() == [0.0] * qbs.height,
        "QB panel disagrees with WAR report",
    )
    attempts = qbs["pass_attempts"]
    _require(
        attempts.dtype.is_integer() and attempts.null_count() == 0 and (attempts >= 0).all() and (attempts > 0).any(),
        f"{asset.name}: missing or invalid QB opportunities",
    )
    _require(qbs[effect].is_finite().sum() == qbs.height, "missing QB effects")
    comparison = frame.filter(pl.col("position") != "QB")[war]
    _require(comparison.is_finite().sum() == len(comparison), "incomplete non-QB WAR comparison")
    other = comparison.abs().max()
    _require(isinstance(other, (int, float)) and math.isfinite(other), "missing non-QB WAR comparison")
    return {
        "max_abs_qb_ipa": qbs[effect].abs().max(),
        "unpaired_players": frame.height - paired,
        "active_qbs_with_nonzero_effect": ((attempts > 0) & (qbs[effect] != 0)).sum(),
        "pass_attempts": sum(attempts.to_list()),
        "qbs_with_attempts": (attempts > 0).sum(),
        "non_qb_max_abs_war": other,
    }


def _war(path: Path, assets: Path | None = None) -> dict[str, Any]:
    rows = _rows(path, "year", "component", "group")
    keys = {(int(r["year"]), r["component"], r["group"]) for r in rows}
    _require(
        keys == set(product(range(2006, 2027), ("air", "yac", "rush"), ("QB", "other"))) and len(keys) == len(rows),
        "incomplete WAR comparison grid",
    )
    collapsed = []
    all_zero = []
    zero_count_changes = []
    # The three components describe the same matched players each season.
    groups: dict[tuple[int, str], int] = {}
    matched: dict[int, int] = {}
    for row in rows:
        year = int(row["year"])
        paired = _count(row, "group_paired")
        total = _count(row, "matched_players")
        before, after = (_number(row[f"{side}_abs_max"]) for side in ("previous", "current"))
        _require(0 < paired <= total and min(before, after) >= 0, "invalid WAR sample")
        _require(
            matched.setdefault(year, total) == total and groups.setdefault((year, row["group"]), paired) == paired,
            f"inconsistent WAR sample in {year}",
        )
        for side, value in (("previous", before), ("current", after)):
            zeros = _count(row, side + "_zero")
            _require(zeros <= paired and (zeros == paired) == (value == 0), "inconsistent WAR zeros")
        # Changes in totals do not identify which individual players moved to or from zero.
        if int(row["previous_zero"]) != int(row["current_zero"]):
            zero_count_changes.append(
                {
                    "year": year,
                    "component": row["component"],
                    "group": row["group"],
                    "paired": paired,
                    "previous_zero": int(row["previous_zero"]),
                    "current_zero": int(row["current_zero"]),
                }
            )
        if after == 0:
            all_zero.append(
                {"year": int(row["year"]), "group": row["group"], "component": row["component"], "previous_max": before}
            )
        # A 0.5 win movement is the saved movers report's diagnostic cutoff.
        if after == 0 and before >= 0.5:
            collapsed.append(
                {
                    "year": int(row["year"]),
                    "component": row["component"],
                    "group": row["group"],
                    "players": paired,
                    "previous_max": before,
                    "max_mover": row["max_mover"],
                }
            )
            if assets is not None and row["group"] == "QB":
                collapsed[-1]["effects"] = _effects(assets, row)
    for year, total in matched.items():
        _require(groups[year, "QB"] + groups[year, "other"] == total, f"incomplete WAR groups in {year}")
    return {
        "collapsed": collapsed,
        "groups": len(rows),
        "all_zero": all_zero,
        "zero_count_changes": zero_count_changes,
    }


def _parity(directory: Path) -> dict[str, Any]:
    warnings = _rows(directory / "parity-warnings.csv", "year", "metric")
    missing = []
    below = []
    for row in warnings:
        year = int(row["year"])
        paired = _count(row, "paired")
        if paired == 0:
            _require(
                not row["correlation"] and row["metric"] == "cp" and _count(row, "oracle_finite") == 0,
                "unexpected unpaired warning",
            )
            missing.append(year)
        else:
            correlation = _number(row["correlation"])
            _require(
                -1 <= correlation < 0.99
                and paired <= _count(row, "oracle_finite")
                and bool(row["game"])
                and _number(row["max_difference"]) >= 0,
                "invalid correlation warning",
            )
            below.append(
                {
                    "year": year,
                    "metric": row["metric"],
                    "correlation": correlation,
                    "game": row["game"],
                    "play": _count(row, "play"),
                }
            )
    cases = _rows(directory / "cases.csv", "game_id", "play_id", "category")
    exceptions = []
    placeholders = 0
    _require(len({(r["game_id"], int(r["play_id"])) for r in cases}) == len(cases), "duplicate source play")
    for row in cases:
        if row["category"] in {"review_placeholder", "review_placeholder_oracle_missing"}:
            stats = json.loads(row["raw_ids_and_stat_codes"])
            _require(
                isinstance(stats, list)
                and any(isinstance(pair, list) and len(pair) == 2 and pair[1] is not None for pair in stats),
                "review placeholder without source stats",
            )
            placeholders += 1
        else:
            exceptions.append({k: row[k] for k in ("game_id", "play_id", "category", "recommendation")})
    _require(
        sorted(missing) == list(range(1999, 2006))
        and len(below) == 13
        and len(exceptions) == 7
        and placeholders == 129,
        "NFL frozen warning or play panel changed",
    )
    return {
        "no_cp_oracle": missing,
        "below_floor": below,
        "preserve_structured_stats": placeholders,
        "source_exceptions": exceptions,
    }


def _clocks(path: Path) -> dict[str, Any]:
    rows = _rows(path, "year")
    _require({r["year"] for r in rows} == {str(y) for y in _SCORING_PANEL}, "incomplete scoring seasons")
    history: Counter[str] = Counter()
    control: dict[str, int] = {}
    for row in rows:
        year = int(row["year"])
        counts = {
            k: _count(row, k)
            for k in (
                "scoring",
                "matched",
                "unmatched",
                "exact_after",
                "matched_different",
                "oracle_feed_diff",
                "oracle_exact",
                "oracle_diff",
                "oracle_unavailable",
            )
        }
        panel = (counts["scoring"], counts["unmatched"], counts["matched_different"], counts["oracle_feed_diff"])
        _require(
            row["sdv_py"] == CLOCK_PIN
            and panel == _SCORING_PANEL[year]
            and counts["oracle_unavailable"] == counts["unmatched"]
            and counts["oracle_diff"] == counts["matched_different"] + counts["oracle_feed_diff"]
            and counts["scoring"] > 0
            and counts["matched"] + counts["unmatched"] == counts["scoring"]
            and counts["matched_different"] + counts["exact_after"] == counts["matched"]
            and counts["oracle_diff"] + counts["oracle_exact"] + counts["oracle_unavailable"] == counts["scoring"]
            and all(
                _count(row, k) == 0
                for k in ("strict_failures", "worse", "oracle_worse", "moved_end_markers", "missing_game_feed")
            ),
            f"scoring regression or inconsistent evidence in {year}",
        )
        if year == 2026:
            control = counts
        else:
            history.update(counts)
    _require(
        history["scoring"] == 27945
        and history["exact_after"] == 27751
        and history["unmatched"] == 25
        and history["oracle_feed_diff"] == 0
        and control["scoring"] == 1990
        and control["exact_after"] == 1988
        and control["oracle_feed_diff"] == 5,
        "scoring exception baseline changed",
    )
    return {"history": dict(history), "control_2026": control}


# The frozen 2014-26 non-scoring control. Never apply these counts to a new
# release without reviewing its play keys and clock source separately.
_CLOCK_BINS = ("matched", "unpaired", "early", "late", "over_30", "ordered_out")
_NON_SCORING_PANEL = {
    2014: (40782, 2584, 380, 3971, 50, 106),
    2015: (41146, 2595, 523, 4552, 33, 56),
    2016: (40726, 2581, 525, 4305, 56, 94),
    2017: (40433, 2618, 585, 4437, 65, 115),
    2018: (39997, 2744, 423, 4695, 55, 149),
    2019: (40291, 2624, 506, 5627, 65, 149),
    2020: (40351, 2756, 482, 5069, 36, 116),
    2021: (42415, 2942, 540, 5465, 33, 101),
    2022: (42104, 2865, 425, 5435, 24, 63),
    2023: (42425, 6701, 489, 4870, 20, 39),
    2024: (41974, 6756, 217, 3108, 7, 19),
    2025: (41269, 6726, 14, 54, 0, 0),
    2026: (33973, 5412, 17, 81, 0, 0),
}


def _non_scoring(path: Path) -> dict[str, Any]:
    rows = _rows(path, "year", "category")
    totals: Counter[str] = Counter()
    by_year: dict[int, Counter[str]] = {}
    seasons = set(range(2014, 2027))
    categories = {"field_goal", "kickoff", "no_play", "pass", "punt", "qb_kneel", "qb_spike", "run", "unpaired"}
    expected = set(product(seasons, categories))
    # Keep the rare observed bins. Dropping them or merging them into other
    # categories can preserve the grand total while changing the audit.
    expected.update({(2015, "unknown"), (2021, "extra_point"), (2025, "extra_point"), (2026, "extra_point")})
    for row in rows:
        year = int(row["year"])
        _require(year in seasons and str(year) == row["year"], "unsupported non-scoring year")
        size = _count(row, "rows")
        same, early, late = (_count(row, k) for k in ("same", "early", "late"))
        unpaired = row["category"] == "unpaired"
        _require(
            size > 0
            and same + early + late == (0 if unpaired else size)
            and late == sum(_count(row, k) for k in ("ordered_out", "over_30", "within_30")),
            "inconsistent non-scoring counts",
        )
        bucket = "unpaired" if unpaired else "matched"
        totals[bucket] += size
        counts = by_year.setdefault(year, Counter())
        counts[bucket] += size
        counts.update({k: _count(row, k) for k in _CLOCK_BINS[2:]})
        totals["control_late" if year == 2026 else "historical_late"] += late
    _require({(int(r["year"]), r["category"]) for r in rows} == expected, "incomplete non-scoring panel")
    _require(totals["matched"] == 527886 and totals["unpaired"] == 49904, "non-scoring sample changed")
    for year, baseline in _NON_SCORING_PANEL.items():
        for key, value in zip(_CLOCK_BINS, baseline, strict=True):
            _require(by_year[year][key] == value, f"non-scoring {key} changed in {year}")
    return {**totals, "by_season": {str(year): dict(by_year[year]) for year in sorted(by_year)}}


def _rating(values: list[str]) -> bool:
    """Independently cross-check the producer's one-decimal passer rating tolerance."""
    _require(len(values) in (7, 8), "unknown passing layout")
    completions, attempts = map(int, values[0].split("/"))
    yards, td, interceptions = int(values[1]), int(values[3]), int(values[4])
    _require(
        0 <= td <= completions <= attempts and 0 <= interceptions <= attempts - completions, "invalid passing counts"
    )
    terms = (
        (
            (completions / attempts - 0.3) * 5,
            (yards / attempts - 3) / 4,
            td / attempts * 20,
            2.375 - interceptions / attempts * 25,
        )
        if attempts
        else ()
    )
    expected = sum(max(0, min(v, 2.375)) for v in terms) * 100 / 6
    return abs(expected - _number(values[-1])) < 0.11


def _ratings(path: Path) -> dict[str, int]:
    standard = [
        "completions/passingAttempts",
        "passingYards",
        "yardsPerPassAttempt",
        "passingTouchdowns",
        "interceptions",
        "sacks-sackYardsLost",
        "adjQBR",
        "QBRating",
    ]
    positional = [f"stat_{i}" for i in range(1, 8)]
    frame = (
        pl.scan_parquet(path)
        .filter(pl.col("category") == "passing")
        .select("game_id", "athlete_id", "season", *standard, *positional)
        .collect()
    )
    _require(frame.height == 625 and frame.unique(["game_id", "athlete_id"]).height == 625, "2013 panel changed")
    counts: Counter[str] = Counter()
    for row in frame.iter_rows(named=True):
        seven = row["stat_1"] is not None
        _require(int(row["season"]) == 2013 and seven == (row["QBRating"] is None), "unknown passing layout")
        layout = "seven" if seven else "eight"
        counts[layout] += 1
        if not _rating([row[k] for k in (positional if seven else standard)]):
            counts[layout + "_invalid"] += 1
    _require(
        counts == {"seven": 23, "eight": 602, "seven_invalid": 17, "eight_invalid": 569}, "rating evidence changed"
    )
    return dict(counts)


def assess(
    evidence: Path,
    *,
    cfbd: Path | None = None,
    clocks: Path | None = None,
    locks: Path | None = None,
    passers: Path | None = None,
    war_assets: Path | None = None,
    nfl_install: Path | None = None,
) -> dict[str, Any]:
    """Keep valid observations visible when another check lacks usable inputs."""
    nfl = evidence / "nfl"
    tasks: dict[str, Callable[[], Any]] = {
        "cfb_coverage": lambda: _coverage(evidence / "cfb-alternatives.csv", cfbd or evidence / "cfbd"),
        "nfl_parity": lambda: _parity(nfl),
        "nfl_war": lambda: _war(nfl / "war-components.csv", war_assets),
        "nfl_scoring": lambda: _clocks((clocks or evidence / "scoring-clocks") / "seasons.csv"),
        "nfl_non_scoring": lambda: _non_scoring(nfl / "non-scoring-clocks.csv"),
        "nfl_ratings": lambda: _ratings(passers or nfl / "player_box_2013.parquet"),
    }
    for name in ("cfb-data", "cfb-raw", "sdv-db", "nfl-data"):
        tasks[name + "_pin"] = partial(
            _lock, (locks or evidence / "locks") / (name + ".lock"), NFL_PIN if name == "nfl-data" else CFB_PIN
        )
    if nfl_install is not None:
        tasks["nfl_installed_pin"] = partial(_installed_nfl, nfl_install, NFL_PIN)
    checks = {}
    errors = {}
    for key, run in tasks.items():
        try:
            checks[key] = run()
        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            AttributeError,
            csv.Error,
            pl.exceptions.PolarsError,
            pl.exceptions.PanicException,
        ) as exc:
            errors[key] = f"{type(exc).__name__}: {exc}"
    return {
        "status": "invalid" if errors else "review",
        "checks": checks,
        "errors": errors,
        "outstanding": [
            "CFB: confirm sources, DATA #259 contract, R #30 and Rates #255 stage, basketball uploads and explicit start.",
            "CFB: preserve old baseline, verify backup digests and enforce the 40-hour stop.",
            "NFL: after CFB and separate approval, verify installed revisions and compare candidate files.",
            "NFL: protect 2005-08 source text. Check fumbles, legacy spots, regulation endings and the 2026 control.",
            "NFL: reconcile exceptions with boxes and inspect fitted variance before attributing WAR changes.",
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--evidence",
        type=Path,
        required=True,
        help="Directory with cfb-alternatives.csv and nfl/{war-components,cases,parity-warnings,non-scoring-clocks}.csv",
    )
    parser.add_argument("--cfbd", type=Path, help="Directory with play_by_play_{2024,2025}.parquet")
    parser.add_argument("--clocks", type=Path, help="Directory with seasons.csv")
    parser.add_argument("--passers", type=Path, help="Original player_box_2013.parquet")
    parser.add_argument("--locks", type=Path, help="Exported {cfb-data,cfb-raw,sdv-db,nfl-data}.lock files")
    parser.add_argument(
        "--war-assets", type=Path, help="Directory with published nfl_player_war_YEAR.parquet for collapsed QB groups"
    )
    parser.add_argument(
        "--nfl-install",
        type=Path,
        help="Optional producer site-packages directory for the NFL installed revision check",
    )
    report = assess(**vars(parser.parse_args()))
    print(json.dumps(report, indent=2, allow_nan=False))
    return 2 if report["errors"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
