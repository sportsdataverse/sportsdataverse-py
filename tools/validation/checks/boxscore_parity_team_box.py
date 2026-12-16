"""CFB published team box: its ``first_downs`` against ESPN's, on the floors ``boxscore_parity`` measured.

``boxscore_parity`` aggregates the play-by-play itself, so it cannot see a defect between the plays and the
team box (``create_box_score`` -> the ``espn_cfb_adv_team`` release). This check grades the released column.
It shares the rule (``football.box._first_down_counts``), the oracle and the ``first_downs`` floors with
``boxscore_parity``: the box total is the play count, so one floor per season serves both.

Runs on the ``cfb_pbp`` dataset and reads ``cfb/adv_team/parquet/adv_team_*.parquet`` under
``SDV_VALIDATION_DATA_ROOT``, next to the play-by-play. The rate is graded over the team-games that join ESPN's,
so the joined share is held to the ``games`` floors as well: a season, games or keys that went missing fire.

``first_downs`` joined the box in 2026-12 and the files built before lack it. While no file has it that is one
INFO finding (the rebuild has not run), and from ``_REBUILD_BY`` on a WARN: columns lost from every file after
the rebuild look the same. Once some files have it, each one that does not is a WARN.
"""

from __future__ import annotations

import glob
import json
import os
import re
from datetime import date

import polars as pl

from sportsdataverse.validation.findings import CheckContext, Finding, Severity
from tools.validation.checks.boxscore_parity import (
    DEFAULT_TOLERANCE_PP,
    GAMES_KEY,
    GAMES_TOLERANCE_PP,
    floor_path,
    oracle_path,
)

DATASET = "cfb_pbp"
_PARTS = ("passing_first_downs", "rushing_first_downs", "penalty_first_downs")
#: The release must carry the columns by this date; a missing set is then a WARN, not "not rebuilt yet".
_REBUILD_BY = date(2027, 2, 1)
_GLOB = "${SDV_VALIDATION_DATA_ROOT}/cfb/adv_team/parquet/adv_team_*.parquet"

c = pl.col


def team_boxes() -> tuple[pl.DataFrame, list[int], bool]:
    """The released team boxes that carry ``first_downs``, the seasons of the files that do not, and whether any does.

    Returns:
        ``(box, without, has_columns)``: one row per ``(game_id, team_id)`` with ``season``, ``first_downs`` and its three
        parts as Int64 (empty when no file has them), the seasons of the files lacking any of them, and True when
        some file, empty or not, has them all.
    """
    need = ("first_downs", *_PARTS)
    frames, without = [], []
    for path in sorted(glob.glob(os.path.expandvars(_GLOB))):
        season = int(re.findall(r"\d{4}", os.path.basename(path))[-1])
        if not set(need) <= set(pl.read_parquet_schema(path)):
            without.append(season)
            continue
        frame = pl.read_parquet(path, columns=["game_id", "pos_team_id", *need])
        frames.append(frame.select(c("game_id", "pos_team_id", *need).cast(pl.Int64), season=pl.lit(season)))
    keys = {"game_id": pl.Int64, "team_id": pl.Int64, **dict.fromkeys(need, pl.Int64), "season": pl.Int32}
    box = pl.concat(frames).rename({"pos_team_id": "team_id"}) if frames else pl.DataFrame(schema=keys)
    return box, without, bool(frames)


def _today() -> date:
    return date.today()


def measure(box: pl.DataFrame, oracle: pl.DataFrame) -> pl.DataFrame:
    """Per ESPN season, the share of its team-games the box joins and how often the two totals are equal.

    Args:
        box: The frame :func:`team_boxes` returns.
        oracle: ESPN's team box (``boxscore_parity.oracle_path``).

    Returns:
        One row per oracle season: ``season``, ``games_pct`` (team-games the box carries under that same season)
        and ``exact_pct`` (of those ESPN has a first-down count for; null when there is none).
    """
    ours = box.unique(["game_id", "team_id"], keep="first", maintain_order=True).select(
        "game_id", "team_id", "first_downs", box_season=c("season").cast(pl.Int64)
    )
    both = oracle.select("game_id", "team_id", "season", "espn_first_downs").join(
        ours, on=["game_id", "team_id"], how="left"
    )
    joined = (c("box_season") == c("season")).fill_null(False)
    graded = joined & c("espn_first_downs").is_not_null()
    same = (c("first_downs") == c("espn_first_downs")).fill_null(False)
    return (
        both.group_by("season")
        .agg(games_pct=100.0 * joined.mean(), exact_pct=100.0 * same.filter(graded).mean())
        .sort("season")
    )


def _row_faults(box: pl.DataFrame) -> list[tuple[int, str]]:
    """``(season, what is wrong)`` for team-games that repeat or whose parts do not add up to the total."""
    parts_add_up = (pl.sum_horizontal(_PARTS, ignore_nulls=False) == c("first_downs")).fill_null(False)
    per = box.group_by("season").agg(
        repeated=pl.len() - pl.struct("game_id", "team_id").n_unique(), bad_sum=(~parts_add_up).sum()
    )
    faults = []
    for row in per.sort("season").to_dicts():
        if row["repeated"]:
            faults.append((row["season"], f"repeats {row['repeated']:,} team-games"))
        if row["bad_sum"]:
            faults.append((row["season"], f"first_downs is not the sum of its parts in {row['bad_sum']:,} team-games"))
    return faults


def run(dataset: str, frame: pl.DataFrame, ctx: CheckContext) -> list[Finding]:
    """Report seasons whose released ``first_downs`` fell below the play-by-play's own floors.

    Args:
        dataset: Registered dataset name; only ``cfb_pbp`` is graded.
        frame: The play-by-play under validation (unused: the released box is read from the data root).
        ctx: Check context (``boxscore_parity_tolerance_pp`` and ``boxscore_parity_games_tolerance_pp``
            override the default tolerances).

    Returns:
        A WARN per floored season whose joined share or ESPN match is below floor minus tolerance, per season
        with repeated team-games or parts that do not add up, and per file without the columns while others
        have them. When no file can be graded, one finding alone: INFO while the release is not rebuilt yet,
        else WARN.

    Example:
        Grade the released boxes::

            from tools.validation.checks import boxscore_parity_team_box
            from tools.validation.registry import resolve

            frame, ctx = resolve("cfb_pbp")
            for f in boxscore_parity_team_box.run("cfb_pbp", frame, ctx):
                print(f.message)
    """
    if dataset != DATASET:
        return []

    def finding(message: str, severity: Severity = Severity.WARN, **kw: object) -> Finding:
        judged = severity is Severity.WARN
        return Finding("boxscore_parity_team_box", severity, ctx.domain, dataset, message, needs_judgment=judged, **kw)

    box, without, has_columns = team_boxes()
    if without and not has_columns:
        severity = Severity.INFO if _today() < _REBUILD_BY else Severity.WARN
        return [finding("team box first_downs not graded: no released adv_team file carries it", severity)]
    if box.is_empty():
        return [finding("team box first_downs not graded: no adv_team rows under the data root")]

    def at(season: int, metric: str) -> dict:
        return {"stat": "first_downs", "season": season, "metric": metric}

    findings = [
        finding(f"team box {season} carries no first_downs, others do", locator=at(season, "missing"))
        for season in without
    ]
    findings += [
        finding(f"team box {season} {fault}", locator=at(season, "team_box")) for season, fault in _row_faults(box)
    ]
    snapshot = json.loads(floor_path(DATASET).read_text(encoding="utf-8"))
    exact_tol = ctx.thresholds.get("boxscore_parity_tolerance_pp", DEFAULT_TOLERANCE_PP)
    games_tol = ctx.thresholds.get("boxscore_parity_games_tolerance_pp", GAMES_TOLERANCE_PP)
    grades = (
        ("games_pct", snapshot[GAMES_KEY], games_tol, "joins"),
        ("exact_pct", snapshot["floors"]["first_downs"], exact_tol, "first_downs equals ESPN's in"),
    )
    for row in measure(box, pl.read_parquet(oracle_path(DATASET))).to_dicts():
        season = row["season"]
        if season in without:
            continue  # reported above
        for metric, floors, tol, what in grades:
            floor, value = floors.get(str(season)), row[metric] or 0.0
            if floor is None or value >= floor - tol:
                continue
            message = (
                f"team box {what} {value:.1f}% of ESPN's {season} team-games vs floor {floor:.1f}% (tolerance {tol}pp)"
            )
            findings.append(finding(message, locator=at(season, metric), expected=floor, actual=round(value, 2)))
    return findings
