"""CFB published team box: its ``first_downs`` against ESPN's, on the floors ``boxscore_parity`` measured.

``boxscore_parity`` aggregates the play-by-play itself, so it cannot see a defect between the plays and the
team box (``create_box_score`` -> the ``espn_cfb_adv_team`` release). This check grades the released column.
It shares the rule (``football.box._first_down_counts``), the oracle and the ``first_downs`` floors with
``boxscore_parity``: the box total is the play count, so one floor per season serves both.

Runs on the ``cfb_pbp`` dataset and reads ``cfb/adv_team/parquet/adv_team_*.parquet`` under
``SDV_VALIDATION_DATA_ROOT``, next to the play-by-play. The rate is graded over the team-games that join ESPN's,
so the joined share is held to the ``games`` floors as well: a season, games or keys that went missing fire.

``first_downs`` joined the box in 2026-12. A team box reaches the release from the stored ``json/final`` games, so
it lacks the columns until cfbfastR-cfb-raw reprocesses the game and cfbfastR-cfb-data rebuilds the season; games
parsed since carry them at once. Until ``_REPROCESSED_BY`` such rows are one INFO finding and their season's ESPN
match is not graded; from that date each such season is a WARN, so columns lost later do not read as "not yet".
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
#: Every released game must carry the columns by this date (see the module docstring).
_REPROCESSED_BY = date(2027, 2, 1)
_GLOB = "${SDV_VALIDATION_DATA_ROOT}/cfb/adv_team/parquet/adv_team_*.parquet"

c = pl.col


def team_boxes() -> pl.DataFrame:
    """Every released team box: ``game_id``, ``team_id``, ``first_downs``, its three parts (Int64) and ``season``.

    Returns:
        One row per released row; a column a file lacks is null on its rows. Empty when there is no file.
    """
    need = ("first_downs", *_PARTS)
    schema = {"game_id": pl.Int64, "team_id": pl.Int64, **dict.fromkeys(need, pl.Int64), "season": pl.Int64}
    frames = [pl.DataFrame(schema=schema)]
    for path in sorted(glob.glob(os.path.expandvars(_GLOB))):
        have = pl.read_parquet_schema(path)
        season = int(re.findall(r"\d{4}", os.path.basename(path))[-1])
        frame = pl.read_parquet(path, columns=["game_id", "pos_team_id", *(col for col in need if col in have)])
        frame = frame.rename({"pos_team_id": "team_id"}).with_columns(
            *(pl.lit(None).alias(col) for col in need if col not in have), season=pl.lit(season)
        )
        frames.append(frame.select(c(list(schema)).cast(pl.Int64)))
    return pl.concat(frames)


def _unbuilt() -> pl.Expr:
    """A row without any of the four columns: its game was parsed before they existed."""
    return pl.all_horizontal(c("first_downs", *_PARTS).is_null())


def _today() -> date:
    return date.today()


def measure(box: pl.DataFrame, oracle: pl.DataFrame) -> pl.DataFrame:
    """Per ESPN season, the share of its team-games the box joins and how often the two totals are equal.

    Args:
        box: The frame :func:`team_boxes` returns.
        oracle: ESPN's team box (``boxscore_parity.oracle_path``).

    Returns:
        One row per oracle season: ``season``, ``games_pct`` (team-games the box carries under that same season)
        and ``exact_pct`` (of those, the ones whose total is ESPN's; null when none joins).
    """
    ours = box.unique(["game_id", "team_id"], keep="first", maintain_order=True).select(
        "game_id", "team_id", "first_downs", box_season="season"
    )
    both = oracle.select("game_id", "team_id", "season", "espn_first_downs").join(
        ours, on=["game_id", "team_id"], how="left"
    )
    joined = (c("box_season") == c("season")).fill_null(False)
    same = (c("first_downs") == c("espn_first_downs")).fill_null(False)
    return (
        both.group_by("season")
        .agg(games_pct=100.0 * joined.mean(), exact_pct=100.0 * same.filter(joined).mean())
        .sort("season")
    )


def _row_faults(box: pl.DataFrame) -> list[tuple[int, str]]:
    """``(season, what is wrong)`` for team-games that repeat or whose parts do not add up to the total."""
    parts_add_up = (pl.sum_horizontal(_PARTS, ignore_nulls=False) == c("first_downs")).fill_null(False)
    per = box.group_by("season").agg(
        repeated=pl.len() - pl.struct("game_id", "team_id").n_unique(), bad_sum=(~parts_add_up & ~_unbuilt()).sum()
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
        A WARN per floored season whose joined share or ESPN match is below floor minus tolerance, and per season
        with repeated team-games or parts that do not add up; one WARN alone when there is no team box at all.
        Rows that predate the columns: one INFO before ``_REPROCESSED_BY``, a WARN per season from then on.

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

    def at(season: int, metric: str) -> dict:
        return {"stat": "first_downs", "season": season, "metric": metric}

    box = team_boxes()
    if box.is_empty():
        return [finding("team box first_downs not graded: no adv_team rows under the data root")]
    unbuilt = dict(box.filter(_unbuilt()).group_by("season").len().sort("season").rows())
    if unbuilt and _today() < _REPROCESSED_BY:
        what = f"{sum(unbuilt.values()):,} team-games in {len(unbuilt)} seasons predate the column"
        findings = [finding(f"team box first_downs: {what}", Severity.INFO)]
    else:
        findings = [
            finding(f"team box {season} has {n:,} team-games without first_downs", locator=at(season, "missing"))
            for season, n in unbuilt.items()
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
        for metric, floors, tol, what in grades:
            floor, value = floors.get(str(season)), row[metric] or 0.0
            unready = metric == "exact_pct" and season in unbuilt  # reported above
            if floor is None or unready or value >= floor - tol:
                continue
            message = (
                f"team box {what} {value:.1f}% of ESPN's {season} team-games vs floor {floor:.1f}% (tolerance {tol}pp)"
            )
            findings.append(finding(message, locator=at(season, metric), expected=floor, actual=round(value, 2)))
    return findings
