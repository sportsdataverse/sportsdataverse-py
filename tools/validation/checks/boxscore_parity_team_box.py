"""CFB published team box: its ``first_downs`` against ESPN's, on the floors ``boxscore_parity`` measured.

``boxscore_parity`` aggregates the play-by-play itself, so it cannot see a defect between the plays and the
team box (``create_box_score`` -> the ``espn_cfb_adv_team`` release). This check grades the released column.
It shares the rule (``football.box._first_down_counts``), the oracle and the ``first_downs`` floors with
``boxscore_parity``: the box total is the play count, so one floor per season serves both.

Runs on the ``cfb_pbp`` dataset and reads ``cfb/adv_team/parquet/adv_team_*.parquet`` under
``SDV_VALIDATION_DATA_ROOT``, next to the play-by-play. ``first_downs`` joined the box in 2026-12: files built
before carry no such column, which is one INFO finding while no file has it (the rebuild has not run) and a
WARN per season once some do.
"""

from __future__ import annotations

import glob
import json
import os
import re

import polars as pl

from sportsdataverse.validation.findings import CheckContext, Finding, Severity
from tools.validation.checks.boxscore_parity import DEFAULT_TOLERANCE_PP, floor_path, oracle_path

DATASET = "cfb_pbp"
_PARTS = ("passing_first_downs", "rushing_first_downs", "penalty_first_downs")
_GLOB = "${SDV_VALIDATION_DATA_ROOT}/cfb/adv_team/parquet/adv_team_*.parquet"

c = pl.col


def team_boxes() -> tuple[pl.DataFrame, list[int]]:
    """The released team boxes that carry ``first_downs``, and the seasons of the files that do not.

    Returns:
        ``(box, without)``: one row per ``(game_id, team_id)`` with ``season``, ``first_downs`` and its three
        parts as Int64 (empty when no file has the columns), and the seasons of the files lacking any of them.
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
    return box, without


def measure(box: pl.DataFrame, oracle: pl.DataFrame) -> pl.DataFrame:
    """Per season, how often the released total equals ESPN's and how often its parts fail to add up.

    Args:
        box: The frame :func:`team_boxes` returns.
        oracle: ESPN's team box (``boxscore_parity.oracle_path``).

    Returns:
        ``season``, ``n`` (team-games with ESPN's count), ``exact_pct`` and ``bad_sum`` (team-games whose
        passing, rushing and penalty parts do not add up to ``first_downs``; a null counts as bad).
    """
    parts_add_up = (pl.sum_horizontal(_PARTS, ignore_nulls=False) == c("first_downs")).fill_null(False)
    sums = box.group_by("season").agg(bad_sum=(~parts_add_up).sum())
    espn = oracle.select("game_id", "team_id", "espn_first_downs").drop_nulls()
    exact = (
        box.join(espn, on=["game_id", "team_id"], how="inner")
        .group_by("season")
        .agg(n=pl.len(), exact_pct=100.0 * (c("first_downs") == c("espn_first_downs")).fill_null(False).mean())
    )
    return sums.join(exact, on="season", how="left").sort("season")


def run(dataset: str, frame: pl.DataFrame, ctx: CheckContext) -> list[Finding]:
    """Report seasons whose released ``first_downs`` fell below the play-by-play's own floor.

    Args:
        dataset: Registered dataset name; only ``cfb_pbp`` is graded.
        frame: The play-by-play under validation (unused: the released box is read from the data root).
        ctx: Check context (``boxscore_parity_tolerance_pp`` overrides the default tolerance).

    Returns:
        A WARN per season below floor minus tolerance, with parts that do not add up, with nothing measured
        or without the columns while other seasons have them; one WARN when no team box is under the data
        root; one INFO when no released file carries the columns yet.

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

    def finding(severity: Severity, message: str, **kw: object) -> Finding:
        judged = severity is Severity.WARN
        return Finding("boxscore_parity_team_box", severity, ctx.domain, dataset, message, needs_judgment=judged, **kw)

    box, without = team_boxes()
    if box.is_empty():
        if without:
            return [finding(Severity.INFO, "team box first_downs not graded: no released adv_team file carries it yet")]
        return [finding(Severity.WARN, "team box first_downs not graded: no adv_team rows under the data root")]
    floors = json.loads(floor_path(DATASET).read_text(encoding="utf-8"))["floors"]["first_downs"]
    tol = ctx.thresholds.get("boxscore_parity_tolerance_pp", DEFAULT_TOLERANCE_PP)
    rows = {r["season"]: r for r in measure(box, pl.read_parquet(oracle_path(DATASET))).to_dicts()}
    findings = []
    for season in without:
        at = {"stat": "first_downs", "season": season, "metric": "missing"}
        findings.append(finding(Severity.WARN, f"team box {season} carries no first_downs, others do", locator=at))
    for season, row in rows.items():
        at = {"stat": "first_downs", "season": season, "metric": "team_box"}
        if row["bad_sum"]:
            message = f"team box first_downs is not the sum of its parts in {row['bad_sum']:,} team-games of {season}"
            findings.append(finding(Severity.WARN, message, locator=at))
        floor, value = floors.get(str(season)), row["exact_pct"]
        if floor is None or (value is not None and value >= floor - tol):
            continue
        got = "joined none of ESPN's" if value is None else f"matches ESPN in {value:.1f}% of"
        message = f"team box first_downs {got} {season} team-games vs floor {floor:.1f}% (tolerance {tol}pp)"
        actual = None if value is None else round(value, 2)
        findings.append(finding(Severity.WARN, message, locator=at, expected=round(floor, 2), actual=actual))
    return findings
