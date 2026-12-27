"""Do our football models miss in runs from one play to the next? (ACC-2026-0201, item 3.2)

Expected points and win probability score each play on its own. If either is right given everything that has
happened, its next change cannot be foreseen: the average of the next change is zero whatever the last one was.
So the correlation of one play's change with the next is a test of the model, not of momentum. A positive
correlation means the model is slow (it leaves out something that persists, such as which team is better); a
negative one means it overreacts, or that noise in one play's estimate is given back on the next.

This is not the correlation of (outcome minus prediction). Every play of a game shares one result, and every
play before a score shares that score, so those errors run together for any model, a perfect one included.
That shared outcome matters for a different reason, the size of a standard error, and is measured apart below.

Rule, written before any number below was computed
--------------------------------------------------
* **Data.** The published plays, ``load_nfl_model_pbp`` and ``load_cfb_pbp``, seasons 2016 to 2025, regulation
  quarters only. Rows that are not plays (quarter ends, timeouts) are dropped, so they cannot pad a series with
  zeros. Nothing is fitted and nothing is tuned.
* **Three series per league**, from the home team's side: the published expected points added; the change in
  win probability from the start of one play to the start of the next, without the point spread; and the same
  with the point spread.
* **Measure.** The correlation of a change with the change ``k`` plays later in the same game, ``k`` = 1 to 5,
  about zero rather than about the sample mean, since zero is what a correct model promises. Ranges are 95%
  and treat the game, not the play, as the unit.
* **Verdict, per series.** It "runs together" if at lag 1 the correlation is at least 0.05 in size, its range
  leaves out zero, and at least eight of the ten seasons have its sign. At 0.05 the variance of a sum of plays is
  about 10% off what independent plays would give, which is where a standard error starts to be visibly wrong.
* **Also reported, not part of the verdict:** lag 1 inside a drive and across a change of drive, and how many
  times too small a variance is when plays are counted as independent (the design effect), for the average
  expected points added and for the win probability's squared error.
* **Limits known in advance.** Some of these seasons are in the models' training data, which can only make the
  errors look smaller. The feeds can hold a play out of order, which adds a negative correlation.

Result, 2026-12-26: expected points does not run together in either league; win probability does in both, and the
sign is negative. Correlation of a play's change with the next, 2,761 NFL and 8,576 college games:

==================  ================  ================  ===============  =================
series              NFL lag 1         NFL lag 2         college lag 1    college lag 2
==================  ================  ================  ===============  =================
expected points     -0.000 +- 0.003   +0.004 +- 0.003   -0.017 +- 0.001  -0.006 +- 0.002
win prob.           -0.079 +- 0.005   -0.025 +- 0.004   -0.076 +- 0.003  -0.033 +- 0.003
win prob., spread   -0.065 +- 0.004   -0.029 +- 0.004   -0.054 +- 0.004  -0.021 +- 0.004
==================  ================  ================  ===============  =================

(+- is half the 95% range.) All four win probability series are negative in all ten seasons. College expected points
is too small to count (0.017 against 0.05), though its sign is the same every season.

* **In use:** a standard error for expected points added per play can treat plays as independent (the variance is off
  by a factor of 1.07 in the NFL and 0.93 in college). One for win probability's squared error cannot: plays of a
  game share its result, and the variance is 84 to 114 times what independent plays would give. Count games there,
  never plays.
* **Win probability gives back part of its last move.** If all of that were noise in single estimates, the noise would
  be about 0.7 to 1.1 points of win probability a play, on a typical move of 3 to 4 points (2019 and 2023). That is an
  upper reading, since other faults give the same sign. It fits what we already say about win probability added:
  noise in the estimate is magnified by taking differences.
* Looked at after scoring, on 2019 and 2023 only, not part of the rule: it is not only kickoffs and conversions (three
  runs or passes in a row still give -0.05 to -0.14), and not only bad rows (pairs that swing 20 points one way and
  20 back are 5% to 28% of it). It sits in the larger moves; among moves under 5 points the sign turns slightly
  positive. Nor is it plays out of order: in the 749 college games of 2022 whose clock never runs backward it is
  -0.074 (all games that season: -0.086).

Nothing is refitted here. A smoother win probability model would be a separate study with its own rule.

Usage::

    uv run python tools/models/football_error_runs/measure.py --league nfl
    uv run python tools/models/football_error_runs/measure.py --league cfb
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import polars as pl

from sportsdataverse.cfb import load_cfb_pbp
from sportsdataverse.nfl import load_nfl_model_pbp

HERE = Path(__file__).resolve().parent
SEASONS = tuple(range(2016, 2026))
LAGS = (1, 2, 3, 4, 5)
SERIES = ("epa", "wp", "wp_spread")
MIN_CORR = 0.05
MIN_SEASONS = 8
KEEP = ["season", "game", "drive", "epa", "wp_home", "wp_spread_home", "home_result"]


def nfl_plays(season: int) -> pl.DataFrame:
    """The NFL's published plays in the common columns, in feed order."""
    margin = pl.col("home_score") - pl.col("away_score")
    return (
        load_nfl_model_pbp([season])
        .filter(pl.col("play_type").is_not_null() & (pl.col("qtr") <= 4))
        .sort("game_id", "order_sequence")
        .select(
            season=pl.lit(season),
            game=pl.col("game_id").cast(pl.String),
            drive=pl.col("fixed_drive").cast(pl.Float64),
            epa=pl.when(pl.col("posteam") == pl.col("home_team"))
            .then(pl.col("epa"))
            .when(pl.col("posteam") == pl.col("away_team"))
            .then(-pl.col("epa")),
            wp_home=pl.col("home_wp"),
            wp_spread_home=pl.col("vegas_home_wp"),
            home_result=(margin.sign() + 1) / 2,
        )
    )


def cfb_plays(season: int) -> pl.DataFrame:
    """College football's published plays in the common columns, in game order."""
    margin = pl.col("homeFinalScore") - pl.col("awayFinalScore")
    return (
        load_cfb_pbp([season])
        .filter(~pl.col("type.text").is_in(["Timeout", "Unknown"]) & (pl.col("period") <= 4))
        .sort("game_id", "game_play_number")
        .select(
            season=pl.lit(season),
            game=pl.col("game_id").cast(pl.String),
            drive=pl.col("drive.id").cast(pl.Float64),
            epa=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col("EPA"))
            .otherwise(-pl.col("EPA")),
            wp_home=pl.col("home_wp_before_naive"),
            wp_spread_home=pl.col("home_wp_before"),
            home_result=(margin.sign() + 1) / 2,
        )
    )


def with_changes(plays: pl.DataFrame) -> pl.DataFrame:
    """Add the win probability changes to the start of the next play of the game."""
    return plays.with_columns(
        wp=pl.col("wp_home").shift(-1).over("game") - pl.col("wp_home"),
        wp_spread=pl.col("wp_spread_home").shift(-1).over("game") - pl.col("wp_spread_home"),
    )


def _ratio(pairs: pl.DataFrame) -> dict[str, float]:
    """Sum of ``num`` over sum of ``den`` with its error, one row per game."""
    r = pairs["num"].sum() / pairs["den"].sum()
    se = ((pairs["num"] - r * pairs["den"]) ** 2).sum() ** 0.5 / pairs["den"].sum()
    return {"r": r, "se": se, "low": r - 1.96 * se, "high": r + 1.96 * se}


def correlation(plays: pl.DataFrame, series: str, lag: int, same_drive: bool | None = None) -> dict[str, float]:
    """Correlation about zero of a change with the one ``lag`` plays later in the game, games as the unit."""
    now, later = pl.col(series), pl.col(series).shift(-lag).over("game")
    pairs = plays.select("game", now=now, later=later, same=pl.col("drive") == pl.col("drive").shift(-lag).over("game"))
    if same_drive is not None:
        pairs = pairs.filter(pl.col("same") == same_drive)
    return _ratio(
        pairs.drop_nulls(["now", "later"])
        .group_by("game")
        .agg(num=(pl.col("now") * pl.col("later")).sum(), den=(pl.col("now") ** 2 + pl.col("later") ** 2).sum() / 2)
    )


def design_effect(plays: pl.DataFrame, value: pl.Expr) -> float:
    """Variance of the mean of ``value`` with whole games as the unit, over that with plays as the unit."""
    d = plays.select("game", v=value).drop_nulls()
    centered = d.with_columns(pl.col("v") - pl.col("v").mean())
    return (centered.group_by("game").agg(pl.col("v").sum())["v"] ** 2).sum() / (centered["v"] ** 2).sum()


def verdict(lag1: dict[str, float], by_season: dict[int, float]) -> dict[str, Any]:
    """The rule in the module docstring, for one series."""
    sign = 1 if lag1["r"] > 0 else -1
    agree = sum(v * sign > 0 for v in by_season.values())
    checks = {
        "size": abs(lag1["r"]) >= MIN_CORR,
        "not_zero": lag1["low"] > 0 or lag1["high"] < 0,
        "seasons": agree >= MIN_SEASONS,
    }
    return {"seasons_with_sign": agree, "checks": checks, "runs_together": all(checks.values())}


def measure(plays: pl.DataFrame) -> dict[str, Any]:
    """Every reported number for one league."""
    plays = with_changes(plays)
    out: dict[str, Any] = {"games": plays["game"].n_unique(), "plays": plays.height, "series": {}}
    for s in SERIES:
        lags = {k: correlation(plays, s, k) for k in LAGS}
        by_season = {
            int(y): correlation(plays.filter(pl.col("season") == y), s, 1)["r"]
            for y in plays["season"].unique().sort().to_list()
        }
        out["series"][s] = {
            "lags": lags,
            "by_season": by_season,
            "same_drive": correlation(plays, s, 1, same_drive=True),
            "new_drive": correlation(plays, s, 1, same_drive=False),
            **verdict(lags[1], by_season),
        }
    out["design_effect"] = {
        "epa": design_effect(plays, pl.col("epa")),
        "wp_brier": design_effect(plays, (pl.col("wp_home") - pl.col("home_result")) ** 2),
        "wp_spread_brier": design_effect(plays, (pl.col("wp_spread_home") - pl.col("home_result")) ** 2),
    }
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--league", choices=["nfl", "cfb"], required=True)
    args = parser.parse_args()
    read = {"nfl": nfl_plays, "cfb": cfb_plays}[args.league]
    result = measure(pl.concat([read(s).select(KEEP) for s in SEASONS]))
    (HERE / f"result_{args.league}.json").write_text(json.dumps(result, indent=1) + "\n")
    print(json.dumps(result, indent=1))


if __name__ == "__main__":
    main()
