"""Fit ``LEAGUE_CONSTANTS["pwhl"].avg_xgf`` and ``avg_total_goals``, the two levels the PWHL's ratings sit on.

Each is the mean of the three latest complete regular seasons, every season counting once, as the NHL's
``avg_total_goals`` is. ``avg_xgf`` is even-strength xG-for per team and game under the season's own fitted
``PwhlCoordXGModel``. ``avg_total_goals`` is the schedule's final score, where a shootout counts one goal.

The check fits both on ``--check-fit`` alone and scores ``exp_total`` on the regular-season games of
``--check-score``, each rated from the games before its date, against the row the package ships. Neither number
moves ``exp_margin``, so ``home_win_prob`` must come out the same; the script stops if it does not.

Refit once a season is over, or after a change to the PWHL shot model or to even strength.

Usage::

    uv run python tools/fit_pwhl_pregame_levels.py              # network: the levels and the fixture (seconds)
    uv run python tools/fit_pwhl_pregame_levels.py --check --base-xgf 2.30 --base-total 5.20    # a few minutes
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from dataclasses import replace
from functools import cache
from pathlib import Path

import polars as pl

from sportsdataverse.nhl.nhl_prediction_constants import LEAGUE_CONSTANTS, get_constants
from sportsdataverse.pwhl import pwhl_loaders, pwhl_predict_games, pwhl_team_ratings
from sportsdataverse.pwhl.pwhl_xg_proxy import _game_dates, fit_pwhl_coord_xg, pwhl_team_game_xg_rates

SEASONS = (2024, 2025, 2026)
FIXTURE = Path(__file__).parents[1] / "tests/fixtures/pwhl_prediction/season_levels_2024_2026.parquet"


def season_games(season: int) -> pl.DataFrame:
    """One row per finished regular-season game: its final total and both teams' even-strength xG."""
    pbp, sched = pwhl_loaders.load_pwhl_pbp(season), pwhl_loaders.load_pwhl_schedules(season)
    rates = pwhl_team_game_xg_rates(pbp, sched, xg_model=fit_pwhl_coord_xg(pbp))
    goals = sched.filter((pl.col("game_type") == "regular") & pl.col("game_status").str.starts_with("Final")).select(
        pl.col("game_id").cast(pl.Int64),
        pl.lit(season, dtype=pl.Int64).alias("season"),
        (pl.col("home_score").cast(pl.Int64) + pl.col("away_score").cast(pl.Int64)).alias("total_goals"),
    )
    xg = rates.group_by(pl.col("game_id").cast(pl.Int64)).agg(pl.col("xgf").sum().alias("ev_xg"))
    out = goals.join(xg, on="game_id").sort("game_id")
    if out.height != goals.height or out.null_count().sum_horizontal().item():
        raise ValueError(f"{season}: {goals.height - out.height} finished games have no plays, or a score is missing")
    return out


def levels(games: pl.DataFrame) -> tuple[float, float]:
    """``(avg_xgf, avg_total_goals)``: the mean of the season means, to two decimals."""
    season = games.group_by("season").agg(pl.col("ev_xg").mean() / 2.0, pl.col("total_goals").mean())
    return round(float(season["ev_xg"].mean()), 2), round(float(season["total_goals"].mean()), 2)


def asof_predictions(seasons: Iterable[int]) -> pl.DataFrame:
    """Every rated regular-season game's prediction from the games before its date, with its final total."""
    out = []
    for season in seasons:
        sched = pwhl_loaders.load_pwhl_schedules(season).filter(
            (pl.col("game_type") == "regular") & pl.col("game_status").str.starts_with("Final")
        )
        games = sched.select(
            pl.col("game_id").cast(pl.Int64),
            "home_team",
            "away_team",
            pl.lit(False).alias("neutral_site"),
            (pl.col("home_score").cast(pl.Int64) + pl.col("away_score").cast(pl.Int64)).alias("total_goals"),
        ).join(_game_dates(pwhl_loaders.load_pwhl_game_info(season)), on="game_id")
        for (date,), day in games.sort("date").group_by("date", maintain_order=True):
            # the shot model is fitted on last season too; the ratings are this season's
            ratings = pwhl_team_ratings([season - 1, season], as_of_date=date).filter(pl.col("season") == season)
            preds = pwhl_predict_games(day, ratings).select("game_id", "home_win_prob", "exp_total")
            out.append(day.select("game_id", "date", "total_goals").join(preds, on="game_id").drop_nulls())
    return pl.concat(out).sort("game_id")


def check(fit: list[int], score: list[int], base: tuple[float, float]) -> None:
    """Print how ``fit``'s levels and the ``base`` levels do on ``score``'s totals."""
    for name in ("load_pwhl_pbp", "load_pwhl_schedules", "load_pwhl_game_info"):
        setattr(pwhl_loaders, name, cache(getattr(pwhl_loaders, name)))  # one download a season, not one a date
    shipped = get_constants("pwhl")
    fitted = levels(pl.concat([season_games(s) for s in fit]))
    preds = []
    for name, (xgf, total) in {"base": base, f"fit on {fit}": fitted}.items():
        LEAGUE_CONSTANTS["pwhl"] = replace(shipped, avg_xgf=xgf, avg_total_goals=total)
        p = asof_predictions(score).with_columns(miss=pl.col("total_goals") - pl.col("exp_total"))
        preds.append(p)
        print(
            f"{name} ({xgf}, {total}): {p.height} games of {score} to {p['date'].max()}, "
            f"mean squared error {p['miss'].pow(2).mean():.3f}, bias {p['miss'].mean():+.2f}"
        )
    LEAGUE_CONSTANTS["pwhl"] = shipped
    assert preds[0]["game_id"].equals(preds[1]["game_id"])
    gain = preds[0]["miss"].pow(2) - preds[1]["miss"].pow(2)
    print(f"gain {gain.mean():.3f}, standard error {gain.std() / len(gain) ** 0.5:.3f}")
    moved = (preds[0]["home_win_prob"] - preds[1]["home_win_prob"]).abs().max()
    if moved > 1e-12:
        raise SystemExit(f"home_win_prob moved by {moved}: a level reached exp_margin")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--check", action="store_true", help="score the levels out of sample instead of fitting them")
    parser.add_argument("--check-fit", type=int, nargs="+", default=[2024, 2025])
    parser.add_argument("--check-score", type=int, nargs="+", default=[2026, 2027])
    parser.add_argument("--base-xgf", type=float, default=get_constants("pwhl").avg_xgf)
    parser.add_argument("--base-total", type=float, default=get_constants("pwhl").avg_total_goals)
    args = parser.parse_args()
    if args.check:
        check(args.check_fit, args.check_score, (args.base_xgf, args.base_total))
        return
    games = pl.concat([season_games(s) for s in SEASONS])
    print(
        games.group_by("season", maintain_order=True).agg(pl.len(), pl.col("ev_xg").mean() / 2, pl.mean("total_goals"))
    )
    print("avg_xgf, avg_total_goals =", levels(games))
    games.write_parquet(FIXTURE)


if __name__ == "__main__":
    main()
