# tools/fit_hockey_league_translation.py
"""Fit and score ``hockey_league_translation``: what a goal or an assist in one hockey league is worth in another.

A move is a skater with 20 games or more in one league and 10 or more in another the season after. The rate expected of
him there is ``w * old rate * level[to] / level[from] + (1 - w) * usual[to, position] * source[from]``, where ``w`` is
``games / (games + games_of_usual)`` and ``usual`` is what movers scored there in the fitted seasons. ``level``,
``source`` and ``games_of_usual`` are least squares, weighted by games in the new league, on moves into a league up to
2022-23. A weak pull toward no difference keeps leagues with few moves from running off.

The rule, written before anything was fitted: on moves into a league in 2023-24 to 2025-26 the translated rate must have
a smaller squared error than (1) the old rate, (2) the usual rate of newcomers and (3) the old rate times the ratio of
the two leagues' average rates, each by more than two standard errors clustered by player; and on no pair of leagues
with 100 of those moves or more may it be worse than any of the three by more than two. Points, goals and assists each.

Usage::

    uv run python tools/fit_hockey_league_translation.py --write            # read the crosswalk (10 minutes), fit, score
    uv run python tools/fit_hockey_league_translation.py --crosswalk x.parquet   # a saved crosswalk
    uv run python tools/fit_hockey_league_translation.py --crosswalk x.parquet --tune   # only the fitted seasons
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.hockeytech import hockey_player_crosswalk
from sportsdataverse.hockeytech._translation import MIN_GAMES, STATS, constants, skater_seasons, translate
from tools.fit_nhl_player_projection import clustered

ARTIFACT = Path(__file__).parents[1] / "sportsdataverse" / "hockeytech" / "models" / "hockey_league_translation.json"
SEASONS = range(2010, 2027)
FIT_THROUGH = 2023
MIN_GAMES_AFTER = 10
#: The PWHL shares no player with the rest, and the CHL feed is one tournament.
LEFT_OUT = ("pwhl", "chl")
PAIR_SIZE = 100
#: Strength of the pull toward no difference, in the units of the squared error, on the logs of ``level`` and ``source``.
PULL_LEVEL, PULL_SOURCE = 0.09, 9.0


def all_moves(crosswalk: pl.DataFrame) -> pl.DataFrame:
    """One row per move, ``season`` the one he arrives: both rates, and both leagues' average rates the season before."""
    seasons = skater_seasons(crosswalk.filter(~pl.col("league").is_in(LEFT_OUT))).with_columns(
        **{f"{stat}_per_game": pl.col(stat) / pl.col("games") for stat in STATS}
    )
    average = seasons.group_by("league", "season", "position_group").agg(
        **{f"average_{stat}": pl.col(stat).sum() / pl.col("games").sum() for stat in STATS}
    )
    keep = ["games", *(f"{stat}_per_game" for stat in STATS)]
    before = seasons.filter(pl.col("games") >= MIN_GAMES).select(
        "hockey_id", "position_group", season=pl.col("season") + 1, from_league="league", *keep
    )
    after = seasons.filter(pl.col("games") >= MIN_GAMES_AFTER).select(
        "hockey_id", "season", to_league="league", **{f"new_{name}": pl.col(name) for name in keep}
    )
    moves = before.join(after, on=["hockey_id", "season"]).filter(pl.col("from_league") != pl.col("to_league"))
    for side in ("from", "to"):
        moves = moves.join(
            average.select(
                "position_group",
                pl.col("league").alias(f"{side}_league"),
                season=pl.col("season") + 1,
                **{f"{side}_average_{stat}": pl.col(f"average_{stat}") for stat in STATS},
            ),
            on=[f"{side}_league", "season", "position_group"],
            how="left",
        )
    return moves.sort("season", "from_league", "to_league", "hockey_id")


def solve(moves: pl.DataFrame, stat: str, leagues: list[str]) -> dict[str, Any]:
    """The numbers of one stat, by Gauss-Newton with a step that is halved until the error falls."""
    index = {league: i for i, league in enumerate(leagues)}
    count, rows = len(leagues), np.arange(moves.height)
    origin, target = (np.array([index[x] for x in moves[c]]) for c in ("from_league", "to_league"))
    defense = (moves["position_group"] == "D").to_numpy().astype(int)
    games, size = moves["games"].to_numpy().astype(float), np.sqrt(moves["new_games"].to_numpy().astype(float))
    old, new = moves[f"{stat}_per_game"].to_numpy(), moves[f"new_{stat}_per_game"].to_numpy()
    scored, played = np.zeros((count, 2)), np.zeros((count, 2))
    np.add.at(scored, (target, defense), new * size**2)
    np.add.at(played, (target, defense), size**2)
    usual = scored / np.maximum(played, 1)
    pull = np.r_[np.full(count, PULL_LEVEL), np.full(count, PULL_SOURCE), 0.0]

    def parts(at: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        weight = games / (games + np.exp(at[-1]))
        own = weight * old * np.exp(at[target] - at[origin])
        return own, (1 - weight) * usual[target, defense] * np.exp(at[count + origin]), weight

    def error(at: np.ndarray) -> float:
        own, other, _ = parts(at)
        return float(((own + other - new) ** 2 * size**2).sum() + (pull * at**2).sum())

    at = np.zeros(2 * count + 1)
    at[-1] = np.log(30.0)
    for _ in range(100):
        own, other, weight = parts(at)
        slope = np.zeros((moves.height, at.size))
        slope[rows, target] += own * size
        slope[rows, origin] -= own * size
        slope[rows, count + origin] = other * size
        slope[:, -1] = (weight * other - (1 - weight) * own) * size
        left = slope.T @ ((new - own - other) * size) - pull * at
        step = np.linalg.solve(slope.T @ slope + np.diag(pull), left)
        while error(at + step) > error(at) and np.abs(step).max() > 1e-9:
            step /= 2
        at += step
        if np.abs(step).max() < 1e-7:
            break
    level = np.exp(at[:count] - at[index["nhl"]])
    return {
        "games_of_usual": round(float(np.exp(at[-1])), 1),
        "leagues": {
            league: {
                "level": round(float(level[i]), 4),
                "source": round(float(np.exp(at[count + i])), 4),
                "F": round(float(usual[i, 0]), 4),
                "D": round(float(usual[i, 1]), 4),
            }
            for league, i in index.items()
        },
    }


def fit(moves: pl.DataFrame) -> dict[str, Any]:
    """The numbers of every stat and the moves behind them, as the artifact holds them."""
    leagues = sorted(set(moves["from_league"]) | set(moves["to_league"]))
    fitted = {stat: solve(moves, stat, leagues) for stat in STATS}
    pairs = moves.group_by("from_league", "to_league").len().sort("from_league", "to_league")
    return {
        "fitted_on": [int(moves["season"].min()), int(moves["season"].max())],
        "games_of_usual": {stat: numbers["games_of_usual"] for stat, numbers in fitted.items()},
        "leagues": {league: {stat: fitted[stat]["leagues"][league] for stat in STATS} for league in leagues},
        "moves": {f"{a}>{b}": n for a, b, n in pairs.iter_rows()},
    }


def with_alternatives(moves: pl.DataFrame, fitted: dict[str, Any]) -> pl.DataFrame:
    """The translated rates beside the three they have to beat, for goals, assists and points."""
    usual = pl.DataFrame(
        [
            {"to_league": league, "position_group": g, **{f"usual_{s}": n[s][g] for s in STATS}}
            for league, n in fitted["leagues"].items()
            for g in ("F", "D")
        ]
    )
    rows = translate(moves, fitted).join(usual, on=["to_league", "position_group"], how="left")
    ratio = {
        f"ratio_{s}": pl.col(f"{s}_per_game") * pl.col(f"to_average_{s}") / pl.col(f"from_average_{s}") for s in STATS
    }
    rows = rows.with_columns(**ratio)
    names = ("translated_{}_per_game", "{}_per_game", "usual_{}", "ratio_{}", "new_{}_per_game")
    return rows.with_columns(
        **{name.format("points"): sum(pl.col(name.format(stat)) for stat in STATS) for name in names}
    )


def score(rows: pl.DataFrame) -> bool:
    """Print the squared errors and apply the rule to points, goals and assists."""
    passed = True
    for stat in ("points", *STATS):
        real = rows[f"new_{stat}_per_game"].to_numpy()
        size, player = rows["new_games"].to_numpy().astype(float), rows["hockey_id"].to_numpy()
        pair = (rows["from_league"] + " to " + rows["to_league"]).to_numpy()
        ours = (rows[f"translated_{stat}_per_game"].to_numpy() - real) ** 2
        line, worse = [f"{stat:8} {np.sqrt(np.average(ours, weights=size)):.4f}"], []
        for name, column in (("old rate", "{}_per_game"), ("newcomers", "usual_{}"), ("averages", "ratio_{}")):
            theirs = (rows[column.format(stat)].to_numpy() - real) ** 2
            known = np.isfinite(theirs)  # a league that did not play the season before has no average
            gap, se = clustered((ours - theirs)[known], size[known], player[known])
            passed &= gap + 2 * se < 0
            miss = np.sqrt(np.average(theirs[known], weights=size[known]))
            line.append(f"{name} {miss:.4f} ({gap:+.5f} +/- {se:.5f})")
            for one in np.unique(pair):
                at = (pair == one) & known
                if (pair == one).sum() >= PAIR_SIZE:
                    gap, se = clustered((ours - theirs)[at], size[at], player[at])
                    if gap - 2 * se > 0:
                        worse.append(f"{one} than {name} ({gap:+.5f} +/- {se:.5f})")
        passed &= not worse
        print("  ".join(line) + (f"  WORSE: {'; '.join(worse)}" if worse else ""))
    return passed


def by_pair(rows: pl.DataFrame) -> pl.DataFrame:
    """Per pair of leagues: moves, points a game before, translated and after, and the typical misses."""
    size = pl.col("new_games")

    def mean(column: str) -> pl.Expr:
        return (pl.col(column) * size).sum() / size.sum()

    def miss(column: str) -> pl.Expr:
        return (((pl.col(column) - pl.col("new_points_per_game")) ** 2 * size).sum() / size.sum()).sqrt()

    return (
        rows.group_by("from_league", "to_league")
        .agg(
            moves=pl.len(),
            before=mean("points_per_game"),
            translated=mean("translated_points_per_game"),
            after=mean("new_points_per_game"),
            miss=miss("translated_points_per_game"),
            miss_newcomers=miss("usual_points"),
            miss_averages=miss("ratio_points"),
        )
        .sort("moves", descending=True)
    )


def left_out_one_at_a_time(moves: pl.DataFrame) -> pl.DataFrame:
    """Every fitted season translated by a fit on the others."""
    return pl.concat(
        with_alternatives(moves.filter(pl.col("season") == s), fit(moves.filter(pl.col("season") != s)))
        for s in moves["season"].unique().sort()
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--crosswalk", default=None, help="parquet of hockey_player_crosswalk (default: read it)")
    parser.add_argument("--tune", action="store_true", help="stay on the fitted seasons, each left out in turn")
    parser.add_argument("--write", action="store_true", help=f"write {ARTIFACT.name}")
    args = parser.parse_args(argv)
    moves = all_moves(pl.read_parquet(args.crosswalk) if args.crosswalk else hockey_player_crosswalk(SEASONS))
    seen, unseen = moves.filter(pl.col("season") <= FIT_THROUGH), moves.filter(pl.col("season") > FIT_THROUGH)
    if args.tune:
        return 0 if score(left_out_one_at_a_time(seen)) else 1
    fitted = fit(seen)
    if args.write:
        ARTIFACT.write_text(json.dumps(fitted, indent=1) + "\n", encoding="utf-8")
        constants.cache_clear()
    print(f"fitted on {seen.height} moves{'' if fitted == constants() else '; the artifact DIFFERS from this fit'}")
    rows = with_alternatives(unseen, constants())
    print(f"== {rows.height} moves of {rows['hockey_id'].n_unique()} skaters after {FIT_THROUGH}, typical miss a game")
    passed = score(rows)
    with pl.Config(tbl_rows=25, tbl_cols=-1, float_precision=3, tbl_hide_dataframe_shape=True):
        print(by_pair(rows))
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
