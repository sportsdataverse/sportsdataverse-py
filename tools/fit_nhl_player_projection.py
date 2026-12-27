# tools/fit_nhl_player_projection.py
"""Fit and score ``nhl_player_projection``: the weights of the last three seasons and the pull toward the league.

``RATE_WEIGHTS`` and ``TOI_WEIGHTS`` come from a grid, per position and stat, that minimizes the squared error of the
next season's rate, weighted by that season's ice time (games, for ice time a game), over the tuning seasons.
``GAMES_COEFFICIENTS`` is least squares on the share of the schedule played, a skater who left the league counting 0.
Then the shipped constants, not the fresh ones, are scored on the held-out seasons through ``project_skaters``.

The rule: a stat ships only when, at both positions, its held-out error is smaller than that of (1) the rate of his
latest season, (2) the plain rate of his three seasons and (3) the league's rate, each by more than two standard
errors, clustered by player. Ice time, games and points totals are reported the same way.

Usage::

    uv run python tools/fit_nhl_player_projection.py
    uv run python tools/fit_nhl_player_projection.py --boxscores boxscores.parquet   # a saved copy of the release
    uv run python tools/fit_nhl_player_projection.py --ages   # also what age leaves over, on the tuning seasons
"""

from __future__ import annotations

import argparse
import itertools
import sys
import time

import numpy as np
import polars as pl

from sportsdataverse.nhl.nhl_loaders import load_nhl_skater_boxscores
from sportsdataverse.nhl.nhl_player_projection import (
    GAMES_COEFFICIENTS,
    HISTORY_SEASONS,
    RATE_WEIGHTS,
    STATS,
    TOI_WEIGHTS,
    project_skaters,
    skater_seasons,
)
from sportsdataverse.nhl.nhl_stats_rest import nhl_stats_rest_skater_report

TUNE = range(2013, 2023)
HOLD = range(2023, 2027)
STEPS = np.arange(0, 11) / 10  # weight of two and of three seasons ago
LEAGUE = (0.25, 0.5, 1, 2, 3, 4, 5, 8, 10, 15, 20, 25, 30, 40, 50, 60, 80, 100, 130)
LAGS = range(1, HISTORY_SEASONS + 1)


def pairs(seasons: pl.DataFrame, targets: range) -> pl.DataFrame:
    """One row per skater and target season he had a record for: ``<column>_<lag>`` (0 when he did not play), ``target_*``."""
    league = seasons.group_by("season", "position_group").agg(
        toi_mean=pl.col("hours").sum() / pl.col("gp").sum(),
        **{f"league_{stat}": pl.col(stat).sum() / pl.col("hours").sum() for stat in STATS},
    )
    frames = []
    for season in targets:
        past = seasons.filter(pl.col("season").is_between(season - HISTORY_SEASONS, season - 1))
        row = past.sort("season").group_by("player_id").agg(pl.col("position_group").last())
        for lag in LAGS:
            year = seasons.filter(pl.col("season") == season - lag)
            row = row.join(
                year.select("player_id", *(pl.col(c).alias(f"{c}_{lag}") for c in ("gp", "hours", "share", *STATS))),
                on="player_id",
                how="left",
            ).join(
                league.filter(pl.col("season") == season - lag).select(
                    "position_group",
                    pl.col("toi_mean").alias(f"toi_mean_{lag}"),
                    *(pl.col(f"league_{stat}").alias(f"league_{stat}_{lag}") for stat in STATS),
                ),
                on="position_group",
            )
        target = seasons.filter(pl.col("season") == season).select(
            "player_id", *(pl.col(c).alias(f"target_{c}") for c in ("gp", "hours", "share", *STATS))
        )
        row = row.join(target, on="player_id", how="left").with_columns(season=pl.lit(season))
        frames.append(row.fill_null(0))
    return pl.concat(frames).sort("season", "player_id")


def grid_fit(
    numerators: np.ndarray, weights: np.ndarray, scale: np.ndarray, actual: np.ndarray, size: np.ndarray
) -> tuple[float, ...]:
    """The (two ago, three ago, league) with the least error of ``scale * (sum w n + k) / (sum w d + k)``."""
    best = (np.inf, 0.0, 0.0, 0.0)
    for two, three in itertools.product(STEPS, STEPS):
        if three > two:
            continue
        lags = np.array([1.0, two, three])
        top, bottom = numerators @ lags, weights @ lags
        for k in LEAGUE:
            error = float((((scale * (top + k) / (bottom + k)) - actual) ** 2 * size).sum() / size.sum())
            best = min(best, (error, float(two), float(three), float(k)))
    return best[1:]


def columns(frame: pl.DataFrame, name: str) -> np.ndarray:
    return frame.select(f"{name}_{lag}" for lag in LAGS).to_numpy()


def fit(frame: pl.DataFrame) -> dict[tuple[str, str], tuple[float, ...]]:
    """The constants the pairs of ``frame`` give, by position and stat (``toi_per_game`` and ``games`` included)."""
    fitted: dict[tuple[str, str], tuple[float, ...]] = {}
    for group in ("F", "D"):
        rows = frame.filter(pl.col("position_group") == group)
        played = rows.filter(pl.col("target_hours") > 0)
        hours, target = columns(played, "hours"), played["target_hours"].to_numpy()
        for stat in STATS:
            league = columns(played, f"league_{stat}")
            actual = played[f"target_{stat}"].to_numpy() / target
            fitted[group, stat] = grid_fit(columns(played, stat) / league, hours, league[:, 0], actual, target)
        mean, games = played["toi_mean_1"].to_numpy(), played["target_gp"].to_numpy()
        fitted[group, "toi_per_game"] = grid_fit(
            hours / mean[:, None], columns(played, "gp"), mean * 60, target / games * 60, games
        )
        design = np.column_stack([np.ones(rows.height), columns(rows, "share")])
        shares = np.linalg.lstsq(design, rows["target_share"].to_numpy(), rcond=None)[0]
        fitted[group, "games"] = tuple(shares.round(4).tolist())
    return fitted


def shipped() -> dict[tuple[str, str], tuple[float, ...]]:
    """The constants in ``nhl_player_projection``, keyed as :func:`fit` keys them."""
    constants: dict[tuple[str, str], tuple[float, ...]] = {}
    for group in ("F", "D"):
        constants |= {(group, stat): tuple(RATE_WEIGHTS[group][stat]) for stat in STATS}
        constants[group, "toi_per_game"] = tuple(TOI_WEIGHTS[group])
        constants[group, "games"] = GAMES_COEFFICIENTS[group]
    return constants


def clustered(gap: np.ndarray, size: np.ndarray, player: np.ndarray) -> tuple[float, float]:
    """Weighted mean of ``gap`` and its standard error, one cluster per player."""
    mean = float((gap * size).sum() / size.sum())
    totals = np.bincount(np.unique(player, return_inverse=True)[1], (gap - mean) * size)
    return mean, float(np.sqrt((totals**2).sum()) / size.sum())


def report(label: str, ours: np.ndarray, others: dict[str, np.ndarray], actual, size, player) -> bool:
    error = (ours - actual) ** 2
    line, passed = [f"{label:16} {float((error * size).sum() / size.sum()):9.4f}"], True
    for name, other in others.items():
        theirs = (other - actual) ** 2
        gap, se = clustered(error - theirs, size, player)
        passed &= gap + 2 * se < 0
        line.append(f"{name} {float((theirs * size).sum() / size.sum()):.4f} ({gap:+.4f} +/- {se:.4f})")
    print(("ok   " if passed else "FAIL ") + "  ".join(line))
    return passed


def score(seasons: pl.DataFrame, targets: range) -> bool:
    """Score the shipped constants on ``targets``; False when a stat misses the rule."""
    lengths = seasons.group_by("season").agg(games=(pl.col("gp") / pl.col("share")).max())
    length = dict(lengths.iter_rows())
    ours = pl.concat([project_skaters(seasons, t, season_games=1) for t in targets])
    frame = pairs(seasons, targets).join(ours, on=["season", "player_id", "position_group"], suffix="_ours")
    passed = True
    for group in ("F", "D"):
        rows = frame.filter(pl.col("position_group") == group)
        played = rows.filter(pl.col("target_hours") > 0)
        player, hours, target = (
            played["player_id"].to_numpy(),
            columns(played, "hours"),
            played["target_hours"].to_numpy(),
        )
        latest = (hours > 0).argmax(axis=1)
        pick = np.arange(played.height)
        print(f"-- {group}: {played.height} skater seasons, {np.unique(player).size} skaters")
        for stat in STATS:
            league = columns(played, f"league_{stat}")
            index = columns(played, stat) / league
            others = {
                "last season": league[:, 0] * index[pick, latest] / hours[pick, latest],
                "three seasons": league[:, 0] * index.sum(axis=1) / hours.sum(axis=1),
                "league": league[:, 0],
            }
            actual = played[f"target_{stat}"].to_numpy() / target
            passed &= report(stat, played[f"{stat}_per_60"].to_numpy(), others, actual, target, player)
        gp, minutes = columns(played, "gp"), 60 * hours / np.maximum(columns(played, "gp"), 1)
        games = played["target_gp"].to_numpy()
        report(
            "toi_per_game",
            played["toi_per_game"].to_numpy(),
            {"last season": minutes[pick, latest], "three seasons": 60 * hours.sum(axis=1) / gp.sum(axis=1)},
            60 * target / games,
            games,
            player,
        )
        # Totals count everyone with a record, at 82 games, those who did not play as 0.
        everyone, ones = rows["player_id"].to_numpy(), np.ones(rows.height)
        full = np.array([length[t] for t in rows["season"]])
        before = np.array([length[t - 1] for t in rows["season"]])
        report(
            "games (of 82)",
            82 * rows["games"].to_numpy(),
            {"last season": 82 * rows["share_1"].to_numpy()},
            82 * rows["target_share"].to_numpy(),
            ones,
            everyone,
        )
        points = rows.select(
            t=pl.col("target_goals") + pl.col("target_assists"), p=pl.col("goals_1") + pl.col("assists_1")
        )
        report(
            "points (of 82)",
            82 * rows["points"].to_numpy(),
            {"last season": 82 * points["p"].to_numpy() / before},
            82 * points["t"].to_numpy() / full,
            ones,
            everyone,
        )
    return passed


def bios(first: int, last: int) -> pl.DataFrame:
    """The league's bios report of every skater of the seasons ``first`` to ``last``, 100 a request."""
    # The host answers 400 (CANONICAL_ORDER) unless the parameters and the season bounds come in this order.
    seasons = f"seasonId<={last - 1}{last} and seasonId>={first - 1}{first}"
    pages: list[pl.DataFrame] = []
    while not pages or pages[-1].height == 100:
        page = nhl_stats_rest_skater_report(
            report="bios",
            isAggregate="true",
            isGame="false",
            start=100 * len(pages),
            limit=100,
            sort='[{"property":"playerId","direction":"ASC"}]',
            cayenneExp=f"gameTypeId=2 and {seasons}",
        )
        pages.append(page.select("player_id", "skater_full_name", "position_code", "birth_date"))
        time.sleep(0.5)
    return pl.concat(pages)


def birth_dates() -> pl.DataFrame:
    """``player_id`` and ``birth_date`` of every skater since 2009-10."""
    return bios(2010, HOLD.stop - 1).select("player_id", pl.col("birth_date").str.to_date())


def age_residuals(seasons: pl.DataFrame, targets: range, births: pl.DataFrame) -> None:
    """Actual minus projected rate, in percent of the league rate, by age on October 1; and who did not play at all."""
    ours = pl.concat([project_skaters(seasons, t, season_games=1) for t in targets])
    frame = (
        pairs(seasons, targets)
        .join(ours, on=["season", "player_id", "position_group"], suffix="_ours")
        .join(births, on="player_id")
        .with_columns(age=(pl.date(pl.col("season") - 1, 10, 1) - pl.col("birth_date")).dt.total_days() / 365.25)
    )
    for low, high in ((18, 22), (22, 25), (25, 28), (28, 31), (31, 34), (34, 50)):
        rows = frame.filter(pl.col("age").is_between(low, high, closed="left"))
        played = rows.filter(pl.col("target_hours") > 0)
        hours = played["target_hours"].to_numpy()
        line = [f"{low}-{high - 1}: {rows.height} skater seasons, {1 - played.height / rows.height:.0%} did not play"]
        for stat in ("goals", "assists", "shots_on_goal"):
            left = played[f"target_{stat}"].to_numpy() / hours - played[f"{stat}_per_60"].to_numpy()
            left = left / played[f"league_{stat}_1"].to_numpy()
            mean, se = clustered(left, hours, played["player_id"].to_numpy())
            line.append(f"{stat} {100 * mean:+.1f} +/- {100 * se:.1f}")
        print("  ".join(line))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--boxscores", default=None, help="parquet of the skater boxscores (default: the release)")
    parser.add_argument("--ages", action="store_true", help="also print what age leaves over (fetches birth dates)")
    args = parser.parse_args(argv)
    if args.boxscores:
        boxscores = pl.read_parquet(args.boxscores)
    else:
        boxscores = load_nhl_skater_boxscores(range(TUNE.start - HISTORY_SEASONS, HOLD.stop))
    seasons = skater_seasons(boxscores)
    print(f"== fit on {TUNE.start} to {TUNE.stop - 1}")
    current = shipped()
    for key, constants in fit(pairs(seasons, TUNE)).items():
        print(f"{key[0]} {key[1]:14} {constants}{'' if constants == current[key] else f'  SHIPPED {current[key]}'}")
    if args.ages:
        print(f"== by age on {TUNE.start} to {TUNE.stop - 1}: actual minus projected, percent of the league rate")
        age_residuals(seasons, TUNE, birth_dates())
    print(f"== squared error on {HOLD.start} to {HOLD.stop - 1}, against each alternative (gap +/- standard error)")
    return 0 if score(seasons, HOLD) else 1


if __name__ == "__main__":
    sys.exit(main())
