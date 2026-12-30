# tools/fit_nhl_player_projection.py
"""Fit and score ``nhl_player_projection``: the weights of the last three seasons and the pull toward the league.

``RATE_WEIGHTS`` and ``TOI_WEIGHTS`` come from a grid, per position and stat, that minimizes the squared error of the
next season's rate, weighted by that season's ice time (games, for ice time a game), over the tuning seasons.
``GAMES_COEFFICIENTS`` is a logistic regression on the share of the schedule played, a skater who left the league
counting 0.
Then the shipped constants, not the fresh ones, are scored on the held-out seasons through ``project_skaters``.

The rule: a stat ships only when, at both positions, its held-out error is smaller than that of (1) the rate of his
latest season, (2) the plain rate of his three seasons and (3) the league's rate, each by more than two standard
errors, clustered by player. Ice time and points totals are held to the same against what they have to beat. The games
projection replaced a linear one under its own rule: smaller squared error by more than two standard errors on 2026-27
up to December 22 and larger at neither position, and smaller by more than two at each position on the held-out seasons.

Usage::

    uv run python tools/fit_nhl_player_projection.py
    uv run python tools/fit_nhl_player_projection.py --boxscores boxscores.parquet   # a saved copy of the release
    uv run python tools/fit_nhl_player_projection.py --ages   # also what age leaves over, on the tuning seasons
"""

from __future__ import annotations

import argparse
import datetime as dt
import itertools
import sys

import numpy as np
import polars as pl

from sportsdataverse.nhl.nhl_loaders import load_nhl_skater_boxscores
from sportsdataverse.nhl.nhl_player_projection import (
    GAMES_COEFFICIENTS,
    HISTORY_SEASONS,
    RATE_WEIGHTS,
    STATS,
    TOI_WEIGHTS,
    ages,
    games_terms,
    project_skaters,
    skater_bios,
    skater_seasons,
)

TUNE = range(2013, 2023)
HOLD = range(2023, 2027)
#: The season no version had been scored on, up to the day the games projection was chosen.
CLEAN, CLEAN_UNTIL = 2027, dt.date(2026, 12, 22)
STEPS = np.arange(0, 11) / 10  # weight of two and of three seasons ago
LEAGUE = (0.25, 0.5, 1, 2, 3, 4, 5, 8, 10, 15, 20, 25, 30, 40, 50, 60, 80, 100, 130)
LAGS = range(1, HISTORY_SEASONS + 1)
TERMS = ("share_1", "share_2", "late_1", "role", "played_1", "age_10", "age_10_squared")
#: The games projection of the first version, kept to score the present one against: intercept and three past shares.
PAST_SHARES = [f"share_{lag}" for lag in LAGS]
FIRST_VERSION = {"F": (0.0757, 0.7586, 0.0856, -0.0660), "D": (0.0706, 0.7570, 0.1059, -0.0762)}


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
    lagged: np.ndarray = frame.select(f"{name}_{lag}" for lag in LAGS).to_numpy()
    return lagged


def fit(frame: pl.DataFrame) -> dict[tuple[str, str], tuple[float, ...]]:
    """The constants the pairs of ``frame`` give, by position and stat (``toi_per_game`` included; not games)."""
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


def report(
    label: str,
    ours: np.ndarray,
    others: dict[str, np.ndarray],
    actual: np.ndarray,
    size: np.ndarray,
    player: np.ndarray,
) -> bool:
    error = (ours - actual) ** 2
    line, passed = [f"{label:16} {float((error * size).sum() / size.sum()):9.4f}"], True
    for name, other in others.items():
        theirs = (other - actual) ** 2
        gap, se = clustered(error - theirs, size, player)
        passed &= gap + 2 * se < 0
        line.append(f"{name} {float((theirs * size).sum() / size.sum()):.4f} ({gap:+.4f} +/- {se:.4f})")
    print(("ok   " if passed else "FAIL ") + "  ".join(line))
    return passed


def score(seasons: pl.DataFrame, births: pl.DataFrame, targets: range) -> bool:
    """Score the shipped constants on ``targets``; False when a line misses the rule."""
    lengths = seasons.group_by("season").agg(games=(pl.col("gp") / pl.col("share")).max())
    length = dict(lengths.iter_rows())
    ours = pl.concat([project_skaters(seasons, t, ages(births, t), season_games=1) for t in targets])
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
        passed &= report(
            "toi_per_game",
            played["toi_per_game"].to_numpy(),
            {"last season": minutes[pick, latest], "three seasons": 60 * hours.sum(axis=1) / gp.sum(axis=1)},
            60 * target / games,
            games,
            player,
        )
        # Totals count everyone with a record, at 82 games, those who did not play as 0.
        first = first_version_share(rows)
        everyone, ones = rows["player_id"].to_numpy(), np.ones(rows.height)
        full = np.array([length[t] for t in rows["season"]])
        before = np.array([length[t - 1] for t in rows["season"]])
        passed &= report(
            "games (of 82)",
            82 * rows["games"].to_numpy(),
            {"last season": 82 * rows["share_1"].to_numpy(), "first version": 82 * first},
            82 * rows["target_share"].to_numpy(),
            ones,
            everyone,
        )
        points = rows.select(
            t=pl.col("target_goals") + pl.col("target_assists"), p=pl.col("goals_1") + pl.col("assists_1")
        )
        passed &= report(
            "points (of 82)",
            82 * rows["points"].to_numpy(),
            {
                "last season": 82 * points["p"].to_numpy() / before,
                "first version": 82 * rows["points"].to_numpy() / rows["games"].to_numpy() * first,
            },
            82 * points["t"].to_numpy() / full,
            ones,
            everyone,
        )
    return passed


def terms(seasons: pl.DataFrame, births: pl.DataFrame, target: int) -> pl.DataFrame:
    """What the projection of ``target`` reads of each skater for his games, and the share he then played."""
    history = (
        seasons.filter(pl.col("season").is_between(target - HISTORY_SEASONS, target - 1))
        .with_columns(lag=target - pl.col("season"))
        .with_columns(position_group=pl.col("position_group").sort_by("lag").first().over("player_id"))
        .join(ages(births, target), on="player_id", how="left")
        .with_columns(league_toi=(pl.col("hours").sum() / pl.col("gp").sum()).over("lag", "position_group"))
    )
    role = (pl.col("hours") / pl.col("gp") / pl.col("league_toi")).first()
    share_3 = pl.col("share").filter(pl.col("lag") == 3).sum().alias("share_3")
    rows = history.sort("lag").group_by("player_id").agg(pl.col("position_group").first(), *games_terms(role), share_3)
    played = seasons.filter(pl.col("season") == target).select("player_id", played="share")
    return rows.join(played, on="player_id", how="left").with_columns(pl.col("played").fill_null(0), season=target)


def logistic(design: np.ndarray, share: np.ndarray) -> np.ndarray:
    """Coefficients of the log odds, intercept first, by Newton's method on the share of games played."""
    design = np.column_stack([np.ones(len(design)), design])
    fitted: np.ndarray = np.zeros(design.shape[1])
    for _ in range(40):
        chance = 1 / (1 + np.exp(-design @ fitted))
        fitted += np.linalg.solve((design * (chance * (1 - chance))[:, None]).T @ design, design.T @ (share - chance))
    return fitted


def fit_games(rows: pl.DataFrame) -> dict[str, tuple[float, ...]]:
    out = {}
    for group in ("F", "D"):
        part = rows.filter(pl.col("position_group") == group)
        out[group] = tuple(logistic(part.select(TERMS).to_numpy(), part["played"].to_numpy()).round(3).tolist())
    return out


def games_of(rows: pl.DataFrame, constants: dict[str, tuple[float, ...]]) -> np.ndarray:
    design = np.column_stack([np.ones(rows.height), rows.select(TERMS).to_numpy()])
    per_row = np.array([constants[group] for group in rows["position_group"]])
    probabilities: np.ndarray = 1 / (1 + np.exp(-(design * per_row).sum(axis=1)))
    return probabilities


def first_version_share(rows: pl.DataFrame) -> np.ndarray:
    """The games projection this one replaced: least squares on the shares of the last three seasons."""
    design = np.column_stack([np.ones(rows.height), rows.select(PAST_SHARES).to_numpy()])
    weights = np.array([FIRST_VERSION[g] for g in rows["position_group"]])
    shares: np.ndarray = np.clip((design * weights).sum(axis=1), 0, 1)
    return shares


def score_games(rows: pl.DataFrame, label: str, *, each_position: bool) -> bool:
    """The rule for games: smaller squared error than the first version by two standard errors, larger at neither position.

    With ``each_position`` the two standard errors are asked of each position too.
    """
    print(f"== games on {label}: miss in games of 82, gap in squared share +/- standard error")
    kept = []
    for name, part in (("all", rows), *((g, rows.filter(pl.col("position_group") == g)) for g in ("F", "D"))):
        played, size = part["played"].to_numpy(), np.ones(part.height)
        new, old = games_of(part, GAMES_COEFFICIENTS), first_version_share(part)
        gap, se = clustered((new - played) ** 2 - (old - played) ** 2, size, part["player_id"].to_numpy())
        kept.append((gap, se))
        print(
            f"{name:4}{part.height:5}  now {82 * np.sqrt(np.mean((new - played) ** 2)):.2f} (mean {82 * np.mean(new - played):+.1f})"
            f"  first version {82 * np.sqrt(np.mean((old - played) ** 2)):.2f} (mean {82 * np.mean(old - played):+.1f})  gap {gap:+.5f} +/- {se:.5f}"
        )
    clear = [gap + 2 * se < 0 for gap, se in kept]
    return all(clear) if each_position else clear[0] and all(gap <= 0 for gap, _ in kept)


def age_residuals(seasons: pl.DataFrame, births: pl.DataFrame, targets: range) -> None:
    """Actual minus projected rate, in percent of the league rate, by age on October 1; and who did not play at all."""
    ours = pl.concat([project_skaters(seasons, t, ages(births, t), season_games=1) for t in targets])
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
    parser.add_argument("--ages", action="store_true", help="also print what age leaves over")
    args = parser.parse_args(argv)
    if args.boxscores:
        boxscores = pl.read_parquet(args.boxscores)
    else:
        boxscores = load_nhl_skater_boxscores(range(TUNE.start - HISTORY_SEASONS, CLEAN + 1))
    day = pl.col("game_date").cast(pl.String).str.slice(0, 10).str.to_date()
    seasons = skater_seasons(boxscores.filter(day <= CLEAN_UNTIL))
    births = skater_bios(TUNE.start - HISTORY_SEASONS, CLEAN - 1)
    print(f"== fit on {TUNE.start} to {TUNE.stop - 1}")
    current = shipped()
    fitted: dict[tuple[str, str], tuple[float, ...]] = fit(pairs(seasons, TUNE))
    fitted |= {(g, "games"): c for g, c in fit_games(pl.concat(terms(seasons, births, t) for t in TUNE)).items()}
    for key, constants in fitted.items():
        print(f"{key[0]} {key[1]:14} {constants}{'' if constants == current[key] else f'  SHIPPED {current[key]}'}")
    if args.ages:
        print(f"== by age on {TUNE.start} to {TUNE.stop - 1}: actual minus projected, percent of the league rate")
        age_residuals(seasons, births, TUNE)
    kept = score_games(terms(seasons, births, CLEAN), f"{CLEAN} up to {CLEAN_UNTIL}", each_position=False)
    held = score_games(
        pl.concat(terms(seasons, births, t) for t in HOLD), f"{HOLD.start} to {HOLD.stop - 1}", each_position=True
    )
    print(f"== squared error on {HOLD.start} to {HOLD.stop - 1}, against each alternative (gap +/- standard error)")
    return 0 if score(seasons, births, HOLD) and kept and held else 1


if __name__ == "__main__":
    sys.exit(main())
