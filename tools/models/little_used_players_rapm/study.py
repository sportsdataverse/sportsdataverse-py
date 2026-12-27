"""Flags for little-used players in a plus-minus fit, against a column for everyone (rules: PLAN.md, result: RESULT.md).

Example:
    One league, from the released files to the verdict, in a fresh report (``result.json`` here is scored and stays)::

        uv run python tools/models/little_used_players_rapm/study.py prepare --league nba
        uv run python tools/models/little_used_players_rapm/study.py tune --league nba --out /tmp/result.json
        uv run python tools/models/little_used_players_rapm/study.py score --league nba --out /tmp/result.json
"""

from __future__ import annotations

import argparse
import importlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from scipy.sparse import csr_matrix, hstack
from scipy.sparse.linalg import lsqr

from sportsdataverse.nba.nba_rapm import RAPM_PENALTY, ridge_rapm_coef

SEED = 20261226
DRAWS = 2000
TRAIN_SHARE = 0.75
LINES = (0.10, 0.20, 0.30)
MULTIPLES = (0.05, 0.1, 0.2, 0.5, 1.0, 2.2, 5.0)
#: Pass rule: share of the scored seasons won, and of what own columns gain over the training mean.
MIN_SEASONS = 2 / 3
MIN_SHARE = 0.05
COLLEGE_PENALTY = 1000.0
TUNE = {"nba": range(2005, 2011), "wnba": range(2003, 2009), "mbb": range(2011, 2014), "wbb": range(2011, 2014)}
SCORE = {"nba": range(2011, 2026), "wnba": range(2009, 2026), "mbb": range(2014, 2026), "wbb": range(2014, 2026)}
ARMS = ("mean", "own", "out", "flags")


@dataclass
class Season:
    """One season's possessions with all ten players known. ``side`` is +1 when the first (home) team has the ball."""

    game: np.ndarray
    day: np.ndarray
    side: np.ndarray
    points: np.ndarray
    offense: np.ndarray
    defense: np.ndarray


# --- released files --------------------------------------------------------------------------------------------------


def _pro_rows(league: str, season: int) -> pl.DataFrame:
    from sportsdataverse.nba.nba_player_factor_rapm import _load, nba_factor_rapm_rows

    poss, schedule = _load(season, "10" if league == "wnba" else "00")
    games = nba_factor_rapm_rows(poss, schedule, "regular-season")["game_id"].unique()
    days = schedule.select(pl.col("game_id").cast(pl.Utf8), day=pl.col("game_date").cast(pl.Utf8).str.slice(0, 10))
    slots = [f"{side}_player_{i}" for side in ("off", "def") for i in range(1, 6)]
    first = pl.col("offense_team_id") == pl.col("offense_team_id").min().over("game_id")
    return (
        poss.with_columns(pl.col("game_id").cast(pl.Utf8))
        .filter(pl.col("game_id").is_in(games.implode()))
        .drop_nulls(slots)
        .with_columns(side=first)
        .join(days.unique("game_id"), on="game_id", how="left", validate="m:1")
        .select("game_id", "day", "side", "points", *(pl.col(s).cast(pl.Utf8) for s in slots))
    )


def _college_rows(league: str, season: int) -> pl.DataFrame:
    from sportsdataverse.mbb.mbb_ncaa_floor_names import link_floor_names
    from sportsdataverse.mbb.mbb_ncaa_rapm_input import resolve_possessions

    package = importlib.import_module(f"sportsdataverse.{league}")
    poss = getattr(package, f"load_ncaa_{league}_possessions")([season])
    rosters = getattr(package, f"load_ncaa_{league}_team_rosters")([season])
    ids = {side: [f"{side}_{i}_id" for i in range(1, 6)] for side in ("home", "away")}
    found = resolve_possessions(poss, link_floor_names(poss, rosters)).drop_nulls([*ids["home"], *ids["away"]])
    home = pl.col("poss_team") == pl.col("home")
    slots = [
        pl.when(home if side == "off" else ~home).then(ids["home"][i]).otherwise(ids["away"][i]).alias(f"{side}_{i}")
        for side in ("off", "def")
        for i in range(5)
    ]
    return found.filter(home | (pl.col("poss_team") == pl.col("away"))).select(
        pl.col("contest_id").cast(pl.Utf8).alias("game_id"),
        pl.col("game_date").str.to_date("%m/%d/%Y").cast(pl.Utf8).alias("day"),
        home.alias("side"),
        pl.col("pts").alias("points"),
        *slots,
    )


def prepare(league: str, season: int, work: Path) -> Path:
    """Writes one season's possessions (game, day, side, points, ten players) to ``work``."""
    rows = (_pro_rows if league in ("nba", "wnba") else _college_rows)(league, season)
    if rows["day"].null_count():
        raise ValueError(f"{league} {season}: {rows['day'].null_count()} possessions have no game date")
    path = work / f"{league}_{season}.parquet"
    rows.write_parquet(path)
    return path


def read(path: Path) -> Season:
    """The arrays of one prepared season."""
    d = pl.read_parquet(path)
    names = d.columns[4:]
    # One number for each player, whichever of the ten spots he is in.
    _, code = np.unique(d.select(names).to_numpy().astype(str), return_inverse=True)
    code = code.reshape(d.height, 10)
    return Season(
        game=np.unique(d["game_id"].to_numpy().astype(str), return_inverse=True)[1],
        day=d["day"].to_numpy().astype(str),
        side=np.where(d["side"].to_numpy(), 1.0, -1.0),
        points=d["points"].to_numpy().astype(float),
        offense=code[:, :5],
        defense=code[:, 5:],
    )


# --- the three fits --------------------------------------------------------------------------------------------------


def split(s: Season) -> np.ndarray:
    """True for the possessions of the first three quarters of the games by date. A date is never split."""
    _, first = np.unique(s.game, return_index=True)
    days = np.sort(s.day[first])
    return s.day <= days[int(TRAIN_SHARE * len(days)) - 1]


def usage(s: Season, rows: np.ndarray, players: int) -> np.ndarray:
    """Each player's share of a game's possessions, averaged over the games he was in; NaN when he was in none."""
    game, five = s.game[rows], np.hstack([s.offense, s.defense])[rows]
    total = np.bincount(game, minlength=s.game.max() + 1)
    key, count = np.unique(five.astype(np.int64) * len(total) + game[:, None], return_counts=True)
    who, share = key // len(total), count / total[key % len(total)]
    with np.errstate(invalid="ignore"):
        return np.bincount(who, share, players) / np.bincount(who, minlength=players)


def player_columns(s: Season, keep: np.ndarray) -> csr_matrix:
    """Offense then defense columns for the players in ``keep``; the rest have none."""
    at = np.full(len(keep), -1)
    at[keep] = np.arange(keep.sum())
    wide = np.hstack([at[s.offense], np.where(at[s.defense] >= 0, at[s.defense] + keep.sum(), -1)])
    row, spot = np.nonzero(wide >= 0)
    return csr_matrix((np.ones(len(row)), (row, wide[row, spot])), shape=(len(wide), 2 * int(keep.sum())))


def flag_columns(s: Season, keep: np.ndarray) -> csr_matrix:
    """Ten columns: one to five left-out players on offense, then on defense."""
    parts = []
    for five in (s.offense, s.defense):
        n = (~keep[five]).sum(axis=1)
        row = np.flatnonzero(n)
        parts.append(csr_matrix((np.ones(len(row)), (row, n[row] - 1)), shape=(len(n), 5)))
    return hstack(parts, format="csr")


def fit_predict(x: csr_matrix, y: np.ndarray, train: np.ndarray, league: str, side: np.ndarray) -> np.ndarray:
    """Expected points of the test possessions from the league's shipped ridge."""
    mean = y[train].mean()
    if league in ("nba", "wnba"):
        coef = ridge_rapm_coef(x[train], y[train], RAPM_PENALTY["10" if league == "wnba" else "00"])
        return mean + x[~train] @ coef - np.asarray(x[train].mean(axis=0)).ravel() @ coef
    x = hstack([x, csr_matrix(side[:, None])], format="csr")
    coef, stop, *_ = lsqr(x[train], y[train] - mean, damp=np.sqrt(COLLEGE_PENALTY), atol=1e-8, btol=1e-8)
    if stop not in (0, 1, 2):
        raise RuntimeError(f"the ridge did not converge (istop={stop})")
    return mean + x[~train] @ coef


def predict(s: Season, league: str, fits: list[tuple[str, float, float]]) -> tuple[np.ndarray, dict[str, np.ndarray]]:
    """Test rows, and the prediction of each asked-for fit: ``(own | out | flags, line, multiple)``."""
    train = split(s)
    players = int(max(s.offense.max(), s.defense.max())) + 1
    share = usage(s, train, players)
    out = {"mean": np.full(int((~train).sum()), s.points[train].mean())}
    for kind, line, multiple in fits:
        keep = ~np.isnan(share) if kind == "own" else np.nan_to_num(share, nan=-1.0) >= line
        x = player_columns(s, keep)
        if kind == "flags":
            # A column divided by the root of m carries m times the penalty.
            x = hstack([x, flag_columns(s, keep) / np.sqrt(multiple)], format="csr")
        out[name(kind, line, multiple)] = fit_predict(x, s.points, train, league, s.side)
    return ~train, out


def name(kind: str, line: float = 0.0, multiple: float = 0.0) -> str:
    """The label of a fit in the tuning table."""
    return {"own": "own", "out": f"out {line:g}"}.get(kind, f"flags {line:g} x{multiple:g}")


def misses(s: Season, test: np.ndarray, pred: dict[str, np.ndarray]) -> pl.DataFrame:
    """One row a test game: the real minus the predicted margin of each fit."""
    d = pl.DataFrame({"game": s.game[test], **{k: s.side[test] * (s.points[test] - p) for k, p in pred.items()}})
    return d.group_by("game").agg(pl.col(list(pred)).sum()).sort("game")


# --- tuning and scoring ----------------------------------------------------------------------------------------------


def tune(league: str, work: Path) -> dict[str, Any]:
    """The line and the multiple with the lowest squared miss over the tuning seasons, and the line for "out"."""
    grid = [("out", line, 0.0) for line in LINES] + [("flags", line, m) for line in LINES for m in MULTIPLES]
    tables = []
    for season in TUNE[league]:
        s = read(work / f"{league}_{season}.parquet")
        tables.append(misses(s, *predict(s, league, [("own", 0.0, 0.0), *grid])))
    games = pl.concat(tables)
    error = {c: float((games[c] ** 2).mean()) for c in games.columns if c != "game"}
    best = {k: min((g for g in grid if g[0] == k), key=lambda g: error[name(*g)]) for k in ("out", "flags")}
    return {"games": games.height, "mean_squared_miss": error, "out": best["out"], "flags": best["flags"]}


def gain_range(
    games: pl.DataFrame, better: str, worse: str, draws: int = DRAWS
) -> tuple[float, float, float, dict[int, float]]:
    """Mean squared miss of ``worse`` minus ``better``: pooled, its 95% range, and by season."""
    gain = (games[worse] ** 2 - games[better] ** 2).to_numpy()
    season = games["season"].to_numpy()
    rng = np.random.default_rng(SEED)
    total = np.zeros(draws)
    for value in np.unique(season):
        g = gain[season == value]
        total += np.array([g[rng.integers(0, len(g), len(g))].sum() for _ in range(draws)])
    low, high = np.quantile(total / len(gain), [0.025, 0.975])
    return float(gain.mean()), float(low), float(high), {int(v): float(gain[season == v].mean()) for v in set(season)}


def judge(games: pl.DataFrame, draws: int = DRAWS) -> dict[str, Any]:
    """The pass rule for one league, from one row a scored game with ``season`` and the four misses."""
    pooled, low, high, by_season = gain_range(games, "flags", "own", draws)
    over_mean = gain_range(games, "own", "mean", 1)[0]
    won = sum(v > 0 for v in by_season.values())
    checks = {
        "range_above_zero": low > 0,
        "two_thirds_of_seasons": won >= MIN_SEASONS * len(by_season),
        "worth_it": pooled >= MIN_SHARE * over_mean,
    }
    rest = {}
    for label, better, worse in (("flags_against_out", "flags", "out"), ("out_against_own", "out", "own")):
        g, lo, hi, seasons = gain_range(games, better, worse, draws)
        rest[label] = {"gain": g, "low": lo, "high": hi, "won": sum(v > 0 for v in seasons.values())}
    return {
        "games": games.height,
        "gain": pooled,
        "low": low,
        "high": high,
        "seasons_won": won,
        "seasons": len(by_season),
        "own_over_mean": over_mean,
        "share": pooled / over_mean,
        "checks": checks,
        "passed": all(checks.values()),
        "rms_miss": {a: float((games[a] ** 2).mean() ** 0.5) for a in ARMS},
        **rest,
        "by_season": {k: by_season[k] for k in sorted(by_season)},
    }


def score(league: str, work: Path, chosen: dict[str, Any]) -> dict[str, Any]:
    """The scored seasons with the tuned choices, once."""
    out, flags = tuple(chosen["out"]), tuple(chosen["flags"])
    tables = []
    for season in SCORE[league]:
        s = read(work / f"{league}_{season}.parquet")
        table = misses(s, *predict(s, league, [("own", 0.0, 0.0), out, flags]))
        tables.append(
            table.rename({name(*out): "out", name(*flags): "flags"}).select(pl.lit(season).alias("season"), *ARMS)
        )
    games = pl.concat(tables)
    games.write_parquet(work / f"scored_{league}.parquet")
    return judge(games)


def halves(s: Season, league: str, line: float, multiple: float) -> pl.DataFrame:
    """One row a test game: each fit's margin miss apart for possessions with and without a left-out player."""
    test, pred = predict(s, league, [("own", 0.0, 0.0), ("flags", line, multiple)])
    share = usage(s, ~test, int(max(s.offense.max(), s.defense.max())) + 1)
    left_out = np.nan_to_num(share, nan=-1.0) < line
    with_one = left_out[np.hstack([s.offense, s.defense])].any(axis=1)[test]
    flags = pred[name("flags", line, multiple)]
    parts = {f"{k}_{n}": p * on for k, p in (("own", pred["own"]), ("flags", flags)) for n, on in _on(with_one)}
    real = {n: s.points[test] * on for n, on in _on(with_one)}
    side = s.side[test]
    d = pl.DataFrame({"game": s.game[test], **{k: side * (real[k.split("_")[1]] - p) for k, p in parts.items()}})
    return d.group_by("game").agg(pl.exclude("game").sum()).sort("game")


def _on(with_one: np.ndarray) -> tuple[tuple[str, np.ndarray], tuple[str, np.ndarray]]:
    """The two halves of a game: possessions without a left-out player, and those with one."""
    return ("without", ~with_one), ("with", with_one)


def where(games: pl.DataFrame) -> dict[str, dict[str, float]]:
    """The gain in three parts that add up to it: each half's own margin, and the product of the two halves."""
    a, b = (games.select(f"{k}_without", f"{k}_with").to_numpy() for k in ("own", "flags"))
    parts = {
        "without_a_left_out_player": a[:, 0] ** 2 - b[:, 0] ** 2,
        "with_one": a[:, 1] ** 2 - b[:, 1] ** 2,
        "between_the_two": 2 * (a[:, 0] * a[:, 1] - b[:, 0] * b[:, 1]),
    }
    return {k: {"gain": float(v.mean()), "se": float(v.std() / len(v) ** 0.5)} for k, v in parts.items()}


def main() -> None:
    """Runs one step for one league."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("step", choices=["prepare", "tune", "score", "where"])
    parser.add_argument("--league", required=True, choices=list(TUNE))
    parser.add_argument("--season", type=int)
    parser.add_argument("--work", type=Path, default=Path("/tmp/little_used_players_rapm"))
    parser.add_argument("--out", type=Path, default=Path(__file__).with_name("result.json"))
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    if args.step == "prepare":
        seasons = [args.season] if args.season else [*TUNE[args.league], *SCORE[args.league]]
        for season in seasons:
            print(prepare(args.league, season, args.work), flush=True)
        return
    result = json.loads(args.out.read_text()) if args.out.is_file() else {}
    mine = result.setdefault(args.league, {})
    if args.step != "where" and "scored" in mine:
        raise SystemExit("already scored: the test seasons are read once. Pass a fresh --out to repeat the study")
    if args.step == "tune":
        mine["tuned"] = tune(args.league, args.work)
    elif args.step == "where":  # added after the scores: a description, not part of the rule
        _, line, multiple = mine["tuned"]["flags"]
        seasons = [read(args.work / f"{args.league}_{season}.parquet") for season in SCORE[args.league]]
        mine["where"] = where(pl.concat([halves(s, args.league, line, multiple) for s in seasons]))
    else:
        mine["scored"] = score(args.league, args.work, mine["tuned"])
    args.out.write_text(json.dumps(result, indent=1) + "\n")
    print(json.dumps(mine, indent=1))


if __name__ == "__main__":
    main()
