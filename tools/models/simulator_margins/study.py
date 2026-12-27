"""Do season simulators need real margins, or is a rounded normal enough? The rule is in ``PLAN.md``.

Reads released schedules only. No simulator is changed.

Usage::

    uv run python tools/models/simulator_margins/study.py --cache <dir>
"""

from __future__ import annotations

import argparse
import hashlib
import json
import urllib.error
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from scipy.optimize import minimize
from scipy.stats import norm, t

HERE = Path(__file__).resolve().parent
RELEASES = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
ASSETS = {
    "cfb": "cfb_schedules/cfb_schedules_{}.parquet",
    "nba": "espn_nba_schedules/nba_schedule_{}.parquet",
    "wnba": "espn_wnba_schedules/wnba_schedule_{}.parquet",
    "mbb": "espn_mens_college_basketball_schedules/mbb_schedule_{}.parquet",
    "wbb": "espn_womens_college_basketball_schedules/wbb_schedule_{}.parquet",
}
WARM_UP = (2002, 2003)
FIT = tuple(range(2004, 2016))
CHOOSE = tuple(range(2016, 2020))
TEST = tuple(range(2021, 2026))
SEASONS = tuple(range(2002, 2026))
#: Margins run from -LIMIT to LIMIT. The two ends take whatever lies beyond them.
LIMIT = 150
MARGINS = np.arange(-LIMIT, LIMIT + 1)
SIZE_CAP = 60
PRIOR_GAMES = 20.0
WEIGHT_ROUNDS = 10
TAILS = (4, 6, 8, 12, 20, 40)
MIN_GAMES = 10
MAX_WORSE = 0.001
MATTERS = 0.005
DRAWS = 1000
SEED = 20261226


def fetch(league: str, season: int, cache: Path) -> Path | None:
    """A released schedule, downloaded once, or None when that season was never released."""
    path = cache / f"{league}_{season}.parquet"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        part = path.with_suffix(".part")
        try:
            urllib.request.urlretrieve(f"{RELEASES}/{ASSETS[league].format(season)}", part)
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
            return None
        part.rename(path)
    return path


def games_of(league: str, raw: pl.DataFrame) -> pl.DataFrame:
    """One row a finished game: date, teams, neutral site and home margin."""
    if league == "cfb":
        top = (pl.col("home_division") == "fbs") & (pl.col("away_division") == "fbs")
        out = raw.filter((pl.col("completed") == True) & top).select(
            "game_id",
            "season",
            pl.col("start_date").str.slice(0, 10).str.to_date().alias("date"),
            "home_id",
            "away_id",
            pl.col("neutral_site").fill_null(False).alias("neutral"),
            (pl.col("home_points") - pl.col("away_points")).cast(pl.Int64).alias("margin"),
        )
    else:
        out = raw.filter(pl.col("status_type_completed") == True).select(
            "game_id",
            "season",
            pl.col("game_date").alias("date"),
            "home_id",
            "away_id",
            pl.col("neutral_site").fill_null(False).alias("neutral"),
            (pl.col("home_score") - pl.col("away_score")).cast(pl.Int64).alias("margin"),
        )
    ids = ["game_id", "season", "home_id", "away_id"]
    out = out.with_columns(pl.col(ids).cast(pl.Int64)).drop_nulls().filter(pl.col("margin") != 0).unique("game_id")
    if league == "cfb":
        return out
    seen = pl.concat([out.select(team="home_id"), out.select(team="away_id")]).group_by("team").len()
    enough = seen.filter(pl.col("len") >= MIN_GAMES)["team"].to_list()
    return out.filter(pl.col("home_id").is_in(enough) & pl.col("away_id").is_in(enough))


@dataclass(frozen=True)
class Games:
    """A league's games in date order as arrays, teams numbered from zero."""

    season: np.ndarray
    date: np.ndarray
    home: np.ndarray
    away: np.ndarray
    neutral: np.ndarray
    margin: np.ndarray
    week: np.ndarray

    @classmethod
    def from_frame(cls, frame: pl.DataFrame) -> Games:
        """Sort by season and date, and number the teams and the calendar weeks."""
        f = frame.sort("season", "date", "game_id")
        teams = {x: i for i, x in enumerate(pl.concat([f["home_id"], f["away_id"]]).unique().sort().to_list())}
        day = f["date"].to_physical().to_numpy().astype(np.int64)
        return cls(
            f["season"].to_numpy(),
            day,
            np.array([teams[x] for x in f["home_id"]]),
            np.array([teams[x] for x in f["away_id"]]),
            f["neutral"].to_numpy(),
            f["margin"].to_numpy().astype(float),
            f["season"].to_numpy() * 1000 + (day // 7) % 1000,
        )

    @property
    def teams(self) -> int:
        """How many teams there are."""
        return int(max(self.home.max(), self.away.max())) + 1


def expected_margins(games: Games, k: float, c: float, h: float) -> tuple[np.ndarray, np.ndarray]:
    """Each game's expected home margin from earlier dates only, and the games played by its less-seen team."""
    rating, played = np.zeros(games.teams), np.zeros(games.teams)
    expected, seen = np.zeros(len(games.margin)), np.zeros(len(games.margin))
    key = games.season * 100_000 + games.date
    starts = np.flatnonzero(np.r_[True, key[1:] != key[:-1]])
    season = None
    for lo, hi in zip(starts, np.r_[starts[1:], len(key)], strict=True):
        if games.season[lo] != season:
            season = games.season[lo]
            rating *= 1 - c
            played[:] = 0
        at = slice(lo, hi)
        home, away = games.home[at], games.away[at]
        expected[at] = rating[home] - rating[away] + np.where(games.neutral[at], 0.0, h)
        seen[at] = np.minimum(played[home], played[away])
        move = k * (games.margin[at] - expected[at])
        np.add.at(rating, home, move)
        np.add.at(rating, away, -move)
        np.add.at(played, home, 1)
        np.add.at(played, away, 1)
    return expected, seen


def fit_ratings(games: Games) -> dict[str, float]:
    """``k``, ``c`` and ``h`` with the smallest squared miss on the fit seasons."""
    fit = np.isin(games.season, FIT)

    def miss(x: np.ndarray) -> float:
        k, c, h = x[0] / 10, x[1], x[2] * 3
        if not (0 < k < 0.5 and 0 <= c <= 1):
            return 1e9
        return float(np.mean((games.margin - expected_margins(games, k, c, h)[0])[fit] ** 2))

    best = minimize(miss, [1.0, 0.4, 1.0], method="Nelder-Mead", options={"xatol": 1e-3, "fatol": 1e-3}).x
    return {"k": float(best[0] / 10), "c": float(best[1]), "h": float(best[2] * 3)}


def bucket(seen: np.ndarray) -> np.ndarray:
    """0-3, 4-7, 8-15, 16 and up."""
    return np.searchsorted([4, 8, 16], seen, side="right")


def grid(expected: np.ndarray, sd: np.ndarray, tail: int | None = None) -> np.ndarray:
    """Chance of every margin, one row a game: a normal (or Student's t, same variance) rounded away from zero."""
    # -3 holds the draws from -3 to -2, and 3 those from 2 to 3, so nothing is left for a level score.
    edges = np.arange(-LIMIT, LIMIT + 1)
    z = (edges[None, :] - expected[:, None]) / sd[:, None]
    below = norm.cdf(z) if tail is None else t.cdf(z * np.sqrt(tail / (tail - 2)), tail)
    below[:, 0], below[:, -1] = 0.0, 1.0
    step = np.diff(below, axis=1)
    return np.concatenate([step[:, :LIMIT], np.zeros((len(expected), 1)), step[:, LIMIT:]], axis=1)


def sizes(margin: np.ndarray) -> np.ndarray:
    """The size of a margin, capped, as an index."""
    return np.minimum(np.abs(margin).astype(int), SIZE_CAP)


def weighted(chance: np.ndarray, weight: np.ndarray) -> np.ndarray:
    """Every margin's chance times the weight of its size, rescaled to one a game."""
    out = chance * weight[sizes(MARGINS)]
    return out / out.sum(axis=1, keepdims=True)


def fit_weights(chance: np.ndarray, margin: np.ndarray) -> np.ndarray:
    """A weight a size: how often it happened over how often it was expected, pulled toward 1, until it settles."""
    happened = np.bincount(sizes(margin), minlength=SIZE_CAP + 1)
    weight = np.ones(SIZE_CAP + 1)
    for _ in range(WEIGHT_ROUNDS):
        by_margin = weighted(chance, weight).sum(axis=0)
        expected = np.bincount(sizes(MARGINS), by_margin, minlength=SIZE_CAP + 1)
        weight *= (happened + PRIOR_GAMES) / (expected + PRIOR_GAMES)
    weight[0] = 0.0
    return weight


def margin_loss(chance: np.ndarray, margin: np.ndarray) -> np.ndarray:
    """Log loss of the exact margin, a game at a time."""
    at = np.clip(margin, -LIMIT, LIMIT).astype(int) + LIMIT
    return -np.log(np.maximum(chance[np.arange(len(margin)), at], 1e-12))


def home_win(chance: np.ndarray) -> np.ndarray:
    """Chance that the home team wins."""
    return chance[:, LIMIT + 1 :].sum(axis=1)


def win_loss(p: np.ndarray, margin: np.ndarray) -> np.ndarray:
    """Log loss of the winner, a game at a time."""
    p = np.clip(p, 1e-9, 1 - 1e-9)
    return -np.where(margin > 0, np.log(p), np.log(1 - p))


def interval(values: np.ndarray, week: np.ndarray) -> dict[str, float]:
    """The mean and its 95% range from resampled whole weeks."""
    _, at = np.unique(week, return_inverse=True)
    total, count = np.bincount(at, values), np.bincount(at)
    drawn = np.random.default_rng(SEED).integers(0, len(count), (DRAWS, len(count)))
    means = total[drawn].sum(axis=1) / count[drawn].sum(axis=1)
    low, high = np.quantile(means, [0.025, 0.975])
    return {"value": float(values.mean()), "low": float(low), "high": float(high)}


def judge(margins: dict[str, float], winner: dict[str, float], moved: float, chosen: str) -> dict[str, bool]:
    """The rule in ``PLAN.md``. Differences are the chosen model's loss minus today's."""
    out = {
        "better_margins": chosen != "today" and margins["high"] < 0,
        "winner_no_worse": winner["high"] <= MAX_WORSE,
        "matters": moved >= MATTERS or winner["high"] < 0,
    }
    return {**out, "pass": all(out.values())}


def study(games: Games) -> dict[str, Any]:
    """Fit on the fit seasons, choose on the next ones, score the test seasons once."""
    ratings = fit_ratings(games)
    expected, seen = expected_margins(games, **ratings)
    fit, choose, test = (np.isin(games.season, s) for s in (FIT, CHOOSE, TEST))
    level = bucket(seen)
    miss = games.margin - expected
    spread = [
        float(np.sqrt(np.mean(miss[fit & (level == b)] ** 2))) if (fit & (level == b)).any() else None for b in range(4)
    ]
    known = [s for s in spread if s is not None]
    sd = np.array([known[-1] if s is None else s for s in spread])[level]

    today = {name: grid(expected[at], sd[at]) for name, at in (("fit", fit), ("choose", choose), ("test", test))}
    by_tail = {v: float(margin_loss(grid(expected[fit], sd[fit], v), games.margin[fit]).mean()) for v in TAILS}
    tail = min(by_tail, key=lambda v: by_tail[v])
    heavy = {name: grid(expected[at], sd[at], tail) for name, at in (("fit", fit), ("choose", choose), ("test", test))}
    weights = {
        "lumpy": fit_weights(today["fit"], games.margin[fit]),
        "both": fit_weights(heavy["fit"], games.margin[fit]),
    }

    def models(part: str) -> dict[str, np.ndarray]:
        return {
            "today": today[part],
            "lumpy": weighted(today[part], weights["lumpy"]),
            "heavy_tails": heavy[part],
            "lumpy_with_heavy_tails": weighted(heavy[part], weights["both"]),
        }

    on_choose = {n: float(margin_loss(p, games.margin[choose]).mean()) for n, p in models("choose").items()}
    chosen = min(on_choose, key=lambda n: on_choose[n])
    margin, week = games.margin[test], games.week[test]
    scored = models("test")
    p0 = home_win(scored["today"])
    table = {}
    for name, p in scored.items():
        p1 = home_win(p)
        table[name] = {
            "margin_log_loss": float(margin_loss(p, margin).mean()),
            "winner_log_loss": float(win_loss(p1, margin).mean()),
            "margin_minus_today": interval(margin_loss(p, margin) - margin_loss(scored["today"], margin), week),
            "winner_minus_today": interval(win_loss(p1, margin) - win_loss(p0, margin), week),
            "home_win_moves_by": float(np.abs(p1 - p0).mean()),
            "home_win_moves_at_most": float(np.abs(p1 - p0).max()),
        }
    by_size = np.stack([np.bincount(sizes(MARGINS), p.mean(axis=0)) for p in (scored["today"], scored[chosen])])
    real = np.bincount(sizes(margin), minlength=SIZE_CAP + 1) / len(margin)
    best = table[chosen]
    return {
        "games": {"fit": int(fit.sum()), "choose": int(choose.sum()), "test": int(test.sum())},
        "test_seasons": sorted(set(games.season[test].tolist())),
        "ratings": ratings,
        "spread_by_games_played": spread,
        "tail": tail,
        "choose_margin_log_loss": on_choose,
        "chosen": chosen,
        "test": table,
        "rule": judge(best["margin_minus_today"], best["winner_minus_today"], best["home_win_moves_by"], chosen),
        "share_decided_by": {
            str(m): {"real": float(real[m]), "today": float(by_size[0, m]), "chosen": float(by_size[1, m])}
            for m in range(1, 11)
        },
    }


def _rounded(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _rounded(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_rounded(v) for v in value]
    return round(value, 5) if isinstance(value, float) else value


def main(argv: Sequence[str] | None = None) -> None:
    """Run every league and write ``result.json``."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--leagues", nargs="*", default=list(ASSETS))
    args = parser.parse_args(argv)
    result: dict[str, Any] = {"files": {}, "leagues": {}}
    for league in args.leagues:
        paths = {s: fetch(league, s, args.cache) for s in SEASONS}
        result["files"][league] = {
            str(s): hashlib.sha256(p.read_bytes()).hexdigest() if p else None for s, p in paths.items()
        }
        frame = pl.concat([games_of(league, pl.read_parquet(p)) for p in paths.values() if p])
        result["leagues"][league] = _rounded(study(Games.from_frame(frame)))
        print(league, json.dumps(result["leagues"][league], indent=1), flush=True)
    (HERE / "result.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
