"""Fit the joint impact rating on next season's games, and say how well it predicts them.

Run (release files only; ``DATA`` keeps what it downloads)::

    uv run python tools/models/joint_impact/fit.py --league nba --data DATA --ages AGES.parquet
    uv run python tools/models/joint_impact/fit.py --league wnba --data DATA --ages AGES.parquet

``AGES`` has ``player_id``, ``season`` and ``age``, the league's own listed ages
(:func:`~sportsdataverse.nba.nba_player_ages.nba_player_ages`, one call a season).

What is fitted. The thirteen settings of :class:`~sportsdataverse.nba.nba_joint_impact.JointImpactParams`. A season's
projected ratings are frozen and used on every game of the next regular season, as in
``tools/models/player_impact_next_season/score.py``: a team is the sum of its players' ratings, weighted by the minutes
really played, and the predicted margin is the gap between the teams at last season's pace plus last season's home
margin. The settings minimize the squared error, by Gauss-Newton steps, with a normal prior around :data:`START` that
keeps the poorly known ones from running away. The NBA start comes from a two-number version of the filter, which read
plain RAPM and not the lineups, fitted on seasons up to 2006-07. The WNBA starts from the NBA settings of 2006-07.

Walk forward. :data:`ANCHORS` refits the settings every third season from 2006-07 on, each time on games played by
then, and the next three seasons are predicted from that fit. Those predictions are what ``result_<league>.json`` holds.
The published settings are one more fit, on all seasons. The fit does not see a common factor of the six variances
(ratings don't change with it), so that is set last: the mean squared move of a rating from its projection, over what
the standard deviations expect. A player's first season has no projection and is left out.

Result, 2026-12-31. Root mean squared error in points a game for next seasons 2008 to 2013 and 2014 to 2026, then the
squared error of joint impact less each rating's (below zero favors joint impact), its 95% interval over resampled
seasons, and in how many of the 19 seasons joint impact was better::

                            NBA                                         WNBA
    next-season error of    2008-13  2014-26  joint impact less it      2008-13  2014-26  joint impact less it
    joint impact             12.131   13.230                             12.099   12.712
    box prior                12.259   13.437   -4.8 (-6.5 to -3.0), 16   12.312   12.907   -5.1 (-7.8 to -2.3), 16
    reml_rapm                12.311   13.413   -4.7 (-6.5 to -3.1), 17   12.235   12.817   -2.9 (-5.8 to 0.1), 15
    adj_rapm                 12.300   13.479   -5.9 (-8.2 to -3.6), 18   12.271   12.869   -4.1 (-7.0 to -1.2), 15
    rapm                     12.410   13.608   -9.1 (-12.0 to -6.5), 18  12.393   13.047   -8.2 (-11.2 to -5.3), 17
    boban_projected_rating   12.386   13.624   -9.2 (-12.3 to -6.5), 18  12.382   13.076   -8.6 (-11.6 to -5.9), 18

This is development, not a test. The form of the filter was chosen on these seasons, and two earlier studies had
read them. A first look at games nobody had used came the same day: the margins of the 490 NBA games from 2026-10-20 to
2026-12-29, with the ratings of 2025-26 frozen before. The error was 14.70 against 14.96 for the box prior, 15.00 for
``reml_rapm`` and 14.88 for the filter of :func:`~sportsdataverse.nba.nba_darko.nba_darko` with its ``rating_penalty``.
The rule was an interval below zero against that last one, and it was not met: -5.4 squared points, -13.0 to +2.7. So it
is not shown that this rating predicts better. Those games are used up.

Rule for the one test left, written 2026-12-31: NBA regular-season games from 2027-01-01 to the season's end, the
same frozen 2025-26 ratings, scored once after the last game. It passes if the squared error is below that of
``nba_darko`` with ``rating_penalty``, with a 95% interval (10,000 resamples of whole game dates) below zero. The frozen
ratings come from an earlier run of this fit; their projections correlate at 0.999 with those of the settings here. The
NBA seasons 2003 to 2026 and WNBA seasons 2001 to 2026 never test this rating again, in this form or another.

Left out because it did not lower the error: playoff lineups, more weight on recent games within a season, a ridge or
boosted trees on top of the finished rating, boosted trees in place of the box prior, and sixty other player
statistics, one at a time.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import sys
from dataclasses import asdict
from functools import partial
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from scipy.sparse import csr_matrix

REPO = Path(__file__).resolve().parents[3]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from sportsdataverse._codegen_runtime import _fetch_release_parquet  # noqa: E402
from sportsdataverse.nba.nba_joint_impact import (  # noqa: E402
    JointImpactParams,
    _equations,
    _Equations,
    _rate,
    _roll,
)
from tools.models.player_impact_next_season.score import team_games  # noqa: E402

HERE = Path(__file__).resolve().parent
RELEASES = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
SEASONS = range(1997, 2027)
#: first season whose projection is scored in a fit
FIRST_FROM = {"nba": 2002, "wnba": 2000}
ANCHORS = (2007, 2010, 2013, 2016, 2019, 2022, 2025)
LEAGUES = {"nba": "00", "wnba": "10"}
NAMES = tuple(JointImpactParams.__dataclass_fields__)
#: The search runs on the log of the six variances and the log odds of ``miss_carry``.
START = {
    "nba": (-1.4096, 0.0, -0.7625, -0.8631, 5.3838, 1.8864, 1.5798, -0.77, -1.5133, 1.7064, -0.0937, 0.0356, 0.0084),
    "wnba": (
        -1.7306,
        0.1128,
        -1.4376,
        -0.5945,
        6.113,
        1.4202,
        1.4957,
        -2.1637,
        -3.4828,
        1.5734,
        -0.2171,
        0.0231,
        0.0157,
    ),
}
#: standard deviation of the prior around the start
SPREAD = np.array([1, 0.5, 1.5, 1, 1.5, 1, 1.5, 1, 1.5, 1.5, 0.3, 0.15, 0.15])
#: squared error of a game's margin that the prior is weighed against
GAME_VARIANCE = {"nba": 180.0, "wnba": 170.0}
RIVALS = ("box_prior", "reml_rapm", "adj_rapm", "rapm", "boban_projected_rating")
DRAWS = 10_000


def to_params(x: np.ndarray) -> JointImpactParams:
    """Settings from the unbounded search vector."""
    v = [*np.exp(x[:6]), 1.0 / (1.0 + np.exp(-x[6])), *x[7:]]
    return JointImpactParams(**{n: float(a) for n, a in zip(NAMES, v, strict=True)})


class Data:
    """Every season's possessions, box prior and next season's games, read once."""

    def __init__(self, league: str, data: Path, ages: Path) -> None:
        self.league = league
        self.ages = pl.read_parquet(ages).select("player_id", "season", "age")
        stem = f"{league}_player_impact"
        impact = [self._file(data, stem, f"{stem}_{s}.parquet") for s in SEASONS]
        self.impact = (
            pl.concat(impact, how="diagonal_relaxed")
            .filter(pl.col("season_type") == "Regular Season")
            .with_columns(pl.col("season").cast(pl.Int64))
        )
        self.equations: dict[int, _Equations] = {}
        for s in SEASONS:
            p = self._file(data, f"{league}_stats_possessions", f"{league}_possessions_{s}.parquet")
            p = p.with_columns(pl.col("game_id").cast(pl.Utf8).str.zfill(10))
            eq = _equations(p.filter(pl.col("game_id").str.starts_with(LEAGUES[league] + "2")))
            if eq is None:
                raise ValueError(f"no possessions in {s}")
            self.equations[s] = eq
        logs = pl.concat([self._logs(data, s) for s in SEASONS], how="vertical_relaxed")
        games = team_games(logs)
        self.next_games = {s: self._next(s, logs, games) for s in SEASONS[1:-1]}

    def _file(self, data: Path, tag: str, name: str) -> pl.DataFrame:
        path = data / self.league / name
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            part = path.with_suffix(f".{os.getpid()}.part")  # a half-written file never takes the name
            _fetch_release_parquet(f"{RELEASES}/{tag}/{name}").write_parquet(part)
            part.replace(path)
        return pl.read_parquet(path)

    def _logs(self, data: Path, season: int) -> pl.DataFrame:
        name = f"player_game_logs_{season}.parquet"
        raw = self._file(data, f"{self.league}_stats_player_game_logs", name)
        if raw["season"].unique().to_list() != [season]:
            raise ValueError(f"{name} holds {raw['season'].unique().to_list()}")
        return (
            raw.filter(pl.col("player_id").is_not_null() & (pl.col("season_type") == "regular-season"))
            .select(
                pl.lit(season).alias("season"),
                pl.col("game_id").cast(pl.Utf8),
                pl.col("team_id").cast(pl.Int64),
                pl.col("player_id").cast(pl.Int64),
                pl.col("matchup").str.contains(" vs. ", literal=True).alias("home"),
                pl.col("min").cast(pl.Float64).fill_null(0.0),
                pl.col("pts").cast(pl.Float64).fill_null(0.0),
            )
            .unique(["game_id", "player_id"], keep="first", maintain_order=True)
        )

    def _next(self, season: int, logs: pl.DataFrame, games: pl.DataFrame) -> tuple[Any, ...]:
        """What turns ratings of ``season`` into margins of the next: player ids, matrix, newcomers, what is left."""
        eq, past = self.equations[season], games.filter(pl.col("season") == season)
        n = len(eq.pids)
        weight = eq.counts[:n] + eq.counts[n:]
        new = np.where(np.isin(eq.pids, self.equations[season - 1].pids), 0.0, weight)
        pace = eq.counts[:n].sum() / 5 / (2 * past.height)
        home = float(past.filter(pl.col("neutral") == False)["margin"].to_numpy().mean())
        g = games.filter(pl.col("season") == season + 1).with_row_index("row")
        m = logs.filter(pl.col("season") == season + 1).join(g.select("game_id", "row", "home_id"), on="game_id")
        share = pl.col("min") / pl.col("min").sum().over("game_id", "team_id") * 5 * pace / 100
        m = m.with_columns(v=pl.when(pl.col("team_id") == pl.col("home_id")).then(share).otherwise(-share))
        at = np.searchsorted(eq.pids, m["player_id"].to_numpy()).clip(0, n - 1)
        rated = eq.pids[at] == m["player_id"].to_numpy()
        row, v = m["row"].to_numpy().astype(np.int64), m["v"].to_numpy()
        matrix = csr_matrix((v[rated], (row[rated], at[rated])), shape=(g.height, n))
        unrated = np.bincount(row[~rated], v[~rated], g.height)
        rest = g["margin"].to_numpy() - np.where(g["neutral"].to_numpy(), 0.0, home)
        return eq.pids, matrix, unrated, new / new.sum(), rest

    def errors(self, season: int, ratings: pl.DataFrame, column: str) -> np.ndarray:
        """Margins of the next season less the ones that ``column`` of ``ratings`` predicts."""
        pids, matrix, unrated, new, rest = self.next_games[season]
        v = pl.DataFrame({"player_id": pids}).join(ratings, on="player_id", how="left", maintain_order="left")[column]
        values = np.nan_to_num(v.cast(pl.Float64).fill_null(np.nan).to_numpy())
        return np.asarray(rest - matrix @ values - unrated * (new @ values))

    def run(self, x: np.ndarray, last: int) -> tuple[dict[int, pl.DataFrame], dict[int, pl.DataFrame]]:
        """Ratings and beliefs of every season through ``last`` with the settings ``x``."""
        p = to_params(x)
        state: pl.DataFrame | None = None
        ratings: dict[int, pl.DataFrame] = {}
        states: dict[int, pl.DataFrame] = {}
        for s in range(SEASONS[0], last + 1):
            before = None if state is None else _roll(state, s, p)
            ratings[s], state = _rate(self.equations[s], self.impact, self.ages, s, before, p)
            states[s] = state
        return ratings, states


_DATA: Data | None = None


def _open(league: str, data: Path, ages: Path) -> None:
    global _DATA
    _DATA = Data(league, data, ages)


def _misses(target: int, x: np.ndarray) -> np.ndarray:
    """Misses on every season after the first scored one, through the season ``target``."""
    assert _DATA is not None
    ratings, _ = _DATA.run(x, target - 1)
    return np.concatenate(
        [_DATA.errors(s, ratings[s], "projected_rating") for s in range(FIRST_FROM[_DATA.league], target)]
    )


def _predict(x: np.ndarray, first: int, last: int) -> dict[int, np.ndarray]:
    """Squared errors by predicted season, from the ratings of ``first`` to ``last``."""
    assert _DATA is not None
    ratings, _ = _DATA.run(x, last)
    return {s + 1: _DATA.errors(s, ratings[s], "projected_rating") ** 2 for s in range(first, last + 1)}


def _spread(x: np.ndarray) -> float:
    """Squared move of a rating from its projection, over the variance the belief gives up for it."""
    assert _DATA is not None
    ratings, _ = _DATA.run(x, SEASONS[-1])
    every = pl.concat(ratings.values()).with_columns(w=pl.col("off_poss") + pl.col("def_poss"))
    after = every.select("player_id", pl.col("season") - 1, r="joint_impact", sd="joint_impact_sd", next_w="w")
    j = every.join(after, on=["player_id", "season"]).filter(pl.col("season") >= ANCHORS[0])
    move = (j["r"] - j["projected_rating"]).to_numpy()
    move = move - np.average(move, weights=j["next_w"].to_numpy())
    return float((move**2).sum() / (j["projected_sd"] ** 2 - j["sd"] ** 2).sum())


def fit(league: str, target: int, pool: Any, steps: int = 4) -> np.ndarray:
    """The search vector that best predicts every season through ``target``."""
    start, gv, width = np.array(START[league]), GAME_VARIANCE[league], 0.1 * SPREAD
    x, misses = start.copy(), partial(_misses, target)

    def loss(e: np.ndarray, at: np.ndarray) -> float:
        return float(e @ e / (2 * gv) + 0.5 * (((at - start) / SPREAD) ** 2).sum())

    for _ in range(steps):
        here, *moved = pool.map(misses, [x, *(x + np.diag(width))], chunksize=1)
        slope = np.column_stack([(m - here) / h for m, h in zip(moved, width, strict=True)])
        left = slope.T @ slope / gv + np.diag(1 / SPREAD**2)
        step = -np.linalg.solve(left, slope.T @ here / gv + (x - start) / SPREAD**2).clip(-1.5 * SPREAD, 1.5 * SPREAD)
        tries = [x + step * a for a in (1.0, 0.5, 0.25)]
        losses = [loss(e, t) for e, t in zip(pool.map(misses, tries, chunksize=1), tries, strict=True)]
        gain = loss(here, x) - min(losses)
        if gain < 1e-3:
            break
        x = tries[int(np.argmin(losses))]
        if gain < 0.05:
            break
    return x


def compare(new: dict[int, np.ndarray], old: dict[int, np.ndarray]) -> dict[str, Any]:
    """Mean squared error of ``new`` less ``old``, with a 95% interval over resampled seasons."""
    seasons = sorted(new)
    d = np.array([(new[s] - old[s]).sum() for s in seasons])
    n = np.array([len(new[s]) for s in seasons], dtype=float)
    w = np.random.default_rng(0).multinomial(len(d), np.full(len(d), 1 / len(d)), size=DRAWS)
    lo, hi = np.percentile((w @ d) / (w @ n), [2.5, 97.5])
    better = {"seasons_better": int((d < 0).sum()), "seasons": len(d)}
    return {"delta_mse": float(d.sum() / n.sum()), "interval": [float(lo), float(hi)], **better}


def _rmse(e: dict[int, np.ndarray], first: int, last: int) -> float:
    return float(np.sqrt(np.concatenate([e[s] for s in range(first, last + 1)]).mean()))


def main(argv: list[str] | None = None) -> None:
    """Fit one league and write ``result_<league>.json`` beside this script."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--league", choices=tuple(LEAGUES), default="nba")
    ap.add_argument("--data", type=Path, required=True)
    ap.add_argument("--ages", type=Path, required=True)
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args(argv)
    inputs = (args.league, args.data, args.ages)
    _open(*inputs)
    assert _DATA is not None
    with mp.get_context("spawn").Pool(args.workers, _open, inputs) as pool:
        by_anchor = {t: fit(args.league, t, pool) for t in ANCHORS}
        final = fit(args.league, SEASONS[-1], pool)
    new: dict[int, np.ndarray] = {}
    for t, x in by_anchor.items():
        new |= _predict(x, t, min(t + 2, SEASONS[-2]))
    table = {s: _DATA.impact.filter(pl.col("season") == s) for s in SEASONS}
    old: dict[str, dict[int, np.ndarray]] = {
        c: {s + 1: _DATA.errors(s, table[s], c) ** 2 for s in range(ANCHORS[0], SEASONS[-1])} for c in RIVALS
    }
    factor = _spread(final)
    settings = asdict(to_params(final))
    settings |= {n: settings[n] * factor for n in NAMES[:6]}
    out = {
        "league": args.league,
        "settings": {k: float(f"{v:.6g}") for k, v in settings.items()},
        "variance_factor": round(factor, 4),
        "rmse": {
            f"{a}-{b}": {c: round(_rmse(e, a, b), 4) for c, e in (("joint_impact", new), *old.items())}
            for a, b in ((2008, 2013), (2014, 2026))
        },
        "minus": json.loads(
            json.dumps({c: compare(new, e) for c, e in old.items()}), parse_float=lambda v: round(float(v), 4)
        ),
        "walk_forward_settings": {
            t: {n: float(f"{v:.4g}") for n, v in asdict(to_params(x)).items()} for t, x in by_anchor.items()
        },
    }
    (HERE / f"result_{args.league}.json").write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
