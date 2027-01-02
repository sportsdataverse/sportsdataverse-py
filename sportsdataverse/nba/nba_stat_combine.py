"""One forecast per box stat from several filters: a ridge, then trees fitted on what the ridge missed.

:mod:`~sportsdataverse.nba.nba_stat_memory` keeps the one filter that forecast each stat best. The filters disagree
where it matters, though: a decaying average moves faster than a Kalman filter after a trade or a long absence.
Here both are inputs, with the evidence behind each, the player's last ten games, the other twelve stats and the
player's age, height and experience. A ridge regression combines them, and boosted trees are then fitted on the ridge's
misses, so the straight-line part is estimated as a line and the trees only add what a line can't say. The idea of
boosting a ridge's residuals for ratings of this kind comes from the ``lrboost`` package; no code of it is used.

1. :class:`CombineInputs` -- both filters' states and the player context, computed once per games table.
2. :func:`fit_stat_combiner` -- one model per stat for a season, fitted on every earlier season from
   :data:`FIRST_SEASON` on. Nothing of the season itself is read, so a daily rating needs one fit a year.
3. :func:`combined_stat_line` -- the line as of a date, in the columns of
   :func:`~sportsdataverse.nba.nba_stat_memory.stat_line`, for ``box_prior_features(line=...)`` and
   ``current_impact_prior(line=...)``.

Only what is known on the date is used. The next opponent, home court and rest days are left out, because a daily
rating has no next game to read them from. Nothing here is on by default: ``nba_current_impact`` still reads the
window line. ``tools/gate_stat_memory.py --version combine`` scores it on 2026-27, once, by the rule in
``tests/fixtures/nba_stat_memory/README.md``.
"""

from __future__ import annotations

import datetime as dt
import warnings
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.nba.nba_stat_memory import (
    NBA_STAT_MEMORY,
    STAT_EXPOSURE,
    GameSequence,
    StatMemory,
    _line_frame,
    stat_line,
    stat_rate,
    stat_state,
)

#: The decaying average of every stat, from the same fit as :data:`~sportsdataverse.nba.nba_stat_memory.NBA_STAT_MEMORY`
#: (``tools/fit_stat_memory.py``, 2006-07 to 2012-13; both forms are in ``tests/fixtures/nba_stat_memory/fit.json``).
NBA_STAT_DECAY: dict[str, StatMemory] = {
    "pts": StatMemory("decay", 74.55, half_life=125.4, season=0.9761, team=0.6071),
    "fga": StatMemory("decay", 45.96, half_life=98.61, season=0.9995, team=0.4513),
    "fg3a": StatMemory("decay", 14.83, half_life=89.51, season=0.9993, team=0.5327),
    "fta": StatMemory("decay", 143.6, half_life=145.5, season=0.9963, team=0.9055),
    "ast": StatMemory("decay", 32.63, half_life=138.7, season=0.9942, team=0.5425),
    "oreb": StatMemory("decay", 73.83, half_life=237.9, season=0.9563, team=0.9999),
    "tov": StatMemory("decay", 264.0, half_life=254.7, season=0.8586, team=0.7933),
    "dreb": StatMemory("decay", 80.93, half_life=558.0, season=0.4282, team=0.9885),
    "stl": StatMemory("decay", 511.0, half_life=996.9, season=0.7607, team=0.9442),
    "blk": StatMemory("decay", 103.1, half_life=200.1, season=0.9998, team=1.0),
    "pf": NBA_STAT_MEMORY["pf"],
    "fg3_pct": StatMemory("decay", 111.2, half_life=1578.0, season=0.9896, team=0.9994),
    "mpg": StatMemory("decay", 0.5428, half_life=58.68, season=0.9999, team=0.1313),
}

#: The Kalman filter of every stat, from the same fit: ``NBA_STAT_MEMORY`` where that is one, and fouls' own.
NBA_STAT_KALMAN: dict[str, StatMemory] = {
    **NBA_STAT_MEMORY,
    "pf": StatMemory("kalman", 189.4, drift=2.675e-06, season=1.799e-08, team=0.0004825),
}

#: The first season a combiner learns from (1999-2000). The three before it only warm the filters up.
FIRST_SEASON: int = 2000

#: Fewer finished seasons than this and there is no combiner: the line falls back to ``NBA_STAT_MEMORY``.
MIN_SEASONS: int = 3


class CombineInputs:
    """Everything a combiner reads, computed once per games table.

    Args:
        games: :func:`~sportsdataverse.nba.nba_stat_memory.player_stat_games` output (sorted by player, then date).
        bio: One row per player and season with ``player_id``, ``season``, ``age`` and ``height_in``. A player
            who is absent gets the average player's age and height.
        decay: The decaying average per stat.
        kalman: The Kalman filter per stat.

    Raises:
        ValueError: If a stat has no memory in either form.

    Example:
        One line for a date::

            from sportsdataverse.nba.nba_stat_combine import CombineInputs, combined_stat_line, fit_stat_combiner
            inputs = CombineInputs(games, bio)
            combiner = fit_stat_combiner(inputs, 2013)
            line = combined_stat_line(inputs, combiner, dt.date(2013, 1, 15), 2013)
    """

    #: The first season whose games the inputs themselves learned nothing from; None when they learn nothing.
    learned_before: int | None = None

    def __init__(
        self,
        games: pl.DataFrame,
        bio: pl.DataFrame,
        *,
        decay: Mapping[str, StatMemory] = NBA_STAT_DECAY,
        kalman: Mapping[str, StatMemory] = NBA_STAT_KALMAN,
    ) -> None:
        if missing := sorted(set(STAT_EXPOSURE) - (set(decay) & set(kalman))):
            raise ValueError(f"no memory for {missing}")
        self.games = games
        self.seq = seq = GameSequence(games)
        self._memories = (decay, kalman)
        self._x = {s: games[f"{s}_x"].to_numpy() for s in STAT_EXPOSURE}
        self._n = {s: games[f"{s}_n"].to_numpy() for s in STAT_EXPOSURE}
        self._states = [
            {s: stat_state(seq, self._x[s], self._n[s], m[s]) for s in STAT_EXPOSURE} for m in self._memories
        ]
        career = games.select(
            career=pl.int_range(1, pl.len() + 1).over("player_id"),
            season=pl.int_range(1, pl.len() + 1).over("player_id", "season"),
            team=pl.int_range(1, pl.len() + 1).over("player_id", "team_id"),
        )
        self._career, self._season_games, self._team_games = (
            career[c].to_numpy().astype(np.float64) for c in career.columns
        )
        self._ten = {s: self._last_ten(s) for s in STAT_EXPOSURE}
        opening = games.group_by("season").agg(pl.col("game_date").min().cast(pl.Int32))
        self._opening: dict[int, int] = dict(opening.iter_rows())
        self._people = (
            bio.select(
                pl.col("player_id", "season").cast(pl.Int64),
                born=(pl.col("season") - pl.col("age")).cast(pl.Float64),
                height_in=pl.col("height_in").cast(pl.Float64),
            )
            .sort("season")
            .with_columns(pl.col("born", "height_in").forward_fill().over("player_id"))
        )

    def _person(self, rows: np.ndarray, seasons: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """Birth year and height as each row's season knew them: the player's latest biography row up to it."""
        asked = pl.DataFrame({"i": np.arange(rows.size), "player_id": self.seq.pid[rows], "season": seasons})
        known = (
            asked.with_columns(pl.col("player_id", "season").cast(pl.Int64))
            .sort("season")
            .join_asof(self._people, on="season", by="player_id", strategy="backward", check_sortedness=False)
            .sort("i")
        )
        return known["born"].to_numpy(), known["height_in"].to_numpy()

    def _last_ten(self, stat: str) -> np.ndarray:
        """The league-relative rate over each player's last ten games, 0 where there was no exposure in them."""
        k = self._career.astype(np.int64)
        i = np.arange(k.size)
        first = i - np.minimum(k, 10) + 1
        sums = [np.r_[0.0, np.cumsum(v)] for v in (self._x[stat], self._n[stat])]
        x, n = (c[i + 1] - c[first] for c in sums)
        some = n > 0.5  # exposures are whole numbers, so anything smaller is rounding
        rate: np.ndarray = np.zeros(k.size)
        rate[some] = x[some] / n[some]
        return rate

    def features(self, rows: np.ndarray, day: np.ndarray | int, season: np.ndarray | int) -> dict[str, np.ndarray]:
        """Each stat's feature matrix at ``day`` from ``rows``, each player's last game before it.

        Args:
            rows: Game rows.
            day: Days since 1970-01-01, one or per row.
            season: The season (end year) of ``day``, one or per row.

        Returns:
            ``{stat: matrix}``. The first two columns are the decaying average and the Kalman rate.
        """
        rates = [
            {s: stat_rate(self.seq, st[s], rows, day, season, m[s]) for s in STAT_EXPOSURE}
            for st, m in zip(self._states, self._memories, strict=True)
        ]
        seasons = np.broadcast_to(np.asarray(season), rows.shape)
        days = np.broadcast_to(np.asarray(day), rows.shape)
        opening = np.array([self._opening.get(int(s), 0) for s in np.unique(seasons)])
        start = opening[np.searchsorted(np.unique(seasons), seasons)]
        # A season with no game yet has not started: day 0.
        since = np.where(start > 0, np.maximum(days - start, 0), 0).astype(np.float64)
        born, height = self._person(rows, seasons)
        context = np.column_stack(
            [
                seasons - born,
                height,
                self._career[rows],
                np.where(self.seq.season[rows] == seasons, self._season_games[rows], 0.0),
                self._team_games[rows],
                since,
            ]
        )
        out = {}
        for s in STAT_EXPOSURE:
            others = [rates[1][o] for o in STAT_EXPOSURE if o != s]
            weights = [np.log1p(st[s][1][rows]) for st in self._states]
            out[s] = np.column_stack([rates[0][s], rates[1][s], *weights, self._ten[s][rows], *others, context])
        return out


@dataclass(frozen=True)
class StatCombiner:
    """A fitted combiner: one ridge and one set of trees per stat, for one season.

    Args:
        season: The season (end year) it forecasts. It has read nothing of that season or later.
        trained_on: The seasons it was fitted on.
        models: Per stat, the forecast's scale, the features' fill values and the fitted scaler, ridge and trees.
    """

    season: int
    trained_on: tuple[int, ...]
    models: Mapping[str, tuple[float, np.ndarray, Any, Any, Any]]

    def predict(self, features: Mapping[str, np.ndarray], *, trees: bool = True) -> dict[str, np.ndarray]:
        """The league-relative rate of every row of :meth:`CombineInputs.features`.

        Args:
            features: ``{stat: matrix}``.
            trees: Add the trees' part. ``False`` gives the ridge alone.

        Returns:
            ``{stat: rates}``.
        """
        out = {}
        for s, (scale, fill, scaler, ridge, boost) in self.models.items():
            x = features[s]
            if not len(x):
                out[s] = np.zeros(0)
                continue
            z = _scaled(x, scale, fill)
            p = ridge.predict(scaler.transform(z))
            out[s] = scale * (p + boost.predict(z) if trees else p)
        return out


def _scaled(x: np.ndarray, scale: float, fill: np.ndarray) -> np.ndarray:
    """``x`` with the stat's own two rates in units of ``scale`` and missing values filled."""
    x = np.where(np.isnan(x), fill, x)
    x[:, :2] /= scale
    return x


def fit_stat_combiner(
    inputs: CombineInputs,
    season: int,
    *,
    first: int = FIRST_SEASON,
    min_seasons: int = MIN_SEASONS,
    stats: Sequence[str] | None = None,
) -> StatCombiner | None:
    """Fit a season's combiner on every earlier season.

    Each training row is a player's game: the features as of that day against what came next, weighted by the
    game's exposure. The ridge's penalty is chosen by cross-validation, and the trees stop early on a held-out tenth.
    The trees are seeded, so the same games give the same model to rounding.

    Args:
        inputs: The games' :class:`CombineInputs`.
        season: The season (end year) to forecast. Its games are not read.
        first: The first season to learn from.
        min_seasons: Fewer finished seasons than this gives ``None``.
        stats: Fit only these stats (default all, which :func:`combined_stat_line` needs).

    Returns:
        A :class:`StatCombiner`, or ``None`` when there are too few earlier seasons.

    Raises:
        ValueError: If the inputs learned anything from ``season`` or a later one.

    Example:
        The model a 2012-13 rating would have used::

            combiner = fit_stat_combiner(CombineInputs(games, bio), 2013)
            print(combiner.trained_on)
    """
    if inputs.learned_before is not None and season < inputs.learned_before:
        raise ValueError(f"the inputs learned from games through {inputs.learned_before - 1}, too late for {season}")
    from sklearn.ensemble import HistGradientBoostingRegressor
    from sklearn.linear_model import RidgeCV
    from sklearn.preprocessing import StandardScaler

    seq = inputs.seq
    again = np.r_[False, seq.pid[1:] == seq.pid[:-1]] if seq.pid.size else np.zeros(0, dtype=bool)
    game = np.flatnonzero(again & (seq.season >= first) & (seq.season < season))
    trained_on = tuple(int(s) for s in np.unique(seq.season[game]))
    if len(trained_on) < min_seasons:
        return None
    features = inputs.features(game - 1, seq.day[game], seq.season[game])
    models = {}
    for s in stats or STAT_EXPOSURE:
        n = inputs._n[s][game]
        ok = n > 0
        x, w = features[s][ok], n[ok] / n[ok].mean()
        y = inputs._x[s][game][ok] / n[ok]
        scale = float(np.sqrt((w * y**2).mean()))
        known = ~np.isnan(x)
        fill = np.where(known, x, 0.0).sum(axis=0) / np.maximum(known.sum(axis=0), 1)
        z, y = _scaled(x, scale, fill), y / scale
        with warnings.catch_warnings():
            # A column that is one number (everyone's height in a height-free rating) can get a weighted variance a
            # rounding error below zero. sklearn warns on its square root, then scales the column by 1 as it does
            # for any constant one.
            warnings.filterwarnings("ignore", "invalid value encountered in sqrt", RuntimeWarning)
            scaler = StandardScaler().fit(z, sample_weight=w)
        if not np.isfinite(scaler.scale_).all():
            raise ValueError(f"the features of {s} have a column without a finite scale")
        ridge = RidgeCV(alphas=np.logspace(-3, 3, 10)).fit(scaler.transform(z), y, sample_weight=w)
        boost = HistGradientBoostingRegressor(
            learning_rate=0.03, max_iter=1000, min_samples_leaf=2000, early_stopping=True, random_state=42
        ).fit(z, y - ridge.predict(scaler.transform(z)), sample_weight=w)
        models[s] = (scale, fill, scaler, ridge, boost)
    return StatCombiner(season=season, trained_on=trained_on, models=models)


def combined_stat_line(
    inputs: CombineInputs,
    combiner: StatCombiner | None,
    as_of: dt.date,
    season: int,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Every player's combined, league-relative box line as of a date.

    Args:
        inputs: The games' :class:`CombineInputs`.
        combiner: The season's :func:`fit_stat_combiner` output. ``None`` gives the
            :func:`~sportsdataverse.nba.nba_stat_memory.stat_line` of ``NBA_STAT_MEMORY``.
        as_of: The date; only games before it count.
        season: The season (end year) the date belongs to.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        ``player_id`` (Int64) and :data:`~sportsdataverse.nba.nba_stat_memory.STAT_LINE_COLUMNS` (Float64), as
        ``stat_line`` returns them.

    Raises:
        ValueError: If the combiner was fitted for another season, or lacks a stat.

    Example:
        A line for the box prior::

            from sportsdataverse.nba.nba_box_prior import box_prior_features
            line = combined_stat_line(inputs, combiner, dt.date(2013, 1, 15), 2013)
            feats = box_prior_features(logs_p, logs_t, possessions, bio, line=line)
    """
    if combiner is None:
        frame = stat_line(inputs.games, NBA_STAT_MEMORY, as_of, season, seq=inputs.seq)
        assert isinstance(frame, pl.DataFrame)
    else:
        if combiner.season != season:
            raise ValueError(f"the combiner is for {combiner.season}, not {season}")
        if missing := sorted(set(STAT_EXPOSURE) - set(combiner.models)):
            raise ValueError(f"the combiner has no model for {missing}")
        rows = inputs.seq.last_before(as_of)
        day = (as_of - dt.date(1970, 1, 1)).days
        rate = combiner.predict(inputs.features(rows, day, season))
        frame = _line_frame(inputs.games, inputs.seq, rows, rate)
    return _as_pandas(frame) if return_as_pandas else frame
