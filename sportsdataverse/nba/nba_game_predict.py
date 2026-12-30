"""Closed-form pregame game predictions (margin / win prob / total) -- models ②③.

Phase 2 of the NBA/WNBA/G-League prediction & market stack: turns the
opponent-adjusted team ratings (:func:`~sportsdataverse.nba.nba_team_ratings.nba_team_ratings`)
into per-game expected margin, home win probability, and expected total via
the standard efficiency-margin closed forms. All league-specific numbers
(home-court advantage, margin sigma, pace/rating anchors) come from
:func:`sportsdataverse.nba.nba_prediction_constants.get_constants`, so the
functions are league-agnostic (``league_id="00"``/``"10"``/``"20"``).

*(T7.2-shared)*: :func:`expected_possessions`, :func:`predict_margin`,
:func:`win_prob_from_margin`, and :func:`predict_total` are the identical
closed forms used by the MBB (``mbb_game_predict``) and CFB
(``cfb_game_predict``) sibling spines -- a prime candidate for the future
cross-league infra factor-out (T7.2). Pregame win probability is the
closed-form co-product of the spread model, not a separate trained model
(mirrors the MBB/CFB design decision).
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from functools import cache
from importlib.resources import files
from typing import Any, ClassVar, Literal, overload

import numpy as np
import pandas as pd
import polars as pl
from scipy.special import expit
from scipy.stats import norm

from sportsdataverse._common.ratings import align_team_ids, season_pace
from sportsdataverse.nba.nba_prediction_constants import get_constants

__all__ = [
    "expected_possessions",
    "in_game_features",
    "nba_in_game_win_prob",
    "nba_predict_games",
    "predict_margin",
    "predict_total",
    "win_prob_from_margin",
]


def expected_possessions(
    home_pace: float, away_pace: float, *, league_id: str = "00", avg_pace: float | None = None
) -> float:
    """Expected regulation possessions for a matchup: ``home_pace * away_pace / avg_pace``.

    Args:
        home_pace: Home team's adjusted pace (possessions per regulation game).
        away_pace: Away team's adjusted pace.
        league_id: ``"00"`` NBA / ``"10"`` WNBA / ``"20"`` G-League -- selects
            the default average pace.
        avg_pace: The season's average pace. ``None`` uses the league constant, the 2024 average.

    Returns:
        Expected possessions for the matchup in regulation.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_predict import expected_possessions
            expected_possessions(100.0, 98.0)
    """
    return home_pace * away_pace / (get_constants(league_id).avg_pace if avg_pace is None else avg_pace)


def predict_margin(
    home_net: float,
    away_net: float,
    *,
    home_pace: float,
    away_pace: float,
    neutral: bool = False,
    league_id: str = "00",
) -> float:
    """Expected home-minus-away margin from two adjusted net ratings.

    The AdjNet difference (points/100 possessions) is scaled by
    ``home_pace * away_pace / margin_pace`` before the home-court advantage
    is added. ``margin_pace`` is the league's fixed margin divisor, not the season's
    average pace :func:`predict_total` uses.

    Args:
        home_net: Home team's adjusted net rating (``adj_net_rtg``).
        away_net: Away team's adjusted net rating.
        home_pace: Home team's adjusted pace.
        away_pace: Away team's adjusted pace.
        neutral: True for a neutral-site game (no home-court advantage).
        league_id: ``"00"``/``"10"``/``"20"`` -- selects the fitted HFA and ``margin_pace``.

    Returns:
        Expected margin in points (positive favors the home team).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_predict import predict_margin
            predict_margin(10.0, -2.0, home_pace=100.0, away_pace=98.0, neutral=False)
    """
    c = get_constants(league_id)
    poss = expected_possessions(home_pace, away_pace, league_id=league_id, avg_pace=c.margin_pace)
    hfa = 0.0 if neutral else c.hfa
    return float((home_net - away_net) * poss / 100.0 + hfa)


def win_prob_from_margin(exp_margin: float, *, league_id: str = "00") -> float:
    """Home win probability from an expected margin (normal-CDF closed form).

    Args:
        exp_margin: Expected home-minus-away margin in points.
        league_id: ``"00"``/``"10"``/``"20"`` -- selects the fitted margin sigma.

    Returns:
        Probability the home team wins, in ``(0, 1)``.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_predict import win_prob_from_margin
            win_prob_from_margin(5.0)
    """
    return float(norm.cdf(exp_margin / get_constants(league_id).margin_sd))


def predict_total(
    home_off: float,
    home_def: float,
    away_off: float,
    away_def: float,
    home_pace: float,
    away_pace: float,
    *,
    league_id: str = "00",
    avg_pace: float | None = None,
) -> float:
    """Expected total points from adjusted ratings and paces.

    Expected possessions are :func:`expected_possessions` times the league's
    ``game_length`` (a real total includes overtime); each side's
    expected points per 100 possessions blend its offense with the
    opponent's defense (``0.5 * (off + opp_def)``).

    Args:
        home_off: Home adjusted offensive rating (points/100 poss).
        home_def: Home adjusted defensive rating.
        away_off: Away adjusted offensive rating.
        away_def: Away adjusted defensive rating.
        home_pace: Home team's adjusted pace.
        away_pace: Away team's adjusted pace.
        league_id: ``"00"``/``"10"``/``"20"`` -- selects the game length and the default average pace.
        avg_pace: The season's average pace. ``None`` uses the league constant, the 2024 average.

    Returns:
        Expected combined points scored by both teams.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_predict import predict_total
            predict_total(118.0, 108.0, 110.0, 112.0, 100.0, 98.0)
    """
    poss = expected_possessions(home_pace, away_pace, league_id=league_id, avg_pace=avg_pace)
    poss *= get_constants(league_id).game_length
    home_pts = 0.5 * (home_off + away_def) * poss / 100.0
    away_pts = 0.5 * (away_off + home_def) * poss / 100.0
    return float(home_pts + away_pts)


@overload
def nba_predict_games(
    games: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    league_id: str = "00",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def nba_predict_games(
    games: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    league_id: str = "00",
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def nba_predict_games(
    games: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    league_id: str = "00",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Vectorized pregame predictions for a schedule of games.

    Joins the ratings frame twice (home/away) and applies the closed-form
    :func:`predict_margin` / :func:`win_prob_from_margin` / :func:`predict_total`
    math column-wise.

    Args:
        games: One row per game with ``game_id``, ``home_team_id``,
            ``away_team_id`` and optionally ``neutral_site`` (missing column
            means every game is a true home game). ESPN's ``home_id`` / ``away_id``
            (what the package schedules ship) are accepted, and the team ids are cast to
            the dtype of ``ratings['team_id']`` (an integer id becomes text, never through a float).
        ratings: One row per team with ``team_id, adj_off_rtg, adj_def_rtg,
            adj_net_rtg, adj_pace`` (the :func:`~sportsdataverse.nba.nba_team_ratings.nba_team_ratings`
            output for one season/as-of date). Pass the whole league: the season's average pace in ``exp_total`` is the
            mean of these ratings, weighted by ``games`` (without that column, or with
            fewer than five teams, the league constant).
        league_id: ``"00"``/``"10"``/``"20"``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per input game (``home_team_id`` / ``away_team_id`` in the ratings' id
        dtype, also when the input named them ``home_id`` / ``away_id``): ``game_id, home_team_id, away_team_id,
        exp_margin, home_win_prob, exp_total``. Games whose teams are
        missing from ``ratings`` carry nulls.

    Raises:
        ValueError: If a team id has no safe cast to ``ratings['team_id']``'s dtype, or
            if ``ratings`` has duplicate ``team_id`` rows (e.g. multiple
            seasons passed at once).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_predict import nba_predict_games
            from sportsdataverse.nba.nba_team_ratings import nba_team_ratings
            preds = nba_predict_games(games, nba_team_ratings(2024))
    """
    games = align_team_ids(games, ratings, label="nba_predict_games")
    if ratings.get_column("team_id").n_unique() != ratings.height:
        raise ValueError("ratings must have one row per team_id (pass a single season/as-of frame)")

    c = get_constants(league_id)
    out = games if "neutral_site" in games.columns else games.with_columns(pl.lit(False).alias("neutral_site"))
    for side in ("home", "away"):
        rat = ratings.select(
            pl.col("team_id").alias(f"{side}_team_id"),
            pl.col("adj_off_rtg").alias(f"{side}_adj_off_rtg"),
            pl.col("adj_def_rtg").alias(f"{side}_adj_def_rtg"),
            pl.col("adj_net_rtg").alias(f"{side}_adj_net_rtg"),
            pl.col("adj_pace").alias(f"{side}_adj_pace"),
        )
        out = out.join(rat, on=f"{side}_team_id", how="left")

    hfa = pl.when(pl.col("neutral_site") == True).then(0.0).otherwise(c.hfa)  # noqa: E712
    paces = pl.col("home_adj_pace") * pl.col("away_adj_pace")
    margin_poss = paces / c.margin_pace
    total_poss = paces / season_pace(ratings, "adj_pace", c.avg_pace) * c.game_length
    out = out.with_columns(
        ((pl.col("home_adj_net_rtg") - pl.col("away_adj_net_rtg")) * margin_poss / 100.0 + hfa).alias("exp_margin"),
        (
            (0.5 * (pl.col("home_adj_off_rtg") + pl.col("away_adj_def_rtg"))) * total_poss / 100.0
            + (0.5 * (pl.col("away_adj_off_rtg") + pl.col("home_adj_def_rtg"))) * total_poss / 100.0
        ).alias("exp_total"),
    )
    wp = norm.cdf(out.get_column("exp_margin").to_numpy() / c.margin_sd)
    out = out.with_columns(
        pl.when(pl.col("exp_margin").is_not_null())
        .then(pl.Series("home_win_prob", wp, dtype=pl.Float64))
        .otherwise(None)
        .alias("home_win_prob")
    )
    result = out.select("game_id", "home_team_id", "away_team_id", "exp_margin", "home_win_prob", "exp_total")
    return result.to_pandas() if return_as_pandas else result


# --- Model ④: native in-game win probability (trained logistic + bundled artifact) ---
#
# NOTE (gate scope): the plan's concurrent oracle was the stats.nba.com
# ``winprobabilitypbp`` HOME_PCT feed. That endpoint is DEAD (HTTP 500 on every
# correctly-formed request; hoopR's own nba_winprobabilitypbp() is
# lifecycle::deprecate_stop()-ed as of 3.0.0, replaced by nba_playbyplayv3()).
# So gate (b) "MAE vs native winprobabilitypbp" is unobtainable; this model is
# gated ONLY on gate (a) -- per-probability-decile realized-outcome calibration. See
# tests/fixtures/nba_prediction/README.md + the SDD ledger for the retirement note.

# The WNBA booster's inputs (in_game_features returns these plus sec_left / sqrt_sec_left). In the final
# minute the clock reaches the model only through margin_per_sqrt_sec, which is fit under a +1 monotone
# constraint, so at a fixed lead, prior and possession the WP can only move toward the leader as the clock
# runs down (sqrt_sec_left_60 is constant there). Fitting script: tools/models/nba_prediction/train_in_game_wp.py.
_IN_GAME_FEATURES = ["score_diff", "sqrt_sec_left_60", "pregame_logit", "home_has_ball", "margin_per_sqrt_sec"]


@dataclass(frozen=True)
class _ClockFormula:
    """The NBA in-game model: a logistic in five terms of the lead, the clock and the pregame logit.

    With ``r`` the share of regulation left and ``z = lead / sqrt(seconds left + 1)``, the terms are ``z``,
    ``z * sqrt(r)``, ``z * r``, ``logit * sqrt(r')`` and ``logit * r'``, where ``r'`` stops shrinking at one
    minute so a fixed lead only gains on the prior inside the last minute. No intercept: an even game that is
    tied is 50%. It replaced a booster that answered 0.04% to 99.7% by the pregame number alone at the extremes,
    where its leaves held a handful of games.

    The methods are the xgboost booster's (``feature_names``, ``attr``, ``inplace_predict``), so the fitting,
    card and test code reads either model the same way.
    """

    regulation_seconds: float
    coef: tuple[float, ...]
    attributes: dict[str, str]

    feature_names: ClassVar[list[str]] = ["score_diff", "sec_left", "pregame_logit"]
    TERMS: ClassVar[list[str]] = ["z", "z_sqrt_r", "z_r", "logit_sqrt_r60", "logit_r60"]

    @staticmethod
    def terms(x: np.ndarray, regulation_seconds: float) -> np.ndarray:
        """The five terms for rows of ``feature_names``."""
        lead, sec, logit = np.asarray(x, dtype=float).T
        sec = np.clip(sec, 0.0, regulation_seconds)
        r, r60 = sec / regulation_seconds, np.maximum(sec, 60.0) / regulation_seconds
        z = lead / np.sqrt(sec + 1.0)
        out: np.ndarray = np.column_stack([z, z * np.sqrt(r), z * r, logit * np.sqrt(r60), logit * r60])
        return out

    def attr(self, key: str) -> str | None:
        return self.attributes.get(key)

    def inplace_predict(self, x: np.ndarray) -> np.ndarray:
        p: np.ndarray = expit(self.terms(x, self.regulation_seconds) @ np.asarray(self.coef))
        return p

    @classmethod
    def from_json(cls, block: dict[str, Any]) -> _ClockFormula:
        if (
            block["features"] != cls.feature_names
            or block["terms"] != cls.TERMS
            or len(block["coef"]) != len(cls.TERMS)
        ):
            raise ValueError("the in-game WP artifact's features or terms are not the ones this version computes")
        regulation = float(block["regulation_seconds"])
        coef = tuple(block["coef"])
        if not np.isfinite(regulation) or regulation <= 0 or not np.isfinite(coef).all():
            raise ValueError("the in-game WP artifact requires a positive finite clock and finite coefficients")
        return cls(regulation, coef, dict(block["attributes"]))


def in_game_features(pbp: pl.DataFrame, pregame_home_prob: float) -> pl.DataFrame:
    """Per-play in-game win-probability features from a ``load_nba_pbp`` frame.

    Args:
        pbp: Play-by-play frame with ``start_game_seconds_remaining``,
            ``home_score``, ``away_score``, ``team_id`` (event team) and
            ``home_team_id`` (the ``load_nba_pbp`` schema).
        pregame_home_prob: The pregame home win probability (e.g. from
            :func:`win_prob_from_margin`), encoded as a constant logit column.
            Clipped to ``[1e-6, 1 - 1e-6]`` so a saturated CDF (exact 0/1)
            cannot crash the logit.

    Returns:
        One row per input play: ``score_diff`` (home - away), ``sec_left``
        (clipped at 0 -- overtime plays count as 0 seconds left),
        ``sqrt_sec_left``, ``pregame_logit``, ``home_has_ball`` (``Int8``;
        dead-ball / unknown-team plays are 0), ``margin_per_sqrt_sec``
        (``score_diff / sqrt(sec_left + 1)``: the lead measured against the
        time left, so a fixed lead grows as the clock runs down) and
        ``sqrt_sec_left_60`` (``sqrt(max(sec_left, 60))``: the clock with the
        final minute folded into ``margin_per_sqrt_sec``).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_predict import in_game_features
            from sportsdataverse.nba.nba_loaders import load_nba_pbp
            pbp = load_nba_pbp([2024]).filter(pl.col("game_id") == 401585828)
            feats = in_game_features(pbp, 0.62)
    """
    p = min(max(pregame_home_prob, 1e-6), 1.0 - 1e-6)  # norm.cdf saturates to exact 0/1 for extreme margins
    logit = math.log(p / (1.0 - p))
    sec = pl.col("start_game_seconds_remaining").cast(pl.Float64).clip(lower_bound=0.0)
    diff = (pl.col("home_score") - pl.col("away_score")).cast(pl.Float64)
    return pbp.select(
        diff.alias("score_diff"),
        sec.alias("sec_left"),
        sec.sqrt().alias("sqrt_sec_left"),
        pl.lit(logit, dtype=pl.Float64).alias("pregame_logit"),
        (pl.col("team_id") == pl.col("home_team_id")).fill_null(False).cast(pl.Int8).alias("home_has_ball"),
        (diff / (sec + 1.0).sqrt()).alias("margin_per_sqrt_sec"),
        sec.clip(lower_bound=60.0).sqrt().alias("sqrt_sec_left_60"),
    )


@cache
def _load_in_game_artifact(league_id: str = "00") -> dict[str, Any]:
    """Bundled per-``league_id`` in-game-WP artifact (no first-use download).

    Detects the model kind by the ``in_game_wp_artifact`` extension in
    LEAGUE_CONSTANTS: ``.json`` -> :class:`_ClockFormula` (the shipped NBA model);
    ``.ubj`` -> an xgboost booster (the shipped WNBA model).
    """
    name = get_constants(league_id).in_game_wp_artifact
    path = files("sportsdataverse.nba") / "models" / name
    if not path.is_file():
        raise FileNotFoundError(
            f"no bundled in-game-WP artifact {name!r} for league_id={league_id!r}. "
            "Only NBA ('00') and WNBA ('10') ship a trained artifact; G-League ('20') is "
            "param-only / unfixtured (no ESPN G-League data source to fit or gate it)."
        )
    if name.endswith(".json"):
        formula = _ClockFormula.from_json(json.loads(path.read_text(encoding="utf-8")))
        return {"kind": "formula", "booster": formula, "features": formula.feature_names}
    try:
        import xgboost as xgb  # optional dep, only the tree artifact needs it
    except ImportError as exc:  # pragma: no cover - exercised only when xgboost is absent
        raise ImportError(
            "nba_in_game_win_prob needs xgboost for the bundled tree artifact; "
            "install via 'pip install sportsdataverse[models]' or 'pip install xgboost'"
        ) from exc
    booster = xgb.Booster()
    booster.load_model(bytearray(path.read_bytes()))
    return {"kind": "xgboost", "booster": booster, "features": booster.feature_names}


@overload
def nba_in_game_win_prob(
    pbp: pl.DataFrame,
    pregame_home_prob: float,
    *,
    league_id: str = "00",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def nba_in_game_win_prob(
    pbp: pl.DataFrame,
    pregame_home_prob: float,
    *,
    league_id: str = "00",
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def nba_in_game_win_prob(
    pbp: pl.DataFrame,
    pregame_home_prob: float,
    *,
    league_id: str = "00",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Per-play home win probability from the bundled in-game model.

    Scores :func:`in_game_features` through the committed artifact, fit by
    ``tools/models/nba_prediction/train_in_game_wp.py``. The NBA's
    (``sportsdataverse/nba/models/nba_in_game_wp.json``) is a logistic formula in the lead, the clock and the
    pregame number (fit on 2013-2023 and 2025, held out on 2026); possession is returned but not read. The
    WNBA's (``wnba_in_game_wp.ubj``) is a shallow monotone-constrained xgboost booster (2021-2024, held out on
    2025). Within the final minute both move toward the leader as time runs out at a fixed lead. This is the raw
    model output: it never applies the game result. ``nba_game_page.score_win_prob`` sets the
    last play of a finished game to the result, and that settle step is small now but
    not always zero (the WNBA booster saturates near 0.99 for a lead of 5 or more).

    Gate note: the plan's concurrent oracle (stats.nba.com
    ``winprobabilitypbp`` HOME_PCT) is a dead endpoint, so this model is
    validated ONLY on realized-outcome calibration, not against a native WP
    feed. See the fixtures README + SDD ledger.

    Args:
        pbp: Play-by-play for ONE game in the ``load_nba_pbp`` schema
            (``start_game_seconds_remaining``, ``home_score``, ``away_score``,
            ``team_id``, ``home_team_id``).
        pregame_home_prob: Pregame home win probability (e.g. from
            :func:`win_prob_from_margin`).
        league_id: ``"00"`` NBA / ``"10"`` WNBA / ``"20"`` G-League (selects
            the bundled artifact).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per play: the :func:`in_game_features` columns plus ``home_win_prob``. For the NBA it is null on a
        play with no score or clock.

    Raises:
        ImportError: If the bundled artifact is an xgboost ``.ubj`` (the WNBA's) and
            ``xgboost`` is not installed.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_predict import nba_in_game_win_prob
            from sportsdataverse.nba.nba_loaders import load_nba_pbp
            pbp = load_nba_pbp([2024]).filter(pl.col("game_id") == 401585828)
            wp = nba_in_game_win_prob(pbp, 0.62)
    """
    art = _load_in_game_artifact(league_id)
    feats = in_game_features(pbp, pregame_home_prob)
    X = feats.select(art["features"]).to_numpy()
    p = art["booster"].inplace_predict(X)
    out = feats.with_columns(pl.Series("home_win_prob", p).cast(pl.Float64).fill_nan(None))
    return out.to_pandas() if return_as_pandas else out
