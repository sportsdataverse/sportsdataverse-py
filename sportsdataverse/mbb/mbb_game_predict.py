"""Closed-form pregame game predictions (margin / win prob / total).

Phase 2 of the MBB/WBB prediction & tournament stack: turns the
opponent-adjusted team ratings (``mbb_team_ratings``) into per-game expected
margin, home win probability, and expected total via the standard
efficiency-margin closed forms. All league-specific numbers (home-court
advantage, margin sigma, tempo/efficiency anchors) come from
:func:`sportsdataverse.mbb.mbb_prediction_constants.get_constants`, so the
functions are league-agnostic (``league="mens"`` / ``"womens"``).
"""

from __future__ import annotations

import json
import warnings
from functools import cache
from importlib.resources import files
from typing import Any, Literal, overload

import numpy as np
import pandas as pd
import polars as pl
from scipy.stats import norm

from sportsdataverse._common.ratings import align_team_ids, season_pace
from sportsdataverse.mbb.mbb_prediction_constants import get_constants
from sportsdataverse.nba.nba_game_predict import in_game_features as nba_in_game_features

__all__ = [
    "in_game_features",
    "mbb_in_game_win_prob",
    "mbb_predict_games",
    "predict_margin",
    "predict_total",
    "win_prob_from_margin",
]


@cache
def _load_wp_artifact(league: str) -> dict[str, Any]:
    """Bundled in-game WP artifact: ``.ubj`` xgboost booster or ``.json`` logistic."""
    name = get_constants(league).in_game_wp_artifact
    path = files("sportsdataverse.mbb") / "models" / name
    if name.endswith(".json"):
        return {"kind": "logistic", **json.loads(path.read_text(encoding="utf-8"))}
    try:
        import xgboost as xgb  # optional dep, only the tree artifact needs it
    except ImportError as exc:  # pragma: no cover
        raise ImportError(
            "mbb_in_game_win_prob requires xgboost for the bundled tree artifact; "
            "install it via 'pip install sportsdataverse[models]'"
        ) from exc
    booster = xgb.Booster()
    booster.load_model(bytearray(path.read_bytes()))
    features = booster.feature_names
    if not features or len(features) != booster.num_features() or len(set(features)) != len(features):
        raise ValueError("in-game WP artifact requires a unique name for every feature")
    return {"kind": "xgboost", "booster": booster, "features": features}


def in_game_features(pbp: pl.DataFrame, pregame_home_prob: float) -> pl.DataFrame:
    """Per-play in-game win-probability features from a ``load_mbb_pbp`` frame.

    Args:
        pbp: Play-by-play frame with ``start_game_seconds_remaining``,
            ``home_score``, ``away_score``, ``team_id`` (event team),
            ``home_team_id``, ``type_text``, ``scoring_play`` and
            ``shooting_play`` (the ``load_mbb_pbp`` schema), in play order.
        pregame_home_prob: The pregame home win probability (e.g. from
            :func:`win_prob_from_margin`), encoded as a constant logit column.
            Clipped to ``[1e-6, 1 - 1e-6]`` so a saturated CDF (exact 0/1)
            cannot crash the logit.

    Returns:
        One row per input play: ``score_diff`` (home - away), ``sec_left``
        (clipped at 0 -- overtime plays count as 0 seconds left; the game page
        gives overtime plays the period clock first), ``sqrt_sec_left``,
        ``pregame_logit``, ``home_has_ball`` (``Int8``; the event team is the
        home team; dead-ball / unknown-team plays are 0), ``margin_per_sqrt_sec``
        (``score_diff / sqrt(sec_left + 1)``), ``sqrt_sec_left_60``
        (``sqrt(max(sec_left, 60))``) and ``home_possession`` (``Int8``: who has
        the ball after the play, ``1`` home, ``-1`` away, ``0`` unknown; ``0``
        on every row when ``type_text``, ``scoring_play`` or ``shooting_play``
        is missing). The NBA / WNBA columns
        (:func:`sportsdataverse.nba.nba_game_predict.in_game_features`) plus
        ``home_possession``, which the college model reads in place of
        ``home_has_ball`` (the event team of a made basket gives up the ball).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_game_predict import in_game_features
            from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
            pbp = load_mbb_pbp([2024]).filter(pl.col("game_id") == 401638643)
            feats = in_game_features(pbp, 0.62)
    """
    return nba_in_game_features(pbp, pregame_home_prob).with_columns(_home_possession(pbp))


# Plays after which the event team (``team_id``) has the ball, and plays after which its opponent
# does. Measured on the 2025 MBB and WBB releases (a training season): the event team takes the next
# field-goal attempt after 75-81% of rebounds and steals, and after 20-31% of made field goals,
# lost-ball turnovers and free throws. Fouls, blocks, substitutions and timeouts are near 50% and do
# not change the state. ``home_has_ball`` (the event team is home) is the wrong sign after a made
# basket. A jump ball's play text names its winner, but the feed's team on it is the winner only half
# the time (0.51), so it is read as unknown. A free throw ends its trip (the ball goes over) only when
# the previous play, substitutions and timeouts skipped, is a free throw or a made field goal by the
# same team (the second of two, an and-one); otherwise the shooter keeps the ball for the next attempt
# (NCAA rule 8-4). On 2025 free-throw rows that reads the next offensive action's team 0.739 (MBB) /
# 0.737 (WBB) of the time, against 0.534 / 0.522 for "every free throw gives the ball over".
_GAINS_BALL = ("Defensive Rebound", "Offensive Rebound", "Steal")
_UNKNOWN_AFTER = ("End Period", "End Game", "Jumpball", "Dead Ball Rebound")
_NOT_A_PLAY = ("Substitution", "ShortTimeOut", "RegularTimeOut", "OfficialTVTimeOut")
# The college boosters' inputs, in order (the NBA / WNBA list with ``home_possession`` in place of
# ``home_has_ball``). Fitting script: tools/models/mbb_prediction/train_in_game_wp.py.
_CBB_IN_GAME_FEATURES = ["score_diff", "sqrt_sec_left_60", "pregame_logit", "home_possession", "margin_per_sqrt_sec"]


def _home_possession(pbp: pl.DataFrame) -> pl.Series:
    """Who has the ball after each play: ``1`` home, ``-1`` away, ``0`` unknown (``Int8``).

    Causal: each value reads only its own play and earlier plays of the same game, so a live game's
    latest play gets the same value it will have in the finished game. A rebound or steal gives the
    ball to the event team; a made field goal or a turnover gives it to the other team. A free throw
    gives it to the other team when it ends the trip (the previous play, substitutions and timeouts
    skipped, is a free throw or a made field goal by the same team), and otherwise leaves it with the
    shooter. A missed field goal (the rebound is pending), a jump ball, a dead-ball rebound or the end
    of a period or game makes it unknown; any other play (fouls, blocks, substitutions, timeouts) keeps the
    previous state. The first play of a game starts unknown.

    Args:
        pbp: Play-by-play in play order with ``team_id``, ``home_team_id``, ``type_text``,
            ``scoring_play`` and ``shooting_play``. With ``game_id`` the state is carried per game.

    Returns:
        ``home_possession`` (``Int8``), one value per input row. A frame missing any of the play
        columns gets ``0`` on every row, with a ``UserWarning`` naming them: the college boosters
        then score every play as possession unknown. A play with no team (``team_id`` null or ``0``)
        or no ``home_team_id`` is unknown when it would set the state, and a free throw right after
        a play with no team does not end the trip.

    Warns:
        UserWarning: If any of ``type_text``, ``scoring_play``, ``shooting_play``, ``team_id`` or
            ``home_team_id`` is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mbb.mbb_game_predict import _home_possession
            from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
            pbp = load_mbb_pbp([2024]).filter(pl.col("game_id") == 401638643)
            pbp.with_columns(_home_possession(pbp)).select("text", "home_possession")
    """
    need = ("team_id", "home_team_id", "type_text", "scoring_play", "shooting_play")
    missing = [c for c in need if c not in pbp.columns]
    if missing:
        warnings.warn(
            f"home_possession: no {missing} in the play-by-play; possession is unknown (0) on every play",
            UserWarning,
            stacklevel=2,
        )
        return pl.Series("home_possession", [0] * pbp.height, dtype=pl.Int8)
    # a play with no team: null, or the 0 the score rows use for a team-less play
    team_known = pl.col("team_id").is_not_null() & ~(pl.col("team_id").cast(pl.Int64, strict=False) == 0).fill_null(
        False
    )
    no_side = ~team_known | pl.col("home_team_id").is_null()
    side = pl.when(no_side).then(None).when(pl.col("team_id") == pl.col("home_team_id"))
    side = side.then(pl.lit(1, dtype=pl.Int8)).otherwise(pl.lit(-1, dtype=pl.Int8))

    def by_game(e: pl.Expr) -> pl.Expr:
        return e.over("game_id") if "game_id" in pbp.columns else e

    ft = pl.col("type_text").str.contains("FreeThrow", literal=True).fill_null(False)
    made = pl.col("scoring_play").cast(pl.Boolean).fill_null(False)
    fga = pl.col("shooting_play").cast(pl.Boolean).fill_null(False) & ~ft
    # the previous play that is a play (substitutions and timeouts skipped): was it a free throw or a
    # made field goal, and whose
    play = ~pl.col("type_text").is_in(_NOT_A_PLAY).fill_null(False)
    prev_ft = by_game(pl.when(play).then(ft).otherwise(None).shift(1).forward_fill()).fill_null(False)
    prev_fg = by_game(pl.when(play).then(fga & made).otherwise(None).shift(1).forward_fill()).fill_null(False)
    prev_team = by_game(pl.when(play).then(pl.col("team_id")).otherwise(None).shift(1).forward_fill())
    # the previous play's team must be known: a team-less play is not read as an earlier play's team
    prev_known = by_game(pl.when(play).then(team_known).otherwise(None).shift(1).forward_fill()).fill_null(False)
    trip_ends = ft & (prev_ft | prev_fg) & prev_known & (prev_team == pl.col("team_id")).fill_null(False)
    gains = pl.col("type_text").is_in(_GAINS_BALL).fill_null(False) | (ft & ~trip_ends)
    gives = (fga & made) | trip_ends | pl.col("type_text").str.contains("Turnover", literal=True).fill_null(False)
    unknown = (fga & ~made) | pl.col("type_text").is_in(_UNKNOWN_AFTER).fill_null(False)
    state = (
        pl.when(gains)
        .then(side.fill_null(0))
        .when(gives)
        .then((-side).fill_null(0))
        .when(unknown)
        .then(pl.lit(0, dtype=pl.Int8))
        .otherwise(None)
    )
    carried = by_game(state.forward_fill())
    return pbp.select(carried.fill_null(0).cast(pl.Int8).alias("home_possession")).to_series()


@overload
def mbb_in_game_win_prob(
    pbp: pl.DataFrame,
    pregame_home_prob: float,
    *,
    league: str = "mens",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def mbb_in_game_win_prob(
    pbp: pl.DataFrame,
    pregame_home_prob: float,
    *,
    league: str = "mens",
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def mbb_in_game_win_prob(
    pbp: pl.DataFrame,
    pregame_home_prob: float,
    *,
    league: str = "mens",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Per-play home win probability from the bundled in-game model.

    Scores :func:`in_game_features` through the committed artifact
    (``sportsdataverse/mbb/models/mbb_in_game_wp.ubj`` men's,
    ``wbb_in_game_wp.ubj`` women's): a shallow monotone-constrained xgboost
    booster fit by ``tools/models/mbb_prediction/train_in_game_wp.py`` on
    2022, 2023 and 2025, held out on 2026 (2024, the pregame constants' fit
    season and the confirmation season, is in neither). It is the NBA / WNBA model's contract, except that
    the college booster reads ``home_possession`` (who has the ball) in place of ``home_has_ball``: within
    the final minute the clock reaches the model only through
    ``margin_per_sqrt_sec``, so at a fixed lead and possession the probability moves toward
    the leader as time runs out. This is the raw model output: it never
    applies the game result (``nba_game_page.score_win_prob`` settles a
    finished game's last play).

    Args:
        pbp: Play-by-play for ONE game in the ``load_mbb_pbp`` schema
            (``start_game_seconds_remaining``, ``home_score``, ``away_score``,
            ``team_id``, ``home_team_id``, ``type_text``, ``scoring_play``,
            ``shooting_play``), in play order. Without any of the three play columns
            ``home_possession`` is 0 (unknown) on every row, with a ``UserWarning``.
        pregame_home_prob: Pregame home win probability (e.g. from
            :func:`win_prob_from_margin`).
        league: ``"mens"`` or ``"womens"`` (selects the bundled artifact).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per play: the :func:`in_game_features` columns plus ``home_win_prob``.

    Raises:
        ImportError: If the bundled artifact is an xgboost tree (``.ubj``) and
            ``xgboost`` is not installed (``pip install sportsdataverse[models]``).

    Warns:
        UserWarning: If ``pbp`` lacks a play column ``home_possession`` reads (see Args).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mbb.mbb_game_predict import mbb_in_game_win_prob
            from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
            pbp = load_mbb_pbp([2024]).filter(pl.col("game_id") == 401638643)
            wp = mbb_in_game_win_prob(pbp, 0.62)
    """
    art = _load_wp_artifact(league)
    feats = in_game_features(pbp, pregame_home_prob)
    X = feats.select(art["features"]).to_numpy()
    if art["kind"] == "xgboost":
        p = art["booster"].inplace_predict(X)
    else:
        z = X @ np.asarray(art["coef"], dtype=float) + float(art["intercept"])
        p = 1.0 / (1.0 + np.exp(-z))
    out = feats.with_columns(pl.Series("home_win_prob", p).cast(pl.Float64))
    return out.to_pandas() if return_as_pandas else out


def predict_margin(
    home_adj_em: float,
    away_adj_em: float,
    neutral: bool = False,
    *,
    league: str = "mens",
) -> float:
    """Expected home-minus-away margin from two adjusted efficiency margins.

    The AdjEM difference is scaled by the league's fitted ``em_scale`` (AdjEM
    is per-100-possessions; a game margin scales by roughly tempo/100, further
    attenuated for as-of estimation noise) before the home-court advantage is
    added.

    Args:
        home_adj_em: Home team's adjusted efficiency margin (points / 100 poss).
        away_adj_em: Away team's adjusted efficiency margin.
        neutral: True for a neutral-site game (no home-court advantage).
        league: ``"mens"`` or ``"womens"`` (selects the fitted em_scale / HFA).

    Returns:
        Expected margin in points (positive favors the home team).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_game_predict import predict_margin
            predict_margin(20.0, 10.0)
    """
    c = get_constants(league)
    hfa = 0.0 if neutral else c.hfa
    return float(c.em_scale * (home_adj_em - away_adj_em) + hfa)


def win_prob_from_margin(exp_margin: float, *, league: str = "mens") -> float:
    """Home win probability from an expected margin (normal-CDF closed form).

    Args:
        exp_margin: Expected home-minus-away margin in points.
        league: ``"mens"`` or ``"womens"`` (selects the fitted margin sigma).

    Returns:
        Probability the home team wins, in ``(0, 1)``.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_game_predict import win_prob_from_margin
            win_prob_from_margin(5.0)
    """
    return float(norm.cdf(exp_margin / get_constants(league).margin_sd))


def predict_total(
    home_adj_o: float,
    home_adj_d: float,
    away_adj_o: float,
    away_adj_d: float,
    home_tempo: float,
    away_tempo: float,
    *,
    league: str = "mens",
    avg_tempo: float | None = None,
) -> float:
    """Expected total points from adjusted efficiencies and tempos.

    Expected possessions are ``home_tempo * away_tempo / avg_tempo`` per 40 minutes, times the
    league's ``game_length`` (a real total includes overtime); each side's expected points per 100 possessions blend its offense with the
    opponent's defense (``0.5 * (off + opp_def)``).

    Args:
        home_adj_o: Home adjusted offensive efficiency (points / 100 poss).
        home_adj_d: Home adjusted defensive efficiency.
        away_adj_o: Away adjusted offensive efficiency.
        away_adj_d: Away adjusted defensive efficiency.
        home_tempo: Home adjusted tempo (possessions per 40 minutes).
        away_tempo: Away adjusted tempo.
        league: ``"mens"`` or ``"womens"`` (selects the game length and the default average).
        avg_tempo: The season's average tempo. ``None`` uses the league constant, the 2024 average.

    Returns:
        Expected combined points scored by both teams.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_game_predict import predict_total
            predict_total(110.0, 95.0, 105.0, 100.0, 68.0, 66.0)
    """
    c = get_constants(league)
    poss = home_tempo * away_tempo / (c.avg_tempo if avg_tempo is None else avg_tempo) * c.game_length
    home_pts = 0.5 * (home_adj_o + away_adj_d) * poss / 100.0
    away_pts = 0.5 * (away_adj_o + home_adj_d) * poss / 100.0
    return float(home_pts + away_pts)


@overload
def mbb_predict_games(
    games: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    league: str = "mens",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def mbb_predict_games(
    games: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    league: str = "mens",
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def mbb_predict_games(
    games: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    league: str = "mens",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Vectorized pregame predictions for a schedule of games.

    Joins the ratings frame twice (home / away) and applies the closed-form
    :func:`predict_margin` / :func:`win_prob_from_margin` /
    :func:`predict_total` math column-wise.

    Args:
        games: One row per game with ``game_id``, ``home_team_id``,
            ``away_team_id`` and optionally ``neutral_site`` (missing column
            means every game is a true home game). ESPN's ``home_id`` / ``away_id``
            (what the package schedules ship) are accepted, and the team ids are cast to
            the dtype of ``ratings['team_id']`` (an integer id becomes text, never through a float).
        ratings: One row per team with ``team_id, adj_o, adj_d, adj_em,
            adj_tempo`` (the :func:`mbb_team_ratings` output for one season /
            as-of date). Pass the whole league: the season's average tempo in ``exp_total`` is the mean of
            these ratings, weighted by ``games`` (without that column, or with
            fewer than five teams, the league constant).
        league: ``"mens"`` or ``"womens"``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per input game (``home_team_id`` / ``away_team_id`` in the ratings' id
        dtype, also when the input named them ``home_id`` / ``away_id``): ``game_id, home_team_id, away_team_id,
        exp_margin, home_win_prob, exp_total``. Games whose teams are missing
        from ``ratings`` carry nulls.

    Raises:
        ValueError: If a team id has no safe cast to ``ratings['team_id']``'s dtype, or
            if ``ratings`` has duplicate ``team_id`` rows (e.g. multiple
            seasons passed at once).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_game_predict import mbb_predict_games
            from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings
            preds = mbb_predict_games(games, mbb_team_ratings([2024]))
    """
    games = align_team_ids(games, ratings, label="mbb_predict_games")
    if ratings.get_column("team_id").n_unique() != ratings.height:
        raise ValueError("ratings must have one row per team_id (pass a single season / as-of frame)")

    c = get_constants(league)
    out = games if "neutral_site" in games.columns else games.with_columns(pl.lit(False).alias("neutral_site"))
    for side in ("home", "away"):
        rat = ratings.select(
            pl.col("team_id").alias(f"{side}_team_id"),
            pl.col("adj_o").alias(f"{side}_adj_o"),
            pl.col("adj_d").alias(f"{side}_adj_d"),
            pl.col("adj_em").alias(f"{side}_adj_em"),
            pl.col("adj_tempo").alias(f"{side}_adj_tempo"),
        )
        out = out.join(rat, on=f"{side}_team_id", how="left")

    hfa = pl.when(pl.col("neutral_site") == True).then(0.0).otherwise(c.hfa)  # noqa: E712
    avg_tempo = season_pace(ratings, "adj_tempo", c.avg_tempo)
    poss = pl.col("home_adj_tempo") * pl.col("away_adj_tempo") / avg_tempo * c.game_length
    out = out.with_columns(
        (c.em_scale * (pl.col("home_adj_em") - pl.col("away_adj_em")) + hfa).alias("exp_margin"),
        (
            (0.5 * (pl.col("home_adj_o") + pl.col("away_adj_d")) + 0.5 * (pl.col("away_adj_o") + pl.col("home_adj_d")))
            * poss
            / 100.0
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
