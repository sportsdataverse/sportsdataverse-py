"""Season win-probability enrichment -- pbp-dataset WP columns (in place).

The in-game win-probability model already exists and is oracle-gated
(:func:`sportsdataverse.mbb.mbb_game_predict.mbb_in_game_win_prob`, prediction
stack T1.0). This module *productionizes* it by **enriching the pbp dataset in
place**: for every game in a season it computes a leakage-free pregame anchor,
scores every play through the bundled artifact, and appends three columns
(``pregame_home_prob``, ``home_win_prob``, ``wp_pace_prior``) to the ``load_mbb_pbp`` frame --
every original column is preserved, so the output overwrites the season's
``play_by_play_<season>.parquet`` release asset with WP joined in.

Pure cores + a loader wrapper (mirrors ``mbb_team_ratings`` /
``mbb_bracketology``):

* :func:`_season_projections` -- the default pregame anchor: each game's
  ``rated_home_prob`` from
  :func:`~sportsdataverse.mbb.mbb_pregame_projection.college_pregame_projections`,
  rated on the games before its date with a preseason prior blended in. ``None``
  for a women's season through 2008, which keeps the weekly anchor. Women's 2009
  has no rated season before it, so its projection has no prior.
* :func:`_pregame_probs` -- the weekly anchor (``pregame="weekly"``), built from
  opponent-adjusted ratings computed on games **strictly before the Monday of
  each game's week** (``date.dt.truncate("1w")``). This is the same
  leakage-free as-of split the pregame gate is validated on
  (``test_mbb_prediction_backtest``); it is bucketed to week granularity so the
  fixed point runs ~25x/season instead of once per game. These ratings hold this
  season's games only, so the number is over-confident until teams have played
  about ten.
* :func:`_compile_season_wp` -- appends the WP columns to the pbp frame.
  Because ``home_win_prob`` is ``mbb_in_game_win_prob``'s output unchanged,
  scored on the same clock as the game page, the enrichment inherits the
  model's holdout gates (``tests/mbb/test_mbb_in_game_wp_late_game.py``, the
  rated-prior cells, and the paired 2026 gate in ``test_mbb_wp_model_cards.py``).
* :func:`build_mbb_season_wp` -- loads pbp/schedule/team-box for a season and
  runs the cores. WBB is the ``league="womens"`` shim in ``wbb_win_prob``.
"""

from __future__ import annotations

import math
import warnings
from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse._common.ratings import id_text
from sportsdataverse.basketball.espn_order_repairs import _sort_in_play_order
from sportsdataverse.mbb.mbb_game_predict import (
    mbb_in_game_win_prob,
    mbb_predict_games,
    predict_margin,
    win_prob_from_margin,
)
from sportsdataverse.mbb.mbb_pregame_projection import college_pregame_projections
from sportsdataverse.mbb.mbb_rating_sources import PACE_PRIOR_POSS as _PACE_PRIOR_POSS
from sportsdataverse.mbb.mbb_team_ratings import (
    _league_loaders,
    _normalize_schedule,
    _NoTurnoversError,
    adjust_efficiency,
    adjust_tempo,
    load_preseason_prior,
    raw_game_efficiency,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["build_mbb_season_wp"]

# The two Float64 columns appended to the pbp frame. The release enriches the
# pbp dataset *in place*, so the output is the full ``load_mbb_pbp`` frame (all
# columns, original dtypes) with exactly these two columns and :data:`_PACE_PRIOR_COL` added.
_WP_COLS: tuple[str, str] = ("pregame_home_prob", "home_win_prob")

# Every play column the scoring in _compile_season_wp reads (order, clock, score, possession). Only these go through the
# per-game loop: carrying a full season's 160-odd columns through it took more than 15 GB on the men's 2026 file.
_SCORING_COLS = (
    "game_id",
    "game_play_number",
    "order_index",
    "period_number",
    "start_quarter_seconds_remaining",
    "start_period_seconds_remaining",
    "start_game_seconds_remaining",
    "home_score",
    "away_score",
    "team_id",
    "home_team_id",
    "type_text",
    "scoring_play",
    "shooting_play",
)

# Boolean appended with them: True on every row of a game whose pregame_home_prob comes from ratings built on the
# pace prior (:func:`_pace_prior_poss`), because the season's box carries no turnovers (WBB 2004-2008).
_PACE_PRIOR_COL = "wp_pace_prior"
# The last season of ESPN's known women's-box turnover gap; a later season that loses its turnovers still raises.
_PACE_PRIOR_LAST_SEASON = 2008

_PREGAME_SCHEMA: dict[str, pl.DataType] = {"game_id": pl.Utf8, "pregame_home_prob": pl.Float64}


def _pace_prior_poss(schedule: pl.DataFrame, team_box: pl.DataFrame, *, league: str) -> float | None:
    """:data:`_PACE_PRIOR_POSS` when the season's box is refused for missing turnovers, else ``None``.

    :func:`raw_game_efficiency` refuses a season whose box carries no turnovers in more than 10% of its games
    (ESPN's women's box through 2008). Those seasons are rated on the pace prior instead: the schedule's final
    scores at :data:`_PACE_PRIOR_POSS` possessions per team-game. The question is asked once, of the whole season's box:
    whether ESPN filed turnovers is a property of the feed, not of any result, so it leaks nothing into an
    earlier week (in a season still being played the answer can change between builds; no current season is
    near the threshold). Only women's seasons through 2008 qualify: the men's box always carries turnovers,
    and a later season that loses them is a feed regression, so both still raise.
    """
    if league != "womens" or schedule.is_empty() or team_box.is_empty():
        return None
    last = schedule["season"].max() if "season" in schedule.columns else None
    if last is not None and last > _PACE_PRIOR_LAST_SEASON:
        return None
    if "neutral_site" not in schedule.columns:
        schedule = schedule.with_columns(pl.lit(False).alias("neutral_site"))
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)  # the per-game drop warnings repeat in the weekly fits
            raw_game_efficiency(schedule, team_box)
    except _NoTurnoversError:
        return _PACE_PRIOR_POSS
    return None


def _pregame_probs(
    schedule: pl.DataFrame, team_box: pl.DataFrame, *, league: str = "mens", pace_prior_poss: float | None = None
) -> pl.DataFrame:
    """Per-game pregame home win probability, leakage-free weekly as-of.

    Args:
        schedule: A ``_normalize_schedule``'d schedule (``game_id, season, date,
            home_team_id, away_team_id, home_score, away_score`` and optionally
            ``neutral_site``). Completed games only are used.
        team_box: Per-team boxscore with ``game_id, game_date, team_id`` and the
            possession inputs (:func:`raw_game_efficiency`).
        league: ``"mens"`` or ``"womens"``.
        pace_prior_poss: Passed to :func:`raw_game_efficiency`: rate from the
            schedule's final scores at this constant possession count instead of
            the box estimate.

    Returns:
        One row per game that has a rating for both teams at its week cutoff:
        ``game_id`` (Utf8) + ``pregame_home_prob`` (Float64). Games without an
        as-of rating are absent (the caller supplies the fallback anchor).
    """
    # Some historical seasons publish pbp but no schedule/boxscore (an empty,
    # column-less frame). Without games or boxscores no rating is possible, so
    # short-circuit -> every game takes the fallback anchor downstream.
    if schedule.is_empty() or team_box.is_empty() or "game_date" not in team_box.columns:
        return pl.DataFrame(schema=_PREGAME_SCHEMA)

    results = schedule.filter(pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
    if results.height == 0:
        return pl.DataFrame(schema=_PREGAME_SCHEMA)

    # ID discipline: raw_game_efficiency casts team ids to Utf8, so ratings'
    # team_id is Utf8. Match the games' join keys to it up front -- the raw
    # ESPN schedule ships Int32 ids and mbb_predict_games' dtype guard would
    # otherwise raise on the live path (the backtest reads a pre-cast fixture).
    results = results.with_columns(
        id_text(results, "game_id"),
        id_text(results, "home_team_id"),
        id_text(results, "away_team_id"),
    )
    if "neutral_site" not in results.columns:
        results = results.with_columns(pl.lit(False).alias("neutral_site"))
    results = results.with_columns(pl.col("date").dt.truncate("1w").alias("_cutoff"))

    frames: list[pl.DataFrame] = []
    for (cutoff,), week in results.group_by("_cutoff", maintain_order=True):
        prior = results.filter(pl.col("date") < cutoff)
        if prior.height == 0:
            continue
        eff = raw_game_efficiency(prior, team_box.filter(pl.col("game_date") < cutoff), pace_prior_poss=pace_prior_poss)
        if eff.height == 0:
            continue
        ratings = (
            adjust_efficiency(eff, league=league)
            .join(adjust_tempo(eff, league=league), on=["season", "team_id"], how="left")
            .select("team_id", "adj_o", "adj_d", "adj_em", "adj_tempo")
        )
        preds = mbb_predict_games(
            week.select("game_id", "home_team_id", "away_team_id", "neutral_site"),
            ratings,
            league=league,
        )
        frames.append(preds.select("game_id", pl.col("home_win_prob").alias("pregame_home_prob")))

    if not frames:
        return pl.DataFrame(schema=_PREGAME_SCHEMA)
    # A degenerate early-season week can make the ratings fixed point emit a NaN
    # adj_em -> NaN margin -> NaN prob. NaN is NOT null in polars, so is_not_null
    # alone lets it through; drop non-finite too so those games take the fallback
    # anchor instead of publishing a NaN pregame_home_prob.
    return pl.concat(frames).filter(
        pl.col("pregame_home_prob").is_not_null() & pl.col("pregame_home_prob").is_not_nan()
    )


def _season_projections(
    season: int, schedule: pl.DataFrame, team_box: pl.DataFrame, *, league: str = "mens"
) -> pl.DataFrame | None:
    """The season's default pregame anchor, or ``None`` when the season keeps the weekly one.

    The rows are :func:`~sportsdataverse.mbb.mbb_pregame_projection.mbb_pregame_projections`' for a caller that
    already holds the season's frames: pass the result to :func:`_compile_season_wp` as ``projections``. The
    preseason prior is read from the previous season's release. A women's season through 2008 has no box
    estimate to rate on (:func:`_pace_prior_poss`), so it returns ``None``.

    Args:
        season: Season year.
        schedule: The season's schedule as released (``load_mbb_schedule`` rows), not ``_normalize_schedule``'d:
            the prior reads conference columns off it.
        team_box: Per-team boxscore for the season.
        league: ``"mens"`` or ``"womens"``.
    """
    if _pace_prior_poss(_normalize_schedule(schedule), team_box, league=league) is not None:
        return None
    prior = load_preseason_prior(season, schedule, league=league)
    return college_pregame_projections(schedule, team_box, league=league, prior=prior)


def _compile_season_wp(
    pbp: pl.DataFrame,
    schedule: pl.DataFrame,
    team_box: pl.DataFrame,
    *,
    league: str = "mens",
    projections: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Append ``pregame_home_prob`` + ``home_win_prob`` to a season's pbp.

    The release enriches the pbp dataset **in place**, so every input column is
    preserved (names + dtypes) and exactly the two WP columns and ``wp_pace_prior`` are added.

    Args:
        pbp: ``load_mbb_pbp`` frame (needs ``game_id, game_play_number,
            start_game_seconds_remaining, home_score, away_score, team_id,
            home_team_id``, plus ``type_text, scoring_play, shooting_play`` for
            the model's possession input; all other columns pass through
            untouched, and existing WP columns are replaced in place).
        schedule: ``_normalize_schedule``'d schedule for the same season.
        team_box: Per-team boxscore for the same season.
        league: ``"mens"`` or ``"womens"``.
        projections: ``game_id`` and ``rated_home_prob`` per game
            (:func:`_season_projections`), used as the pregame anchor in place of the weekly as-of
            ratings; a game it does not rate takes the fallback. ``None`` (default) builds the weekly anchor.

    Returns:
        The pbp frame with :data:`_WP_COLS` appended (both ``Float64``) and
        ``wp_pace_prior`` (Boolean: True on every row of a game whose
        ``pregame_home_prob`` comes from ratings built on the league's
        71.8212 possessions per team-game, because the season's box carries no
        turnovers -- WBB 2004-2008; False everywhere else), sorted
        by ``game_id`` then play order: ``order_index`` (the repaired event order
        of a frame built with ``order_repairs=True``) for a game whose every row
        has a distinct one, else ``game_play_number``. A frame without ``order_index`` comes
        out exactly as before. Empty pbp returns unchanged.
        Each game is scored the way the game page scores it and the model was
        fit (``nba_game_page.score_win_prob``): in that play order, with a null score
        carried forward (0 before the first score) and, when the frame has
        ``period_number`` and a period clock, overtime plays on the period clock
        (:func:`~sportsdataverse.nba.nba_game_page.ot_adjusted_seconds`). A frame
        without ``period_number`` or a period clock is scored on its game clock as
        given. The regulation period count comes from the frame's first ``season``
        (one season per call; none means the league default). Only the model input
        is changed; the returned columns are as given.
    """
    if pbp.height == 0:
        return pbp

    if projections is None:
        pace = _pace_prior_poss(schedule, team_box, league=league)
        pregame = _pregame_probs(schedule, team_box, league=league, pace_prior_poss=pace)
    else:
        pace = None
        pregame = projections.select(
            id_text(projections, "game_id"), pl.col("rated_home_prob").alias("pregame_home_prob")
        ).drop_nulls()
    pmap = dict(
        zip(pregame.get_column("game_id").to_list(), pregame.get_column("pregame_home_prob").to_list(), strict=True)
    )
    # No-prior-information anchor for games without an as-of rating (opening days,
    # unrated opponent): the HFA-only home prob. It washes out within minutes of
    # tip-off, so a single scalar suffices.
    # ponytail: flat HFA anchor, not per-game neutral-aware -- early-season
    # neutral games are negligible and the anchor is dominated by in-game state.
    fallback = win_prob_from_margin(predict_margin(0.0, 0.0, neutral=False, league=league), league=league)

    from sportsdataverse.nba.nba_game_page import _CLOCK_COLUMNS, game_regulation_periods, ot_adjusted_seconds

    reclock = "period_number" in pbp.columns and any(c in pbp.columns for c in _CLOCK_COLUMNS)
    seasons = pbp["season"].drop_nulls() if "season" in pbp.columns else pl.Series([], dtype=pl.Int64)
    reg = game_regulation_periods(
        "wbb" if league == "womens" else "mbb", season=int(seasons[0]) if seasons.len() else None
    )
    frames: list[pl.DataFrame] = []
    # every per-game step below (score carry-forward, the possession lag, the clock) reads rows in this order
    ordered = _sort_in_play_order(pbp)
    scoring = ordered.select([c for c in _SCORING_COLS if c in ordered.columns])
    for (gid,), sub in scoring.group_by("game_id", maintain_order=True):
        p0 = pmap.get(str(gid), fallback)
        rated = str(gid) in pmap and math.isfinite(p0)
        if not math.isfinite(p0):  # never publish a non-finite anchor (belt-and-suspenders vs _pregame_probs)
            p0 = fallback
        model_in = sub.with_columns(pl.col("home_score", "away_score").forward_fill().fill_null(0))
        if reclock:
            model_in = ot_adjusted_seconds(model_in, regulation_periods=reg)
        wp = mbb_in_game_win_prob(model_in, p0, league=league)  # row-aligned with sub
        frames.append(
            sub.select(
                pl.repeat(p0, pl.len(), dtype=pl.Float64).alias("pregame_home_prob"),
                wp.get_column("home_win_prob").cast(pl.Float64),
                pl.lit(rated and pace is not None, dtype=pl.Boolean).alias(_PACE_PRIOR_COL),
            )
        )

    # ordered is sorted by game_id and the groups keep that order, so the scored rows line up with it
    return ordered.with_columns(pl.concat(frames).get_columns())


def _load_league_frames(season: int, league: str) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """(pbp, schedule as released, team_box) for a season -- the mockable I/O seam."""
    load_schedule, load_team_box = _league_loaders(league)
    if league == "womens":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_pbp as load_pbp
    else:
        from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp as load_pbp
    return load_pbp([season]), load_schedule([season]), load_team_box([season])


@overload
def build_mbb_season_wp(
    season: int,
    *,
    league: str = "mens",
    pregame: Literal["weekly", "projection"] = "projection",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def build_mbb_season_wp(
    season: int,
    *,
    league: str = "mens",
    pregame: Literal["weekly", "projection"] = "projection",
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def build_mbb_season_wp(
    season: int,
    *,
    league: str = "mens",
    pregame: Literal["weekly", "projection"] = "projection",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """A season's play-by-play with win-probability columns joined in.

    Loads the season's play-by-play, schedule, and team boxscores, builds a
    leakage-free pregame anchor per game (day-by-day projections, or weekly as-of
    ratings with ``pregame="weekly"``), scores every play through
    the bundled in-game win-probability artifact, and returns the full
    ``load_mbb_pbp`` frame with ``pregame_home_prob`` + ``home_win_prob``
    appended -- the enrich-in-place shape that overwrites the season's
    ``play_by_play_<season>.parquet`` release asset.

    Args:
        season: Season year (e.g. ``2024``); bounded by ``load_mbb_pbp`` release
            availability (``>= 2002``).
        league: ``"mens"`` or ``"womens"`` (selects the loaders + constants).
        pregame: The pregame anchor. ``"projection"`` (default) is
            :func:`~sportsdataverse.mbb.mbb_pregame_projection.mbb_pregame_projections`'
            ``rated_home_prob``, which blends in a preseason prior and rates day by day; the prior
            loads the previous season too. ``"weekly"`` rates on this season's games before the
            game's week and nothing else, so it is over-confident early (2023-2026 calibration slope
            with a team under five games: 0.27 men, 0.38 women; 1 is calibrated). A women's season
            through 2008, whose box has no turnovers, uses ``"weekly"`` either way, and women's 2009
            has no season before it to take a prior from, so it stays over-confident early.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        The season's ``load_mbb_pbp`` frame (every column preserved) with the two
        :data:`_WP_COLS` appended (both ``Float64``) plus the Boolean
        ``wp_pace_prior`` (see :func:`_compile_season_wp`), sorted by ``game_id`` then
        play order (``order_index`` where every row of the game carries a distinct
        one, else ``game_play_number``).

    Raises:
        ValueError: If ``pregame`` is not ``"weekly"`` or ``"projection"``.

    Example:
        Quick start::

            from sportsdataverse.mbb import build_mbb_season_wp
            wp = build_mbb_season_wp(2024)
            wp.select("game_id", "game_play_number", "home_win_prob").head()

        Anchored on this season's games alone::

            wp = build_mbb_season_wp(2024, pregame="weekly")

    See Also:
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball (R)
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    if pregame not in ("weekly", "projection"):
        raise ValueError(f"pregame must be 'weekly' or 'projection', got {pregame!r}")
    pbp, schedule, team_box = _load_league_frames(season, league)
    projections = _season_projections(season, schedule, team_box, league=league) if pregame == "projection" else None
    out = _compile_season_wp(pbp, _normalize_schedule(schedule), team_box, league=league, projections=projections)
    return out.to_pandas() if return_as_pandas else out
