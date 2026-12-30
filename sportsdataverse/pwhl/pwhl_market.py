"""PWHL game market -- thin shim over :mod:`sportsdataverse.nhl.nhl_market`.

Re-exports the NHL pregame + in-game win-probability surface with
``league="pwhl"`` defaulted (the closed-form trio + the logistic scorer are
league-agnostic; PWHL constants come from ``LEAGUE_CONSTANTS["pwhl"]``).
Same by-reference pattern as ``wbb_rapm`` over ``mbb_rapm``.

The live model is the NHL one: 187 PWHL games were too few to improve on its coefficients
(``tools/models/pwhl_prediction/train_pwhl_in_game_wp.py``). The PWHL has its own file so that a later refit
changes nothing else.

Example:
    Quick start::

        from sportsdataverse.pwhl.pwhl_market import pwhl_predict_games

        preds = pwhl_predict_games(games, ratings)

See Also:
    * `nhl-api-py`_ -- companion NHL Python client (the core this shim re-exports).

.. _nhl-api-py: https://github.com/coreyjs/nhl-api-py
"""

from __future__ import annotations

import datetime as _dt
import importlib
import warnings
from typing import TYPE_CHECKING, Any, Literal, overload
from zoneinfo import ZoneInfo

import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids
from sportsdataverse.pwhl._impact_contract import is_hockeytech_pbp, pwhl_game_state
from sportsdataverse.pwhl.pwhl_xg_proxy import _one_spelling

if TYPE_CHECKING:
    import pandas as pd

# ponytail: importlib.import_module for uniformity with the other two shims
# (nhl_market itself isn't name-shadowed, but this keeps the pattern identical
# and monkeypatch-interceptable).
_core = importlib.import_module("sportsdataverse.nhl.nhl_market")

__all__ = ["pwhl_predict_games", "pwhl_in_game_win_prob", "pwhl_upcoming_predictions"]

#: The first PWHL season with published play-by-play, so the first one the ratings can read.
_FIRST_SEASON = 2024

_TIME = r"\d{1,2}(:\d{2})?\s*[ap]\.?m\.?(\s*([a-z]{1,3}t|utc))?"
_PERIOD = r"(\d(st|nd|rd|th)|\d?ot\d?|so|shootout)"
#: What a ``game_status`` says about the game, first match first. Seen on the feed: a start time ("7:00 pm EST"),
#: "TBD", a clock and period ("12:41 1st"), "Final" with or without "OT" / "SO", "Postponed" and "Suspended".
_STATUS_KINDS = {
    "called off": r"(?i)postpone|suspend|cancel|forfeit|\bppd\b",
    "finished": r"(?i)\bfinal\b",
    "started": rf"(?i)^\s*(\d{{1,2}}:\d{{2}}\s+)?{_PERIOD}(\s+{_PERIOD})?(\s+int(ermission)?)?\s*$|\bin progress\b",
    "scheduled": rf"(?i)^\s*$|^\W*(({_TIME}|(time\s+)?tb[da])(\W+if\W?necessary)?|if\W?necessary)\W*$",
}

#: Column order and dtypes of the published ``pwhl_game_predictions`` table.
_UPCOMING_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "game_id": pl.Int64,
    "game_date": pl.Date,
    "as_of_date": pl.Date,
    "home_team": pl.String,
    "away_team": pl.String,
    "neutral_site": pl.Boolean,
    "exp_margin": pl.Float64,
    "home_win_prob": pl.Float64,
    "exp_total": pl.Float64,
    "market_edge": pl.Float64,
    "home_reg_win_prob": pl.Float64,
    "reg_tie_prob": pl.Float64,
    "away_reg_win_prob": pl.Float64,
    "exp_home_reg_goals": pl.Float64,
    "exp_away_reg_goals": pl.Float64,
}


def pwhl_predict_games(games: Any, ratings: Any, *, league: str = "pwhl", **kwargs: Any) -> Any:
    """PWHL vectorized pregame margin/win-prob/total (+ market edge).

    Delegates to :func:`sportsdataverse.nhl.nhl_market.nhl_predict_games` with
    ``league="pwhl"`` defaulted.

    Note:
        The shipped ``LEAGUE_CONSTANTS["pwhl"].margin_sd`` (1.19) is the
        coords-paired 2025 fit (T5.3b); this method-blind runtime path uses
        it for quality-method ratings too (a ~1e-3 win-probability effect).
        To reproduce the documented 1.21 quality-paired backtest exactly,
        swap the constants row via ``dataclasses.replace``::

            import dataclasses
            from sportsdataverse.nhl import nhl_prediction_constants as npc
            npc.LEAGUE_CONSTANTS["pwhl"] = dataclasses.replace(
                npc.get_constants("pwhl"), margin_sd=1.21)

    Args:
        games: a schedule-shaped frame (``game_id``, ``home_team``, ``away_team``, ``neutral_site``).
        ratings: a :func:`pwhl_team_ratings`-shaped frame.
        league: league key (defaults to ``"pwhl"``).
        **kwargs: forwarded to the NHL core (``odds``, ``return_as_pandas``).

    Returns:
        The NHL core's per-game prediction frame, computed with PWHL constants. A game whose schedule
        spells ``"Montreal"`` finds the ratings of ``"Montréal"`` and comes back with that name.

    Example:
        Quick start::

            from sportsdataverse.pwhl.pwhl_market import pwhl_predict_games
            preds = pwhl_predict_games(games, ratings)
    """
    games = _one_spelling(games, "home_team", "away_team")
    return _core.nhl_predict_games(games, _one_spelling(ratings, "team"), league=league, **kwargs)


def pwhl_in_game_win_prob(pbp: Any, pregame_home_prob: float, *, league: str = "pwhl", **kwargs: Any) -> Any:
    """PWHL per-play live home win probability from the bundled in-game model.

    Takes the plays of ``pwhl_pbp`` or ``load_pwhl_pbp`` as they are: the score is counted from the shots,
    and the skaters and goalies on the ice are replayed from the penalties and goalie changes. Every row then scores
    through :func:`sportsdataverse.nhl.nhl_market.nhl_in_game_win_prob` with ``league="pwhl"`` defaulted. Shootout
    rows score as tied overtime, so the last row of a shootout game is not 1 or 0.

    The coefficients are the NHL model's, unchanged. On the 162 PWHL games from 2025-26 to December 23, 2026, which
    chose nothing, they scored a log loss of 0.514 (0.674 for the pregame number alone, 0.515 for a PWHL fit of the
    score and time alone, a tie), with a calibration slope of 1.00 (95% interval 0.74 to 1.34).

    Args:
        pbp: a polars frame of one game's plays from ``pwhl_pbp`` or ``load_pwhl_pbp``, or one shaped like
            ``load_nhl_pbp_full``.
        pregame_home_prob: the pregame home win probability anchor, such as :func:`pwhl_predict_games` gives.
        league: league key (defaults to ``"pwhl"``).
        **kwargs: forwarded to the NHL core (``return_as_pandas``).

    Returns:
        The NHL core's per-play ``home_win_prob`` frame, one row per row of ``pbp``.

    Raises:
        ValueError: a column that the replay needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import pwhl_in_game_win_prob, pwhl_pbp

            wp = pwhl_in_game_win_prob(pwhl_pbp(210), pregame_home_prob=0.55)
            print(wp.tail())
    """
    if isinstance(pbp, pl.DataFrame) and is_hockeytech_pbp(pbp) and pbp.height > 0:
        pbp = pwhl_game_state(pbp)
    return _core.nhl_in_game_win_prob(pbp, pregame_home_prob, league=league, **kwargs)


def _season_schedule(season: int) -> pl.DataFrame:
    """Every regular-season and playoff game the league lists for ``season``, played or not (no preseason)."""
    from sportsdataverse.pwhl.pwhl_api import pwhl_schedule, pwhl_season_id

    stages = pwhl_season_id().filter(
        (pl.col("season_yr") == season) & pl.col("game_type_label").is_in(["regular", "playoffs"])
    )
    if stages.is_empty():
        raise ValueError(f"no PWHL season {season}")
    frames = [pwhl_schedule(season_id=sid) for sid in sorted(stages["season_id"].to_list())]
    return pl.concat([f for f in frames if f.height] or frames[:1], how="diagonal_relaxed")


def _rated_names(games: pl.DataFrame, ratings: pl.DataFrame, season: int) -> pl.DataFrame:
    """Write each team as the published schedules do ("Boston", where the live feed says "Boston Fleet").

    The two are matched by team id. A game without ids, or whose teams all have ratings already, is left as it is.
    """
    games = _one_spelling(games, "home_team", "away_team")
    rated = set(_one_spelling(ratings, "team")["team"].to_list())
    named = set(games["home_team"].to_list()) | set(games["away_team"].to_list())
    if named <= rated or not {"home_team_id", "away_team_id"} <= set(games.columns):
        return games

    from sportsdataverse.pwhl.pwhl_loaders import load_pwhl_schedules

    published = load_pwhl_schedules([y for y in (season - 1, season) if y >= _FIRST_SEASON])
    if published.is_empty():
        return games
    names = (
        pl.concat(
            [
                published.select("season", team_id=pl.col(f"{s}_team_id").cast(pl.Int64), short=pl.col(f"{s}_team"))
                for s in ("home", "away")
            ]
        )
        .drop_nulls()
        .sort("season")
        .unique("team_id", keep="last", maintain_order=True)
    )
    for s in ("home", "away"):
        games = (
            games.with_columns(pl.col(f"{s}_team_id").cast(pl.Int64))
            .join(names.select(pl.col("team_id").alias(f"{s}_team_id"), "short"), on=f"{s}_team_id", how="left")
            .with_columns(pl.coalesce("short", f"{s}_team").alias(f"{s}_team"))
            .drop("short")
        )
    return _one_spelling(games, "home_team", "away_team")


@overload
def pwhl_upcoming_predictions(
    season: int | None = ...,
    *,
    as_of_date: _dt.date | None = ...,
    schedule: pl.DataFrame | None = ...,
    ratings: pl.DataFrame | None = ...,
    include_played: bool = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def pwhl_upcoming_predictions(
    season: int | None = ...,
    *,
    as_of_date: _dt.date | None = ...,
    schedule: pl.DataFrame | None = ...,
    ratings: pl.DataFrame | None = ...,
    include_played: bool = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def pwhl_upcoming_predictions(
    season: int | None = None,
    *,
    as_of_date: _dt.date | None = None,
    schedule: pl.DataFrame | None = None,
    ratings: pl.DataFrame | None = None,
    include_played: bool = False,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Forecast the PWHL games that have not been played yet.

    The published ``pwhl_game_predictions`` table holds games already played, each forecast from the games before its
    date. This function gives the same columns for the games still to come, from the league's schedule and from ratings
    built on this season's games dated before ``as_of_date``. No score is read from the schedule.

    Which games are forecast:

    * Games dated on or after ``as_of_date`` whose status is a start time, "TBD", "If Necessary" or blank. A game that
      has started, finished, or been postponed ("PPD" too), suspended, cancelled or forfeited is left out. A postponed
      game comes back once the league gives it a new date and time.
    * A game whose status is none of these is left out with a warning, and so is a game without a date.
    * A game listed twice counts once. A row that says it started, finished or was called off beats one that says it is
      still to be played; between two of a kind, one with a date beats one without, then the later row is used.
    * The regular season and the playoffs, not the preseason. "If necessary" playoff games are forecast too.

    Every game uses the same ratings, built from the published play-by-play, so a game counts once that day's files are
    out. A team with no game yet this season has no rating, and its forecasts are null. The league does not mark
    neutral-site games: they get the home edge, unless ``schedule`` has a Boolean ``neutral_site`` column.

    Args:
        season: Season as an END year (2027 = the 2026-27 season, ``>= 2024``). Defaults to the newest regular season.
        as_of_date: The day to forecast from. Defaults to today in US Eastern time.
        schedule: A frame shaped like :func:`pwhl_schedule` (``game_id``, ``game_date`` starting ``YYYY-MM-DD``,
            ``game_status``, ``home_team``, ``away_team``, and the two team ids). Fetched live when omitted.
        ratings: A :func:`pwhl_team_ratings` frame already built from games before ``as_of_date``. Built here when
            omitted.
        include_played: Also forecast games on or after ``as_of_date`` that have been played since, for checking past
            dates. The ratings still stop the day before ``as_of_date``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per game, in date order. A zero-row frame with the same columns when nothing is upcoming.

        |col_name           |type   |
        |:------------------|:------|
        |season             |Int64  |
        |game_id            |Int64  |
        |game_date          |Date   |
        |as_of_date         |Date   |
        |home_team          |String |
        |away_team          |String |
        |neutral_site       |Boolean|
        |exp_margin         |Float64|
        |home_win_prob      |Float64|
        |exp_total          |Float64|
        |market_edge        |Float64|
        |home_reg_win_prob  |Float64|
        |reg_tie_prob       |Float64|
        |away_reg_win_prob  |Float64|
        |exp_home_reg_goals |Float64|
        |exp_away_reg_goals |Float64|

    Warns:
        UserWarning: Games were left out because their status is not one listed above, or they have no date.

    Raises:
        ValueError: The league lists no such season, or no ``game_date`` in ``schedule`` holds a full date (the
            published schedule's "Wed, May 8" has no year).
        NoDataError: The schedule feed answered 404.
        AssetFetchError: The schedule or a published file could not be fetched.

    Example:
        Quick start::

            from sportsdataverse.pwhl import pwhl_upcoming_predictions
            games = pwhl_upcoming_predictions()
            print(games.select("game_date", "home_team", "away_team", "home_win_prob"))

        What it would have said on a past date::

            import datetime as dt

            pwhl_upcoming_predictions(2026, as_of_date=dt.date(2026, 3, 1), include_played=True)

        See Also:
            * `fastRhockey`_ -- the R package for PWHL and NHL data

        .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """
    if season is None:
        from sportsdataverse.pwhl.pwhl_api import most_recent_pwhl_season

        season = most_recent_pwhl_season()
    if as_of_date is None:
        as_of_date = _dt.datetime.now(ZoneInfo("America/New_York")).date()

    listed = _season_schedule(season) if schedule is None else schedule
    games = _games_to_forecast(listed, as_of_date, include_played)
    out = _forecast(games, ratings, season, as_of_date) if games.height else pl.DataFrame(schema=_UPCOMING_SCHEMA)
    return _pandas_ids(out) if return_as_pandas else out


def _forecast(games: pl.DataFrame, ratings: pl.DataFrame | None, season: int, as_of_date: _dt.date) -> pl.DataFrame:
    """The forecasts of ``games``, in the published table's columns, with the ratings built here when not given."""
    if ratings is None:
        from sportsdataverse.pwhl.pwhl_team_ratings import pwhl_team_ratings

        # This season alone, as the published table is built: adding last season changes the shot model's fit,
        # and with it every forecast.
        ratings = pwhl_team_ratings(season, as_of_date=as_of_date)
    if "season" in ratings.columns:
        ratings = ratings.filter(pl.col("season") == season)
    games = _rated_names(games, ratings, season)
    preds = pwhl_predict_games(games.select("game_id", "home_team", "away_team", "neutral_site"), ratings)
    return (
        games.select("game_id", "game_date", "home_team", "away_team", "neutral_site")
        .join(preds.drop("home_team", "away_team", "neutral_site"), on="game_id", how="left")
        .with_columns(season=pl.lit(season), as_of_date=pl.lit(as_of_date))
        .select(pl.col(c).cast(t) for c, t in _UPCOMING_SCHEMA.items())
        .sort("game_date", "game_id")
    )


def _games_to_forecast(schedule: pl.DataFrame, as_of_date: _dt.date, include_played: bool) -> pl.DataFrame:
    """The schedule's games on or after ``as_of_date`` still to be played (or not called off, with ``include_played``).

    Warns at the line that called :func:`pwhl_upcoming_predictions`.
    """
    if schedule.is_empty():
        return schedule
    dates = pl.col("game_date")
    if schedule.schema["game_date"] == pl.String:
        dates = dates.str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False)
    status = pl.col("game_status").cast(pl.String).fill_null("")
    kind = pl.coalesce(pl.when(status.str.contains(seen)).then(pl.lit(k)) for k, seen in _STATUS_KINDS.items())
    neutral = pl.col("neutral_site").fill_null(False) if "neutral_site" in schedule.columns else pl.lit(False)
    games = schedule.with_columns(
        pl.col("game_id").cast(pl.Int64), game_date=dates.cast(pl.Date), neutral_site=neutral, _kind=kind
    )
    if games["game_date"].null_count() == games.height:
        raise ValueError("no game_date in the schedule holds a full date (YYYY-MM-DD)")
    # One row per game before any is dropped, or a finished game's old "7:00 pm EST" row would be forecast. The rows
    # that say more than a start time go last, so they are the ones kept; then the rows with a date.
    # Keep result/status precedence. Among otherwise tied listings prefer a complete
    # matchup, then the feed's last update, without mixing teams from different rows.
    games = games.sort(
        pl.col("_kind").eq_missing("scheduled"),
        pl.col("game_date").is_null(),
        pl.any_horizontal(pl.col("home_team", "away_team").is_null()),
        descending=True,
        maintain_order=True,
    ).unique("game_id", keep="last", maintain_order=True)

    undated = games.filter(pl.col("game_date").is_null())
    if undated.height:
        ids = ", ".join(map(str, undated["game_id"].to_list()))
        warnings.warn(f"left out {undated.height} PWHL game(s) without a full date: {ids}", UserWarning, stacklevel=3)
    games = games.filter(pl.col("game_date") >= as_of_date)
    unknown = games.filter(pl.col("_kind").is_null())
    if unknown.height:
        named = ", ".join(f"{i} ({s!r})" for i, s in unknown.select("game_id", "game_status").iter_rows())
        warnings.warn(
            f"left out {unknown.height} PWHL game(s) with a status that is not known: {named}",
            UserWarning,
            stacklevel=3,
        )
    kinds = ["scheduled", "started", "finished"] if include_played else ["scheduled"]
    return games.filter(pl.col("_kind").is_in(kinds)).drop("_kind")
