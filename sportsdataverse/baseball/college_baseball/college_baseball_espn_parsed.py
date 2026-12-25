"""baseballr's parsed ESPN college baseball tables (``baseballr::espn_college_baseball_*``).

The college twins of :mod:`sportsdataverse.mlb.mlb_espn_parsed`: the same parsers
(:mod:`sportsdataverse.baseball._espn_baseball_parsed`) over ESPN's ``college-baseball`` routes.
The generated endpoint wrappers in
:mod:`sportsdataverse.baseball.college_baseball.college_baseball_espn_ext` are unchanged.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse.baseball._espn_baseball_parsed import (
    _summary_json,
    _to_pandas,
    helper_espn_baseball_pbp,
    helper_espn_baseball_player_box,
    helper_espn_baseball_team_box,
)

__all__ = [
    "espn_college_baseball_game_all",
    "espn_college_baseball_pbp",
    "espn_college_baseball_player_box",
    "espn_college_baseball_team_box",
]


def espn_college_baseball_team_box(
    game_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one college baseball game's team box score from ESPN's ``summary`` endpoint.

    The baseballr table of the same name (``baseballr::espn_college_baseball_team_box``): one row
    per team with the game header, the team's identity, every batting, pitching and fielding stat
    ESPN reports for the game, and the opponent's identity and score. One request.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_college_baseball_scoreboard`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: Two rows, one per team, with the columns of
        :func:`sportsdataverse.mlb.espn_mlb_team_box`. ESPN's college box carries fewer stats
        (about 70 ``batting_*`` / ``pitching_*`` / ``fielding_*`` columns) and none at all for
        many smaller games, which then have only the identity, score and opponent columns. A
        zero-row frame with the documented columns when ESPN has no box score for the game.

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_box
            team_box = espn_college_baseball_team_box(game_id=401675653)
            print(team_box.shape)

        Pipeline next step (one line)::

            team_box.select("team_abbreviation", "batting_hits", "team_score", "team_winner")

    See Also:
        * :func:`espn_college_baseball_player_box` -- the same game, one row per athlete.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_team_box`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _summary_json("college_baseball", game_id, **kwargs)
    return _to_pandas(helper_espn_baseball_team_box(payload), return_as_pandas)


def espn_college_baseball_player_box(
    game_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one college baseball game's player box score from ESPN's ``summary`` endpoint.

    The baseballr table of the same name (``baseballr::espn_college_baseball_player_box``): one row
    per athlete and side, batters then pitchers for the first team listed, then the second. One
    request.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_college_baseball_scoreboard`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: The columns of :func:`sportsdataverse.mlb.espn_mlb_player_box`. A zero-row
        frame with those columns when ESPN lists no athletes for the game, as it does for many
        smaller games (baseballr returns ``NULL`` there).

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_player_box
            player_box = espn_college_baseball_player_box(game_id=401675653)
            print(player_box.shape)

        Pipeline next step (one line)::

            import polars as pl
            player_box.filter(pl.col("stat_group") == "batting").select("athlete_display_name", "h_ab", "rbi")

    See Also:
        * :func:`espn_college_baseball_team_box` -- the same game, one row per team.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_player_box`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _summary_json("college_baseball", game_id, **kwargs)
    return _to_pandas(helper_espn_baseball_player_box(payload), return_as_pandas)


def espn_college_baseball_pbp(
    game_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one college baseball game's play-by-play from ESPN's ``summary`` endpoint.

    The baseballr table of the same name (``baseballr::espn_college_baseball_pbp``): one row per
    pitch and play event, with every play field ESPN sends flattened to a column, the home and
    away teams and the game header. One request.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_college_baseball_scoreboard`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: The columns of :func:`sportsdataverse.mlb.espn_mlb_pbp`; ESPN sends fewer play
        fields for college games (no pitch velocity or pitch type, for one), so a college frame has
        fewer columns. A zero-row frame with the documented columns when ESPN keeps no plays for
        the game, as it does for many smaller games (baseballr returns ``NULL`` there).

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_pbp
            pbp = espn_college_baseball_pbp(game_id=401675653)
            print(pbp.shape)

        Pipeline next step (one line)::

            import polars as pl
            pbp.filter(pl.col("scoring_play") == True).select("period_display_value", "text")

    See Also:
        * :func:`espn_college_baseball_game_all` -- the plays and both box scores from one request.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_pbp`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _summary_json("college_baseball", game_id, **kwargs)
    return _to_pandas(helper_espn_baseball_pbp(payload), return_as_pandas)


def espn_college_baseball_game_all(game_id: int | str, return_as_pandas: bool = False, **kwargs: Any) -> dict[str, Any]:
    """Pull one college baseball game's play-by-play, team box and player box from one ESPN request.

    The baseballr table of the same name (``baseballr::espn_college_baseball_game_all``): a single
    ``summary`` fetch, returned as the three frames :func:`espn_college_baseball_pbp`,
    :func:`espn_college_baseball_team_box` and :func:`espn_college_baseball_player_box` return.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_college_baseball_scoreboard`.
        return_as_pandas: Return pandas frames instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        dict: ``"Plays"``, ``"Team"`` and ``"Player"`` frames, baseballr's list names. A part ESPN
        has no data for is a zero-row frame with its documented columns (baseballr gives ``NULL``).

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_all
            game = espn_college_baseball_game_all(game_id=401675653)
            print(game["Plays"].shape, game["Team"].shape, game["Player"].shape)

        Pipeline next step (one line)::

            game["Player"].select("athlete_display_name", "stat_group", "h_ab")

    See Also:
        * `baseballr`_ -- R sister package; ``espn_college_baseball_game_all`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _summary_json("college_baseball", game_id, **kwargs)
    return {
        "Plays": _to_pandas(helper_espn_baseball_pbp(payload), return_as_pandas),
        "Team": _to_pandas(helper_espn_baseball_team_box(payload), return_as_pandas),
        "Player": _to_pandas(helper_espn_baseball_player_box(payload), return_as_pandas),
    }
