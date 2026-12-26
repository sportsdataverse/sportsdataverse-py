"""baseballr's parsed ESPN MLB tables (``baseballr::espn_mlb_*``), one ESPN request each.

The generated ``espn_mlb_*`` endpoint wrappers in :mod:`sportsdataverse.mlb.mlb_espn_ext` return
ESPN's payloads as ESPN shapes them; the functions here return the tables baseballr builds from
those payloads, under baseballr's names and column names. The parsers live in
:mod:`sportsdataverse.baseball._espn_baseball_parsed` and are shared with the college baseball
twins in :mod:`sportsdataverse.baseball.college_baseball.college_baseball_espn_parsed`.
"""

from __future__ import annotations

from typing import Any, Mapping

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
    "espn_mlb_game_all",
    "espn_mlb_player_box",
    "espn_mlb_team_box",
    "helper_espn_mlb_pbp",
    "helper_espn_mlb_player_box",
    "helper_espn_mlb_team_box",
]


def helper_espn_mlb_team_box(resp: Mapping[str, Any] | str | bytes | None) -> pl.DataFrame:
    """Parse one game's ESPN ``summary`` payload into the team box score.

    The baseballr helper of the same name (``baseballr::helper_espn_mlb_team_box``), for a payload
    already in hand: :func:`espn_mlb_team_box` is this over one request.

    Args:
        resp: The ESPN Site v2 ``summary`` payload, as a dict or as the response text.

    Returns:
        pl.DataFrame: One row per team; see :func:`espn_mlb_team_box` for the columns. A zero-row
        frame with the documented columns when the payload has no team box score.

    Raises:
        ValueError: ``resp`` is text that is not JSON (``json.JSONDecodeError``).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_summary, helper_espn_mlb_team_box
            raw = espn_mlb_summary(event_id=401569534, return_parsed=False)
            print(helper_espn_mlb_team_box(raw).shape)

    See Also:
        * `baseballr`_ -- R sister package; ``helper_espn_mlb_team_box`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    return helper_espn_baseball_team_box(resp)


def helper_espn_mlb_player_box(resp: Mapping[str, Any] | str | bytes | None) -> pl.DataFrame:
    """Parse one game's ESPN ``summary`` payload into the player box score.

    The baseballr helper of the same name (``baseballr::helper_espn_mlb_player_box``), for a payload
    already in hand: :func:`espn_mlb_player_box` is this over one request.

    Args:
        resp: The ESPN Site v2 ``summary`` payload, as a dict or as the response text.

    Returns:
        pl.DataFrame: One row per athlete and side; see :func:`espn_mlb_player_box` for the columns.
        A zero-row frame with the documented columns when the payload lists no athletes.

    Raises:
        ValueError: ``resp`` is text that is not JSON (``json.JSONDecodeError``).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_summary, helper_espn_mlb_player_box
            raw = espn_mlb_summary(event_id=401569534, return_parsed=False)
            print(helper_espn_mlb_player_box(raw).shape)

    See Also:
        * `baseballr`_ -- R sister package; ``helper_espn_mlb_player_box`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    return helper_espn_baseball_player_box(resp)


def espn_mlb_team_box(game_id: int | str, return_as_pandas: bool = False, **kwargs: Any) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB game's team box score from ESPN's ``summary`` endpoint.

    The baseballr table of the same name (``baseballr::espn_mlb_team_box``): one row per team with
    the game header, the team's identity, every batting, pitching and fielding stat ESPN reports for
    the game, and the opponent's identity and score. One request.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_mlb_schedule` or :func:`espn_mlb_scoreboard`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: Two rows, one per team. ``game_id``, ``season``, ``season_type``,
        ``game_date`` (US/Eastern date of the first pitch), ``game_date_time``, the ``team_*``
        identity columns, then one text column per stat named ``<group>_<stat>``
        (``batting_hits``, ``pitching_strikeouts``, ``fielding_errors``, ...; ESPN sends about
        180 for MLB and about 70 for college games), then ``home_away``, ``team_score``,
        ``team_winner`` and the ``opponent_*`` columns. Stat values are ESPN's display text, as
        baseballr keeps them. A zero-row frame with the documented columns when ESPN has no box
        score for the game. The stat columns vary by game, so stack games with
        ``pl.concat(frames, how="diagonal")``.

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_team_box
            team_box = espn_mlb_team_box(game_id=401569534)
            print(team_box.shape)

        Pipeline next step (one line)::

            team_box.select("team_abbreviation", "batting_hits", "batting_home_runs", "team_score")

    See Also:
        * :func:`espn_mlb_player_box` -- the same game, one row per athlete.
        * `baseballr`_ -- R sister package; ``espn_mlb_team_box`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    return _to_pandas(helper_espn_baseball_team_box(_summary_json("mlb", game_id, **kwargs)), return_as_pandas)


def espn_mlb_player_box(
    game_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB game's player box score from ESPN's ``summary`` endpoint.

    The baseballr table of the same name (``baseballr::espn_mlb_player_box``): one row per athlete
    and side, batters then pitchers for the first team listed, then the second team. One request.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_mlb_schedule` or :func:`espn_mlb_scoreboard`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: The game header, ``stat_group`` (``batting`` or ``pitching``), the team and
        athlete identity, ``starter``, ``bat_order`` and ``active``, then ESPN's box-score columns
        as text: ``h_ab``, ``ab``, ``r``, ``h``, ``rbi``, ``hr``, ``bb``, ``k``, ``number_p``,
        ``avg``, ``obp``, ``slg`` for batters and ``ip``, ``er``, ``pc_st``, ``era``, ``pc`` for
        pitchers (a pitcher's ``h`` / ``r`` / ``bb`` / ``k`` / ``hr`` are the ones he allowed). A
        two-way player has one row per side. A zero-row frame with the documented columns when
        ESPN lists no athletes for the game.

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_player_box
            player_box = espn_mlb_player_box(game_id=401569534)
            print(player_box.shape)

        Pipeline next step (one line)::

            import polars as pl
            player_box.filter(pl.col("stat_group") == "pitching").select("athlete_display_name", "ip", "k")

    See Also:
        * :func:`espn_mlb_team_box` -- the same game, one row per team.
        * `baseballr`_ -- R sister package; ``espn_mlb_player_box`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    return _to_pandas(helper_espn_baseball_player_box(_summary_json("mlb", game_id, **kwargs)), return_as_pandas)


def helper_espn_mlb_pbp(resp: Mapping[str, Any] | str | bytes | None) -> pl.DataFrame:
    """Parse one game's ESPN ``summary`` payload into the play-by-play.

    The baseballr helper of the same name (``baseballr::helper_espn_mlb_pbp``), for a payload
    already in hand: :func:`espn_mlb_pbp` is this over one request.

    Args:
        resp: The ESPN Site v2 ``summary`` payload, as a dict or as the response text.

    Returns:
        pl.DataFrame: One row per play event; see :func:`espn_mlb_pbp` for the columns. A zero-row
        frame with the documented columns when the payload has no plays.

    Raises:
        ValueError: ``resp`` is text that is not JSON (``json.JSONDecodeError``).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_summary, helper_espn_mlb_pbp
            raw = espn_mlb_summary(event_id=401569534, return_parsed=False)
            print(helper_espn_mlb_pbp(raw).shape)

    See Also:
        * `baseballr`_ -- R sister package; ``helper_espn_mlb_pbp`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    return helper_espn_baseball_pbp(resp)


def espn_mlb_game_all(game_id: int | str, return_as_pandas: bool = False, **kwargs: Any) -> dict[str, Any]:
    """Pull one MLB game's play-by-play, team box and player box from one ESPN request.

    The baseballr table of the same name (``baseballr::espn_mlb_game_all``): a single ``summary``
    fetch, returned as the three frames :func:`espn_mlb_pbp`, :func:`espn_mlb_team_box` and
    :func:`espn_mlb_player_box` return one request each.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_mlb_schedule` or :func:`espn_mlb_scoreboard`.
        return_as_pandas: Return pandas frames instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        dict: baseballr's list names as keys: ``"Plays"`` (the play-by-play), ``"Team"`` (the team
        box) and ``"Player"`` (the player box). A part ESPN has no data for is a zero-row frame
        with its documented columns (baseballr gives ``NULL``).

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_game_all
            game = espn_mlb_game_all(game_id=401569534)
            print(game["Plays"].shape, game["Team"].shape, game["Player"].shape)

        Pipeline next step (one line)::

            game["Team"].select("team_abbreviation", "batting_hits", "team_score")

    See Also:
        * `baseballr`_ -- R sister package; ``espn_mlb_game_all`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    return _game_all(_summary_json("mlb", game_id, **kwargs), return_as_pandas)


def _game_all(payload: dict[str, Any], return_as_pandas: bool) -> dict[str, Any]:
    return {
        "Plays": _to_pandas(helper_espn_baseball_pbp(payload), return_as_pandas),
        "Team": _to_pandas(helper_espn_baseball_team_box(payload), return_as_pandas),
        "Player": _to_pandas(helper_espn_baseball_player_box(payload), return_as_pandas),
    }
