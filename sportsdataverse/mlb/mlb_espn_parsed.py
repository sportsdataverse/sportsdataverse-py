"""baseballr's parsed ESPN MLB tables (``baseballr::espn_mlb_*``), one ESPN request each.

The generated ``espn_mlb_*`` endpoint wrappers in :mod:`sportsdataverse.mlb.mlb_espn_ext` return
ESPN's payloads as ESPN shapes them; the functions here return the tables baseballr builds from
those payloads, under baseballr's names and column names. The parsers live in
:mod:`sportsdataverse.baseball._espn_baseball_parsed` and are shared with the college baseball
twins in :mod:`sportsdataverse.baseball.college_baseball.college_baseball_espn_parsed`.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse.baseball import _espn_baseball_game_tables as _tables
from sportsdataverse.baseball._espn_baseball_parsed import (
    _core_json,
    _summary_json,
    _to_pandas,
    helper_espn_baseball_pbp,
    helper_espn_baseball_player_box,
    helper_espn_baseball_team_box,
)
from sportsdataverse.mlb.mlb_schedule import most_recent_mlb_season

__all__ = [
    "espn_mlb_betting",
    "espn_mlb_game_all",
    "espn_mlb_game_info",
    "espn_mlb_game_player_box",
    "espn_mlb_game_probables",
    "espn_mlb_game_team_records",
    "espn_mlb_game_team_roster_entry",
    "espn_mlb_game_team_score",
    "espn_mlb_player_box",
    "espn_mlb_team_box",
    "espn_mlb_team_odds_records",
    "espn_mlb_wp",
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


def espn_mlb_wp(game_id: int | str, return_as_pandas: bool = False, **kwargs: Any) -> pl.DataFrame | pd.DataFrame:
    """Pull ESPN's win probability for one MLB game, one row per plate-appearance result.

    The baseballr table of the same name (``baseballr::espn_mlb_wp``): each entry of the ``summary``
    payload's ``winprobability`` with the play it follows joined on. ESPN scores the plate-appearance
    results, so there are fewer rows than in :func:`espn_mlb_pbp`.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_mlb_schedule` or :func:`espn_mlb_scoreboard`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per entry, in game order: ``game_id``, ``play_id``, the home, away and
        tie probabilities (0 to 1; away is one minus the other two), then the play's fields as
        :func:`espn_mlb_pbp` names them. ``participants`` holds one JSON text per participant. Every
        id is ``Int64``. A zero-row frame with the documented columns when ESPN has none for the
        game (2012, say).

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_wp
            wp = espn_mlb_wp(game_id=401701044)
            print(wp.shape)

        Pipeline next step (one line)::

            wp.select("period_display_value", "text", "home_win_percentage").tail(5)

    See Also:
        * :func:`espn_mlb_pbp` -- every play of the game.
        * `baseballr`_ -- R sister package; ``espn_mlb_wp`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    frame = _tables.win_probability(_summary_json("mlb", game_id, **kwargs))
    return _to_pandas(frame, return_as_pandas)


def espn_mlb_betting(game_id: int | str, return_as_pandas: bool = False, **kwargs: Any) -> dict[str, Any]:
    """Pull the sportsbook lines, spread records and matchup predictor ESPN shows for one MLB game.

    The baseballr table of the same name (``baseballr::espn_mlb_betting``), from one ``summary``
    request. What ESPN keeps varies by season: ``pickcenter`` is empty for most 2024 and 2025 games,
    and ``predictor`` for nearly every MLB game.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_mlb_schedule` or :func:`espn_mlb_scoreboard`.
        return_as_pandas: Return pandas frames instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        dict: baseballr's list names as keys. ``"pickcenter"`` is one row per sportsbook line (which
        columns a game has depends on the book); ``"againstTheSpread"`` one row per team, with
        ``logos`` and ``records`` as one JSON text per entry; ``"predictor"`` one row with each
        side's projected chance to win and lose (baseballr keeps the away side only). A part ESPN
        has nothing for is a zero-row frame with its documented columns.

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_betting
            betting = espn_mlb_betting(game_id=401472391)
            print({part: frame.shape for part, frame in betting.items()})

        Pipeline next step (one line)::

            betting["pickcenter"].select("provider_name", "details", "over_under")

    See Also:
        * :func:`espn_mlb_team_odds_records` -- a team's betting record over a season.
        * `baseballr`_ -- R sister package; ``espn_mlb_betting`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _summary_json("mlb", game_id, **kwargs)
    return {
        "pickcenter": _to_pandas(_tables.pickcenter(payload), return_as_pandas),
        "againstTheSpread": _to_pandas(_tables.against_the_spread(payload), return_as_pandas),
        "predictor": _to_pandas(_tables.predictor(payload), return_as_pandas),
    }


def espn_mlb_game_info(
    game_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB game's venue, attendance, duration and umpires.

    The baseballr table of the same name (``baseballr::espn_mlb_game_info``), plus the left and
    right field umpires of a postseason game, which baseballr leaves out.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_mlb_schedule` or :func:`espn_mlb_scoreboard`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row: ``game_id``, the venue's id, name, city and state, ``attendance``,
        ``game_duration`` (``"3:42"``, hours and minutes) and one column per umpire, null for a
        position ESPN does not list. ``game_id`` and ``venue_id`` are ``Int64``.

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_game_info
            info = espn_mlb_game_info(game_id=401701044)
            print(info.shape)

        Pipeline next step (one line)::

            info.select("venue_name", "attendance", "home_plate_umpire")

    See Also:
        * `baseballr`_ -- R sister package; ``espn_mlb_game_info`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    return _to_pandas(_tables.game_info(_summary_json("mlb", game_id, **kwargs)), return_as_pandas)


def espn_mlb_game_probables(
    game_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB game's probable starting pitchers.

    The baseballr table of the same name (``baseballr::espn_mlb_game_probables``), from the
    ``summary`` header.

    Args:
        game_id: ESPN game (event) id, from :func:`espn_mlb_schedule` or :func:`espn_mlb_scoreboard`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per probable pitcher (two for most games): the game and season, the
        team and ``home_away``, and the pitcher's ``athlete_id``, names, jersey, position, throwing
        hand and headshot. Every id is ``Int64``. A zero-row frame with the documented columns when
        ESPN names none.

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_game_probables
            probables = espn_mlb_game_probables(game_id=401569534)
            print(probables.shape)

        Pipeline next step (one line)::

            probables.select("team_abbreviation", "athlete_display_name", "throws")

    See Also:
        * `baseballr`_ -- R sister package; ``espn_mlb_game_probables`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    return _to_pandas(_tables.game_probables(_summary_json("mlb", game_id, **kwargs)), return_as_pandas)


def espn_mlb_team_odds_records(
    team_id: int | str, season: int | None = None, season_type: int = 0, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB team's betting records for a season: money line, run line and totals.

    The baseballr table of the same name (``baseballr::espn_mlb_team_odds_records``), over ESPN's
    Core v2 ``odds-records`` route. ESPN drops past seasons: 2024 answered 404 in December 2026.

    Args:
        team_id: ESPN team id, from :func:`espn_mlb_teams`.
        season: Four-digit season; the most recent one when omitted.
        season_type: ESPN season type; 0 is the whole season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per category (``"moneyLineOverall"``, ``"spreadHome"``, ...) and stat
        (``"win"``, ``"loss"``, ``"push"``, ``"margin"``, ...), the number in ``value`` and ESPN's text in
        ``display_value``. ``team_id`` is ``Int64``.

    Raises:
        NoDataError: ESPN answered 404 for the team and season, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_team_odds_records
            odds = espn_mlb_team_odds_records(team_id=13, season=2026)
            print(odds.shape)

        Pipeline next step (one line)::

            odds.filter(pl.col("stat_type") == "margin").select("category_display", "value")

    See Also:
        * :func:`espn_mlb_betting` -- one game's lines.
        * `baseballr`_ -- R sister package; ``espn_mlb_team_odds_records`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    year = most_recent_mlb_season() if season is None else season
    payload = _core_json("mlb", "seasons", year, "types", season_type, "teams", team_id, "odds-records", **kwargs)
    frame = _tables.team_odds_records(payload, "mlb", team_id, year, season_type)
    return _to_pandas(frame, return_as_pandas)


def espn_mlb_game_player_box(
    event_id: int | str,
    team_id: int | str,
    athlete_id: int | str,
    stat_type: int = 0,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Pull every stat ESPN keeps for one player in one MLB game, one row per stat.

    The baseballr table of the same name (``baseballr::espn_mlb_game_player_box``), over ESPN's Core v2
    route. :func:`espn_mlb_player_box` has every player of the game in one request, with fewer stats.

    Args:
        event_id: ESPN game (event) id, from :func:`espn_mlb_scoreboard`.
        team_id: ESPN team id of one of the game's two teams.
        athlete_id: ESPN athlete id, from :func:`espn_mlb_player_box`.
        stat_type: ESPN statistics split; 0 is the game.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per stat, grouped by ``category_name`` (``"batting"``, ``"pitching"``,
        ``"fielding"``), the number in ``value`` and ESPN's text in ``display_value``. Every id is
        ``Int64``.

    Raises:
        NoDataError: ESPN answered 404 for the player and game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_game_player_box
            box = espn_mlb_game_player_box(event_id=401701044, team_id=10, athlete_id=33192)
            print(box.shape)

        Pipeline next step (one line)::

            box.filter(pl.col("category_name") == "batting").select("stat_display", "display_value")

    See Also:
        * :func:`espn_mlb_player_box` -- the box score of every player.
        * `baseballr`_ -- R sister package; ``espn_mlb_game_player_box`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json(
        "mlb",
        "events",
        event_id,
        "competitions",
        event_id,
        "competitors",
        team_id,
        "roster",
        athlete_id,
        "statistics",
        stat_type,
        **kwargs,
    )
    frame = _tables.game_player_box(payload, "mlb", event_id, team_id, athlete_id, stat_type)
    return _to_pandas(frame, return_as_pandas)


def espn_mlb_game_team_score(
    event_id: int | str, team_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one team's score in one MLB game.

    The baseballr table of the same name (``baseballr::espn_mlb_game_team_score``), over ESPN's Core v2
    route.

    Args:
        event_id: ESPN game (event) id, from :func:`espn_mlb_scoreboard`.
        team_id: ESPN team id of one of the game's two teams.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row: the score in ``value`` and ``display_value``, ``winner``, and the
        ``source_id`` and ``source_description`` of the feed ESPN took it from. Every id is ``Int64``.

    Raises:
        NoDataError: ESPN answered 404 for the team and game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_game_team_score
            score = espn_mlb_game_team_score(event_id=401701044, team_id=10)
            print(score.shape)

        Pipeline next step (one line)::

            score.select("team_id", "value", "winner")

    See Also:
        * :func:`espn_mlb_game_team_records` -- the records the team carried into the game.
        * `baseballr`_ -- R sister package; ``espn_mlb_game_team_score`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json("mlb", "events", event_id, "competitions", event_id, "competitors", team_id, "score", **kwargs)
    return _to_pandas(_tables.game_team_score(payload, "mlb", event_id, team_id), return_as_pandas)


def espn_mlb_game_team_records(
    event_id: int | str, team_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull the win-loss records ESPN attaches to one team in one MLB game.

    The baseballr table of the same name (``baseballr::espn_mlb_game_team_records``), over ESPN's Core v2
    route.

    Args:
        event_id: ESPN game (event) id, from :func:`espn_mlb_scoreboard`.
        team_id: ESPN team id of one of the game's two teams.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per record (overall, home, road where ESPN keeps them): its names, the
        ``summary`` (``"8-6"``) and the win percentage in ``value``. In a postseason game the records are
        the postseason's. Every id is ``Int64``.

    Raises:
        NoDataError: ESPN answered 404 for the team and game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_game_team_records
            records = espn_mlb_game_team_records(event_id=401701044, team_id=10)
            print(records.shape)

        Pipeline next step (one line)::

            records.select("name", "summary", "value")

    See Also:
        * :func:`espn_mlb_game_team_score` -- the team's score in the game.
        * `baseballr`_ -- R sister package; ``espn_mlb_game_team_records`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json(
        "mlb", "events", event_id, "competitions", event_id, "competitors", team_id, "records", **kwargs
    )
    return _to_pandas(_tables.game_team_records(payload, "mlb", event_id, team_id), return_as_pandas)


def espn_mlb_game_team_roster_entry(
    event_id: int | str, team_id: int | str, athlete_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one player's roster entry for one MLB game: starter, active, period entered.

    The baseballr table of the same name (``baseballr::espn_mlb_game_team_roster_entry``), over ESPN's
    Core v2 route.

    Args:
        event_id: ESPN game (event) id, from :func:`espn_mlb_scoreboard`.
        team_id: ESPN team id of one of the game's two teams.
        athlete_id: ESPN athlete id, from :func:`espn_mlb_player_box`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row: ``active``, ``starter``, ``period`` (the inning the player entered),
        ``did_not_play`` with its ``reason``, ``ejected``, ``for_player_id`` (the player replaced, 0
        for a starter), the jersey and name, and ESPN's athlete and position links. A field ESPN
        does not send is null. Every id is ``Int64``.

    Raises:
        NoDataError: ESPN answered 404 for the player and game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_game_team_roster_entry
            entry = espn_mlb_game_team_roster_entry(event_id=401701044, team_id=10, athlete_id=33192)
            print(entry.shape)

        Pipeline next step (one line)::

            entry.select("display_name", "starter", "period")

    See Also:
        * :func:`espn_mlb_game_player_box` -- the player's stats in the game.
        * `baseballr`_ -- R sister package; ``espn_mlb_game_team_roster_entry`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json(
        "mlb", "events", event_id, "competitions", event_id, "competitors", team_id, "roster", athlete_id, **kwargs
    )
    frame = _tables.game_team_roster_entry(payload, "mlb", event_id, team_id, athlete_id)
    return _to_pandas(frame, return_as_pandas)
