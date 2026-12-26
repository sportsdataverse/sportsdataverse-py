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

from sportsdataverse.baseball import _espn_baseball_game_tables as _tables
from sportsdataverse.baseball._espn_baseball_parsed import (
    _core_json,
    _summary_json,
    _to_pandas,
    helper_espn_baseball_pbp,
    helper_espn_baseball_player_box,
    helper_espn_baseball_team_box,
)

__all__ = [
    "espn_college_baseball_game_all",
    "espn_college_baseball_game_player_box",
    "espn_college_baseball_game_team_records",
    "espn_college_baseball_game_team_roster_entry",
    "espn_college_baseball_game_team_score",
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


def espn_college_baseball_game_player_box(
    event_id: int | str,
    team_id: int | str,
    athlete_id: int | str,
    stat_type: int = 0,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Pull every stat ESPN keeps for one player in one college baseball game, one row per stat.

    The baseballr table of the same name (``baseballr::espn_college_baseball_game_player_box``), over ESPN's Core v2
    route. :func:`espn_college_baseball_player_box` has every player of the game in one request, with fewer stats.

    Args:
        event_id: ESPN game (event) id, from :func:`espn_college_baseball_scoreboard`.
        team_id: ESPN team id of one of the game's two teams.
        athlete_id: ESPN athlete id, from :func:`espn_college_baseball_player_box`.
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

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_player_box
            box = espn_college_baseball_game_player_box(event_id=401675653, team_id=199, athlete_id=54809)
            print(box.shape)

        Pipeline next step (one line)::

            box.filter(pl.col("category_name") == "batting").select("stat_display", "display_value")

    See Also:
        * :func:`espn_college_baseball_player_box` -- the box score of every player.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_game_player_box`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json(
        "college_baseball",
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
    frame = _tables.game_player_box(payload, "college_baseball", event_id, team_id, athlete_id, stat_type)
    return _to_pandas(frame, return_as_pandas)


def espn_college_baseball_game_team_score(
    event_id: int | str, team_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one team's score in one college baseball game.

    The baseballr table of the same name (``baseballr::espn_college_baseball_game_team_score``), over ESPN's Core v2
    route.

    Args:
        event_id: ESPN game (event) id, from :func:`espn_college_baseball_scoreboard`.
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

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_team_score
            score = espn_college_baseball_game_team_score(event_id=401675653, team_id=199)
            print(score.shape)

        Pipeline next step (one line)::

            score.select("team_id", "value", "winner")

    See Also:
        * :func:`espn_college_baseball_game_team_records` -- the records the team carried into the game.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_game_team_score`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json(
        "college_baseball", "events", event_id, "competitions", event_id, "competitors", team_id, "score", **kwargs
    )
    return _to_pandas(_tables.game_team_score(payload, "college_baseball", event_id, team_id), return_as_pandas)


def espn_college_baseball_game_team_records(
    event_id: int | str, team_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull the win-loss records ESPN attaches to one team in one college baseball game.

    The baseballr table of the same name (``baseballr::espn_college_baseball_game_team_records``), over ESPN's Core v2
    route.

    Args:
        event_id: ESPN game (event) id, from :func:`espn_college_baseball_scoreboard`.
        team_id: ESPN team id of one of the game's two teams.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per record (ESPN keeps the overall one): its names, the ``summary``
        (``"60-13"``) and the win percentage in ``value``. Every id is ``Int64``.

    Raises:
        NoDataError: ESPN answered 404 for the team and game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_team_records
            records = espn_college_baseball_game_team_records(event_id=401675653, team_id=199)
            print(records.shape)

        Pipeline next step (one line)::

            records.select("name", "summary", "value")

    See Also:
        * :func:`espn_college_baseball_game_team_score` -- the team's score in the game.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_game_team_records`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json(
        "college_baseball", "events", event_id, "competitions", event_id, "competitors", team_id, "records", **kwargs
    )
    return _to_pandas(_tables.game_team_records(payload, "college_baseball", event_id, team_id), return_as_pandas)


def espn_college_baseball_game_team_roster_entry(
    event_id: int | str, team_id: int | str, athlete_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one player's roster entry for one college baseball game: starter, active, period entered.

    The baseballr table of the same name (``baseballr::espn_college_baseball_game_team_roster_entry``), over ESPN's
    Core v2 route.
    ESPN answered HTTP 500 for every college player tried in December 2026, which raises here;
    baseballr reports it and returns nothing.

    Args:
        event_id: ESPN game (event) id, from :func:`espn_college_baseball_scoreboard`.
        team_id: ESPN team id of one of the game's two teams.
        athlete_id: ESPN athlete id, from :func:`espn_college_baseball_player_box`.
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

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_team_roster_entry
            entry = espn_college_baseball_game_team_roster_entry(event_id=401675653, team_id=199, athlete_id=54809)
            print(entry.shape)

        Pipeline next step (one line)::

            entry.select("display_name", "starter", "period")

    See Also:
        * :func:`espn_college_baseball_game_player_box` -- the player's stats in the game.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_game_team_roster_entry`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json(
        "college_baseball",
        "events",
        event_id,
        "competitions",
        event_id,
        "competitors",
        team_id,
        "roster",
        athlete_id,
        **kwargs,
    )
    frame = _tables.game_team_roster_entry(payload, "college_baseball", event_id, team_id, athlete_id)
    return _to_pandas(frame, return_as_pandas)
