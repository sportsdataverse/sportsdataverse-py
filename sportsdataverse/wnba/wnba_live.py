"""WNBA cdn.wnba.com liveData play-by-play, boxscore and scoreboard wrappers.

Thin shim over :mod:`sportsdataverse.nba.nba_live` -- ``cdn.wnba.com`` serves the
same liveData JSON shape as ``cdn.nba.com``, just under a different host and
``Origin``/``Referer``. The fetch helper (``_fetch_live``, curl_cffi Chrome
impersonation -- see the ``nba_live`` module docstring for the transport-spike
rationale) and both parsers (``parse_nba_live_pbp`` / ``parse_nba_live_boxscore``)
are reused verbatim; this module supplies only the ``league="wnba"`` host/header
switch, mirroring wehoop's ``wnba_live_pbp`` / ``wnba_live_boxscore``.
``wnba_live_scoreboard`` is the same shim over :func:`sportsdataverse.nba.nba_live.nba_live_scoreboard`.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse.nba.nba_live import (
    _fetch_live,
    _fetch_scoreboard,
    parse_nba_live_boxscore,
    parse_nba_live_pbp,
    parse_nba_live_scoreboard,
)

__all__ = ["wnba_live_pbp", "wnba_live_boxscore", "wnba_live_scoreboard"]


def _wnba_live(kind: str, game_id: str | int, *, proxy: dict[str, str] | None = None) -> dict[str, Any]:
    """Fetch a cdn.wnba.com liveData payload -- the one helper both public functions share."""
    return _fetch_live(kind, game_id, league="wnba", proxy=proxy)


def wnba_live_pbp(
    game_id: str | int,
    *,
    raw: bool = False,
    return_as_pandas: bool = False,
    proxy: dict[str, str] | None = None,
) -> Any:
    """Fetch and parse WNBA cdn.wnba.com liveData play-by-play for a game.

    Retrieves ``https://cdn.wnba.com/static/json/liveData/playbyplay/playbyplay_{game_id}.json``
    and parses it via :func:`sportsdataverse.nba.nba_live.parse_nba_live_pbp`. Carries
    the same per-whistle referee ids (``official_id``) and wall-clock timestamps
    (``time_actual``) as the NBA feed.

    Args:
        game_id: WNBA game ID (int or str). Zero-padded to 10 digits.
        raw: If True, return the raw JSON payload (dict) instead of a DataFrame.
        return_as_pandas: If True, return a pandas DataFrame instead of polars.
        proxy: Optional proxy dict passed through to the HTTP layer.

    Returns:
        If ``raw=True``, the raw JSON dict. Otherwise, a DataFrame with one row per
        action, parsed by :func:`sportsdataverse.nba.nba_live.parse_nba_live_pbp`. Its
        13 core columns (``game_id``, ``action_number``, ``period``, ``clock``,
        ``time_actual``, ``action_type``, ``sub_type``, ``team_id``, ``person_id``,
        ``official_id``, ``x_legacy``, ``y_legacy``, ``description``) are guaranteed
        on every frame, even a zero-row one, at their declared dtypes. Every other
        liveData action field is passed through, snake-cased, when the payload
        carries it, so an event-specific column such as ``block_person_id`` or
        ``foul_drawn_person_id`` is present only when the game had that event.

    Raises:
        ValueError: ``game_id`` is not one non-negative integer id -- a bool, a
            negative or fractional number, a string that is not all digits, or more than 10 digits
            (checked before any request).
        NoDataError: The game has no liveData play-by-play object.
        AssetFetchError: The fetch failed (network error, rate limit, or a
            bot-check block), or the 200 body is not a JSON object carrying the
            liveData ``game`` object -- checked with ``raw=True`` too.
        ImportError: curl_cffi is not installed -- required for the live
            transport (``pip install curl_cffi`` / ``sportsdataverse[all]``).

    Example:
        Fetch a game's live play-by-play::

            from sportsdataverse.wnba.wnba_live import wnba_live_pbp
            pbp = wnba_live_pbp("1022600097")
            print(pbp.filter(pbp["action_type"] == "foul").height)

        See Also:
            * `wehoop`_ -- R package for WNBA data access and visualization
            * `hoopR`_ -- R package for NBA data access and visualization

            .. _wehoop: https://wehoop.sportsdataverse.org
            .. _hoopR: https://hoopR.sportsdataverse.org
    """
    payload = _wnba_live("playbyplay", game_id, proxy=proxy)
    return payload if raw else parse_nba_live_pbp(payload, return_as_pandas=return_as_pandas)


def wnba_live_boxscore(
    game_id: str | int,
    *,
    raw: bool = False,
    return_as_pandas: bool = False,
    proxy: dict[str, str] | None = None,
) -> Any:
    """Fetch and parse WNBA cdn.wnba.com liveData boxscore for a game.

    Retrieves ``https://cdn.wnba.com/static/json/liveData/boxscore/boxscore_{game_id}.json``
    and parses it via :func:`sportsdataverse.nba.nba_live.parse_nba_live_boxscore`
    into six tables (game, officials, home/away players, home/away team).

    Args:
        game_id: WNBA game ID (int or str). Zero-padded to 10 digits.
        raw: If True, return the raw JSON payload (dict) instead of parsed DataFrames.
        return_as_pandas: If True, return pandas DataFrames instead of polars.
        proxy: Optional proxy dict passed through to the HTTP layer.

    Returns:
        If ``raw=True``, the raw JSON dict. Otherwise, a dict of six DataFrames
        (``game``, ``officials``, ``home_players``, ``away_players``,
        ``home_team``, ``away_team``) parsed by
        :func:`sportsdataverse.nba.nba_live.parse_nba_live_boxscore`. Their core
        columns are guaranteed on every frame, even a zero-row one, at their
        declared dtypes: ``game_id`` on all six, plus ``game_status``,
        ``game_time_utc``, ``home_team_id``, ``away_team_id``, and ``attendance`` on
        ``game``; ``person_id``, ``name``, ``jersey_num``, and ``assignment`` on
        ``officials``; ``team_id``, ``person_id``, ``name``, ``jersey_num``,
        ``position``, ``starter``, and ``played`` on the player frames; and
        ``team_id``, ``team_tricode``, and ``score`` on the team frames. Every other
        liveData field is passed through, snake-cased, with each nested
        ``statistics`` object flattened into ``statistics_*`` columns; a field only
        some players carry, such as ``not_playing_reason``, is present only when a
        player on that side has it.

    Raises:
        ValueError: ``game_id`` is not one non-negative integer id -- a bool, a
            negative or fractional number, a string that is not all digits, or more than 10 digits
            (checked before any request).
        NoDataError: The game has no liveData boxscore object.
        AssetFetchError: The fetch failed (network error, rate limit, or a
            bot-check block), or the 200 body is not a JSON object carrying the
            liveData ``game`` object -- checked with ``raw=True`` too.
        ImportError: curl_cffi is not installed -- required for the live
            transport (``pip install curl_cffi`` / ``sportsdataverse[all]``).

    Example:
        Fetch a game's live boxscore::

            from sportsdataverse.wnba.wnba_live import wnba_live_boxscore
            result = wnba_live_boxscore("1022600097")
            officials = result["officials"]
            print(officials.select("person_id", "name", "assignment"))

        See Also:
            * `wehoop`_ -- R package for WNBA data access and visualization
            * `hoopR`_ -- R package for NBA data access and visualization

            .. _wehoop: https://wehoop.sportsdataverse.org
            .. _hoopR: https://hoopR.sportsdataverse.org
    """
    payload = _wnba_live("boxscore", game_id, proxy=proxy)
    return payload if raw else parse_nba_live_boxscore(payload, return_as_pandas=return_as_pandas)


def wnba_live_scoreboard(
    *,
    raw: bool = False,
    return_as_pandas: bool = False,
    proxy: dict[str, str] | None = None,
) -> Any:
    """Fetch and parse today's WNBA scoreboard from cdn.wnba.com.

    Retrieves ``https://cdn.wnba.com/static/json/liveData/scoreboard/todaysScoreboard_10.json``
    and parses it via :func:`sportsdataverse.nba.nba_live.parse_nba_live_scoreboard`.
    The file holds one day only, named by ``game_date``. Out of season it is still
    published, with no games. For another date use ``wnba_stats_scoreboardv3``.

    Args:
        raw: If True, return the raw JSON payload (dict) instead of parsed DataFrames.
        return_as_pandas: If True, return pandas DataFrames instead of polars.
        proxy: Optional proxy dict passed through to the HTTP layer.

    Returns:
        If ``raw=True``, the raw JSON dict. Otherwise a dict of two DataFrames:
        ``games`` (one row per game: status, clock, both teams with record and
        score, each side's leading player) and ``periods`` (one row per game, team
        and period). A day with no games gives zero-row frames with every core
        column.

    Raises:
        NoDataError: The CDN has no scoreboard file.
        AssetFetchError: The fetch failed (network error, rate limit, or a
            bot-check block), or the 200 body is not a JSON object carrying the
            ``scoreboard`` object -- checked with ``raw=True`` too.
        ImportError: curl_cffi is not installed -- required for the live
            transport (``pip install curl_cffi`` / ``sportsdataverse[all]``).

    Example:
        Today's scores::

            from sportsdataverse.wnba.wnba_live import wnba_live_scoreboard
            board = wnba_live_scoreboard()
            print(board["games"].select("game_status_text", "away_team_tricode", "away_score",
                                        "home_team_tricode", "home_score"))

        See Also:
            * `wehoop`_ -- R package for WNBA data access and visualization
            * `hoopR`_ -- R package for NBA data access and visualization

            .. _wehoop: https://wehoop.sportsdataverse.org
            .. _hoopR: https://hoopR.sportsdataverse.org
    """
    payload = _fetch_scoreboard("wnba", proxy=proxy)
    return payload if raw else parse_nba_live_scoreboard(payload, return_as_pandas=return_as_pandas)
