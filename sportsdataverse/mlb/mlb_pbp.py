from __future__ import annotations

from typing import Any, Dict, Union

import pandas as pd
import polars as pl

from sportsdataverse.baseball._espn_baseball_parsed import _summary_json, _to_pandas, helper_espn_baseball_pbp

__all__ = ["espn_mlb_pbp"]


def espn_mlb_pbp(
    game_id: int, raw: bool = False, return_as_pandas: bool = False, **kwargs: Any
) -> Union[pl.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """espn_mlb_pbp - pull one MLB game's play-by-play from ESPN's ``summary`` endpoint.

    The baseballr table of the same name (``baseballr::espn_mlb_pbp``): one row per pitch and play
    event, with every play field ESPN sends flattened to a column, the home and away teams and the
    game header. One request to::

        https://site.api.espn.com/apis/site/v2/sports/baseball/mlb/summary?event={game_id}

    Args:
        game_id (int): ESPN game id (the "event id"), from :func:`espn_mlb_schedule`.
        raw (bool): Return the full summary payload (a dict) instead of the play-by-play frame.
        return_as_pandas (bool): Return a pandas frame instead of polars (pyarrow-backed columns,
            so the nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per play event, in ESPN's order. The columns are ESPN's play fields,
        flattened and snake-cased the way baseballr names them (``pitch_type_text``,
        ``pitch_coordinate_x``, ``period_number``, ``on_first_athlete_id`` ...); ``type`` lists the
        play's participants' roles in order (``pitcher``, ``batter``, ``onFirst`` ...) and
        ``athlete_id_1`` - ``athlete_id_3`` are the first three of them (the pitcher is first; on
        a pitch with no batter listed the second is a runner); then the ``home_team_*`` and
        ``away_team_*`` columns and ``game_id``, ``season``, ``season_type``, ``game_date``,
        ``game_date_time``. A zero-row frame with the documented columns when ESPN has no plays
        for the game. With ``raw=True``, the summary payload's dict (top-level keys such as
        ``header``, ``boxscore``, ``plays``, ``winprobability``, ``pickcenter``).

    Raises:
        NoDataError: ESPN answered 404 for the game, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_pbp
            pbp = espn_mlb_pbp(game_id=401569534)
            print(pbp.shape)

        The raw payload (what this function returned before it parsed the plays)::

            game = espn_mlb_pbp(game_id=401569534, raw=True)
            sorted(game.keys())

        Pipeline next step (one line)::

            import polars as pl
            pbp.filter(pl.col("type_type") == "play-result").select("period_display_value", "text")

    See Also:
        * :func:`espn_mlb_summary`: the same payload as tidy frames (``plays``, ``boxscore_team``,
          ``boxscore_player``, ...). ESPN's ``outs`` is not the count after the play in every game: some games
          carry the half-inning's last count on every row, and runner plays often carry 0.
        * :func:`mlb_pbp` -- statsapi.mlb.com's feed, with Statcast-level pitch detail ESPN lacks.
        * `baseballr`_ -- R sister package; ``espn_mlb_pbp`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _summary_json("mlb", game_id, **kwargs)
    if raw:
        return payload
    return _to_pandas(helper_espn_baseball_pbp(payload), return_as_pandas)
