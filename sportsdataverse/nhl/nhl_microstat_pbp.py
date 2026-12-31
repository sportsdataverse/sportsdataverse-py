"""NHL play-by-play in the microstat ("Task-0.1") contract, built from the api-web feed.

``nhl_expected_assists``, ``nhl_faceoff_value``, ``nhl_penalty_value`` and
``nhl_zone_transitions`` read a play-by-play frame in one fixed shape: the
api-web ``gamecenter/{game_id}/play-by-play`` plays with their ``details``
fields renamed (``details.zoneCode`` -> ``zone_code``,
``details.winningPlayerId`` -> ``winning_player_id``, ...), every id a string,
plus ``game_id``, ``season``, ``event_idx`` and ``home_team_id``. This module
builds that frame.

The converter reads the raw api-web payload, not the released
``load_nhl_pbp_full`` frame. That frame has carried the zone code, situation
code, team ids and penalty type code since its December 2026 rebuild, but it is
not in this contract: its events are named differently (``FACEOFF``, not
``faceoff``), its ids are integers, most of its players are in
``event_player_1_id`` to ``event_player_3_id``, and it adds line-change rows.
The microstat constants (faceoff zone weights, zone-entry and penalty values)
were fitted on the api-web fields themselves.

Example:
    Quick start::

        from sportsdataverse.nhl.nhl_microstat_pbp import nhl_microstat_pbp
        from sportsdataverse.nhl.nhl_faceoff_value import nhl_faceoff_value

        pbp = nhl_microstat_pbp([2023020001, 2023020002])
        print(nhl_faceoff_value(pbp).head())

See Also:
    * `nhl-api-py`_ -- Python NHL API client (companion data source).

.. _nhl-api-py: https://github.com/coreyjs/nhl-api-py
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Mapping
from typing import Any, Literal, overload

import pandas as pd
import polars as pl

from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_pbp

__all__ = ["nhl_microstat_pbp", "nhl_web_pbp_to_microstat"]

# api-web parsed column -> contract column. Mirrors the corpus capture
# (tools/models/nhl_microstat/capture_corpus.py::PBP_RENAME), which built the
# committed tests/fixtures/nhl_microstat/pbp_2024_slice.parquet.
_RENAME: dict[str, str] = {
    "details_event_owner_team_id": "event_owner_team_id",
    "details_zone_code": "zone_code",
    "details_x_coord": "x_coord",
    "details_y_coord": "y_coord",
    "details_winning_player_id": "winning_player_id",
    "details_losing_player_id": "losing_player_id",
    "details_scoring_player_id": "scoring_player_id",
    "details_assist1_player_id": "assist1_player_id",
    "details_assist2_player_id": "assist2_player_id",
    "details_shooting_player_id": "shooting_player_id",
    "details_committed_by_player_id": "committed_player_id",
    "details_drawn_by_player_id": "drawn_player_id",
    "details_type_code": "penalty_type_code",
    "details_shot_type": "shot_type",
    "period_descriptor_number": "period",
}

_ID_COLS: tuple[str, ...] = (
    "event_owner_team_id",
    "winning_player_id",
    "losing_player_id",
    "scoring_player_id",
    "assist1_player_id",
    "assist2_player_id",
    "shooting_player_id",
    "committed_player_id",
    "drawn_player_id",
)

MICROSTAT_PBP_SCHEMA: dict[str, pl.PolarsDataType] = {
    "game_id": pl.Utf8,
    "season": pl.Int64,
    "event_idx": pl.Int64,
    "period": pl.Int64,
    "time_in_period": pl.Utf8,
    "type_desc_key": pl.Utf8,
    "event_owner_team_id": pl.Utf8,
    "zone_code": pl.Utf8,
    "x_coord": pl.Float64,
    "y_coord": pl.Float64,
    "situation_code": pl.Utf8,
    "home_team_id": pl.Utf8,
    "home_team_defending_side": pl.Utf8,
    "winning_player_id": pl.Utf8,
    "losing_player_id": pl.Utf8,
    "scoring_player_id": pl.Utf8,
    "assist1_player_id": pl.Utf8,
    "assist2_player_id": pl.Utf8,
    "shooting_player_id": pl.Utf8,
    "committed_player_id": pl.Utf8,
    "drawn_player_id": pl.Utf8,
    "penalty_type_code": pl.Utf8,
    "shot_type": pl.Utf8,
}


def _id_to_str(value: Any) -> str | None:
    """Return an integer-valued id as its decimal string, or ``None`` when absent."""
    if value is None or value == "":
        return None
    return str(int(value))


def _season_end_year(payload: Mapping[str, Any], game_id: str) -> int:
    """Return the season's end year: api-web's ``20232024`` -> ``2024``."""
    season = payload.get("season")
    if season is not None and len(str(season)) == 8:
        return int(str(season)[4:])
    # NHL game ids lead with the season's start year (2023020001 -> 2023-24).
    return int(game_id[:4]) + 1


_FINAL_STATES = frozenset({"FINAL", "OFF"})


def _convert_one(payload: Mapping[str, Any], *, require_final: bool) -> pl.DataFrame:
    game_id = _id_to_str(payload.get("id"))
    state = payload.get("gameState")
    if require_final and state not in _FINAL_STATES:
        raise ValueError(
            f"game {game_id} is not final (gameState={state!r}); its plays would be partial. "
            "Pass only finished games, or require_final=False."
        )
    plays = payload.get("plays") or []
    if game_id is None or not plays:
        return pl.DataFrame(schema=MICROSTAT_PBP_SCHEMA)
    home_team_id = _id_to_str((payload.get("homeTeam") or {}).get("id"))
    season = _season_end_year(payload, game_id)

    df = parse_nhl_web_pbp(dict(payload))
    df = df.rename({k: v for k, v in _RENAME.items() if k in df.columns})
    df = df.with_columns(
        pl.lit(game_id, dtype=pl.Utf8).alias("game_id"),
        pl.lit(season, dtype=pl.Int64).alias("season"),
        pl.int_range(pl.len(), dtype=pl.Int64).alias("event_idx"),
        pl.lit(home_team_id, dtype=pl.Utf8).alias("home_team_id"),
    )
    missing = [c for c in MICROSTAT_PBP_SCHEMA if c not in df.columns]
    df = df.with_columns(pl.lit(None).alias(c) for c in missing)
    # Ids arrive as integers; Int64 -> Utf8 gives "8475158", never "8475158.0".
    df = df.with_columns(pl.col(c).cast(pl.Int64, strict=False).cast(pl.Utf8) for c in _ID_COLS)
    return df.select(pl.col(c).cast(dtype) for c, dtype in MICROSTAT_PBP_SCHEMA.items())


@overload
def nhl_web_pbp_to_microstat(
    payloads: Mapping[str, Any] | Iterable[Mapping[str, Any]],
    *,
    require_final: bool = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nhl_web_pbp_to_microstat(
    payloads: Mapping[str, Any] | Iterable[Mapping[str, Any]],
    *,
    require_final: bool = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nhl_web_pbp_to_microstat(
    payloads: Mapping[str, Any] | Iterable[Mapping[str, Any]],
    *,
    require_final: bool = True,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Convert raw api-web play-by-play payloads to the microstat pbp contract.

    No network access: pass payloads already fetched with
    ``nhl_web_pbp(game_id, return_parsed=False)`` (or read from disk). Plays
    keep the feed's order, and ``event_idx`` numbers them from 0 within each
    game. ``game_id`` and ``home_team_id`` come from the payload's ``id`` and
    ``homeTeam.id``. ``game_id`` is a string, as in the fitting corpus (the
    schedule loaders carry it as an integer: cast before joining). The models'
    constants were fitted on regular-season games; the converter does not
    filter by game type, so choose the games you pass.

    Args:
        payloads: One raw ``gamecenter/{game_id}/play-by-play`` JSON payload,
            or an iterable of them.
        require_final: Refuse a payload whose ``gameState`` is not ``"FINAL"``
            or ``"OFF"`` (a game not started or still in progress would give no
            plays or only some). ``False`` converts whatever plays it holds.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per play, in the column order below. Zero payloads, or payloads
        with no plays, return a zero-row frame with this schema.

        |col_name                 |type    |
        |:------------------------|:-------|
        |game_id                  |String  |
        |season                   |Int64   |
        |event_idx                |Int64   |
        |period                   |Int64   |
        |time_in_period           |String  |
        |type_desc_key            |String  |
        |event_owner_team_id      |String  |
        |zone_code                |String  |
        |x_coord                  |Float64 |
        |y_coord                  |Float64 |
        |situation_code           |String  |
        |home_team_id             |String  |
        |home_team_defending_side |String  |
        |winning_player_id        |String  |
        |losing_player_id         |String  |
        |scoring_player_id        |String  |
        |assist1_player_id        |String  |
        |assist2_player_id        |String  |
        |shooting_player_id       |String  |
        |committed_player_id      |String  |
        |drawn_player_id          |String  |
        |penalty_type_code        |String  |
        |shot_type                |String  |

    Raises:
        ValueError: With ``require_final``, a payload's game is not final; or a
            payload's ``id`` is not an integer, or two nonempty payloads share a game ID.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl.nhl_api_web import nhl_web_pbp
            from sportsdataverse.nhl.nhl_microstat_pbp import nhl_web_pbp_to_microstat

            raw = nhl_web_pbp(2023020001, return_parsed=False)
            pbp = nhl_web_pbp_to_microstat(raw)
            print(pbp.filter(pl.col("type_desc_key") == "faceoff").head())

    See Also:
        * `nhl-api-py`_ -- Python NHL API client (companion data source).

    .. _nhl-api-py: https://github.com/coreyjs/nhl-api-py
    """
    items = [payloads] if isinstance(payloads, Mapping) else list(payloads)
    # A second payload would restart event_idx at zero for the same game,
    # attaching two sets of players to a single event key.
    seen: set[str] = set()
    frames = []
    for payload in items:
        frame = _convert_one(payload, require_final=require_final)
        if frame.height:
            game_id = frame["game_id"][0]
            if game_id in seen:
                raise ValueError(f"duplicate game payload: {game_id}")
            seen.add(game_id)
        frames.append(frame)
    out = pl.concat(frames, how="vertical") if frames else pl.DataFrame(schema=MICROSTAT_PBP_SCHEMA)
    return out.to_pandas() if return_as_pandas else out


@overload
def nhl_microstat_pbp(
    game_ids: int | Iterable[int],
    *,
    sleep_seconds: float = ...,
    require_final: bool = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nhl_microstat_pbp(
    game_ids: int | Iterable[int],
    *,
    sleep_seconds: float = ...,
    require_final: bool = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nhl_microstat_pbp(
    game_ids: int | Iterable[int],
    *,
    sleep_seconds: float = 0.25,
    require_final: bool = True,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Fetch NHL games from api-web and return their plays in the microstat pbp contract.

    One request per game to ``api-web.nhle.com/v1/gamecenter/{game_id}/play-by-play``,
    made one at a time with ``sleep_seconds`` between them, then converted by
    :func:`nhl_web_pbp_to_microstat`. The result is the input that
    ``nhl_expected_assists``, ``nhl_faceoff_value``, ``nhl_penalty_value`` and
    ``nhl_zone_transitions`` take. A failed request raises (see Raises) rather
    than dropping the game, and with ``require_final`` so does a game that is
    not final. A game whose feed holds no plays (or, with
    ``require_final=False``, one not yet started) contributes no rows.

    Args:
        game_ids: One NHL game id or an iterable of them (e.g. 2023020001). A
            season's ids come from ``load_nhl_schedules([season])["game_id"]``.
        sleep_seconds: Pause between requests, in seconds.
        require_final: Refuse a game that is not final (see
            :func:`nhl_web_pbp_to_microstat`). ``False`` keeps a partial game's plays.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per play across the games, in order of first appearance of each game ID.
        Same columns as :func:`nhl_web_pbp_to_microstat`.

        |col_name                 |type    |
        |:------------------------|:-------|
        |game_id                  |String  |
        |season                   |Int64   |
        |event_idx                |Int64   |
        |period                   |Int64   |
        |time_in_period           |String  |
        |type_desc_key            |String  |
        |event_owner_team_id      |String  |
        |zone_code                |String  |
        |x_coord                  |Float64 |
        |y_coord                  |Float64 |
        |situation_code           |String  |
        |home_team_id             |String  |
        |home_team_defending_side |String  |
        |winning_player_id        |String  |
        |losing_player_id         |String  |
        |scoring_player_id        |String  |
        |assist1_player_id        |String  |
        |assist2_player_id        |String  |
        |shooting_player_id       |String  |
        |committed_player_id      |String  |
        |drawn_player_id          |String  |
        |penalty_type_code        |String  |
        |shot_type                |String  |

    Raises:
        NoDataError: api-web answered 404 for a game id.
        AssetFetchError: A request failed after retries (e.g. 429 or 5xx).
        ValueError: With ``require_final``, a game is not final.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import load_nhl_schedules
            from sportsdataverse.nhl.nhl_microstat_pbp import nhl_microstat_pbp
            from sportsdataverse.nhl.nhl_penalty_value import nhl_penalty_value

            ids = load_nhl_schedules([2024]).filter(pl.col("game_type") == "R")["game_id"]
            pbp = nhl_microstat_pbp(ids.to_list()[:10])
            print(nhl_penalty_value(pbp).head())

    See Also:
        * `nhl-api-py`_ -- Python NHL API client (companion data source).

    .. _nhl-api-py: https://github.com/coreyjs/nhl-api-py
    """
    from sportsdataverse.nhl.nhl_api_web import nhl_web_pbp

    ids = [int(game_ids)] if isinstance(game_ids, (int, str)) else list(dict.fromkeys(int(g) for g in game_ids))
    # Convert each game as it arrives, so a season never holds every raw payload at once.
    frames = []
    for i, gid in enumerate(ids):
        if i and sleep_seconds > 0:
            time.sleep(sleep_seconds)
        frames.append(_convert_one(nhl_web_pbp(gid, return_parsed=False), require_final=require_final))
    out = pl.concat(frames, how="vertical") if frames else pl.DataFrame(schema=MICROSTAT_PBP_SCHEMA)
    return out.to_pandas() if return_as_pandas else out
