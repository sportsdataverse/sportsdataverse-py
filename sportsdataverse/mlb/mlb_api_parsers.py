"""sportsdataverse.mlb.mlb_api_parsers — polars parsers for the official
MLB Stats API at ``statsapi.mlb.com/api/v1/``.

**Documentation**:

* MLB Stats API parser deep-dive: https://py.sportsdataverse.org/docs/mlb/parsers
* MLB module overview: https://py.sportsdataverse.org/docs/mlb/
* Parsers overview: https://py.sportsdataverse.org/docs/parsers/

The wrappers in :mod:`sportsdataverse.mlb.mlb_api` all return ``Dict``;
this module turns those payloads into tidy polars (or pandas)
DataFrames. Mirrors the design of
:mod:`sportsdataverse._common_espn_parsers`:

* Every parser returns ``polars.DataFrame`` by default; pass
  ``return_as_pandas=True`` for pandas.
* Empty / malformed payloads return a zero-row frame instead of
  raising. A row list whose rows are not objects (an upstream schema
  change) also gives zero rows, and warns
  :class:`~sportsdataverse.errors.SchemaDriftWarning` naming the payload
  path, so drift never reads as "no data".
* Output columns are snake-cased via
  :func:`sportsdataverse.dl_utils.underscore`.
* Most parsers use :func:`pandas.json_normalize` for one-pass
  flattening of nested dicts.

Parser → endpoint mapping
-------------------------

* :func:`parse_mlb_api_schedule`     → :func:`mlb_schedule`
                                       (unrolls ``dates[].games[]``)
* :func:`parse_mlb_api_teams`        → :func:`mlb_teams`
                                       (one row per team from ``teams[]``)
* :func:`parse_mlb_api_team_roster`  → :func:`mlb_team_roster`
                                       (one row per player from ``roster[]``)
* :func:`parse_mlb_api_standings`    → :func:`mlb_standings`
                                       (unrolls ``records[].teamRecords[]``)
* :func:`parse_mlb_api_person_stats` → :func:`mlb_person_stats` and
                                       :func:`mlb_team_stats`
                                       (unrolls ``stats[].splits[]``)
* :func:`parse_mlb_api_runners`, :func:`parse_mlb_api_pitches`
                                     → raw :func:`mlb_play_by_play`,
                                       :func:`mlb_pbp_live` or
                                       :func:`mlb_win_probability`
                                       (unroll ``allPlays[].runners[]`` and
                                       ``allPlays[].playEvents[]``)
* :func:`parse_mlb_api_pbp`          → :func:`mlb_pbp` and raw :func:`mlb_pbp_live`
                                       (one row per event of the live feed)
* :func:`parse_mlb_api_list`         → generic fallback for any
                                       ``{copyright, <key>: [...]}`` payload
                                       (venues, sports, leagues, divisions,
                                       seasons, awards, umpires, etc.)
"""

from __future__ import annotations

from collections.abc import Callable as _Callable

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _cast_id_columns, _pandas_ids
from sportsdataverse._parser_common import (
    _FROM_PANDAS_ERRORS,
    _as_dict,
    _empty_frame,
    _encode_nested,
    _json_normalize,
    _snake_columns,
)
from sportsdataverse.errors import _SHAPE_ERRORS, _first_row, _object_rows, _warn_schema_drift
from sportsdataverse.mlb.mlb_api_pbp_parser import parse_mlb_api_pbp

# ---------------------------------------------------------------------------
# Internal helpers (mirror _common_espn_parsers conventions)
# ---------------------------------------------------------------------------


def _to_output(df: pd.DataFrame, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    if return_as_pandas:
        return df
    try:
        return pl.from_pandas(df)
    except _FROM_PANDAS_ERRORS:
        # A mixed-type object column (e.g. ints and strings) fails the Arrow conversion:
        # stringify the object columns rather than lose the frame.
        df2 = df.copy()
        for col in [c for c in df2.columns if df2[c].dtype == "object"]:
            df2[col] = df2[col].astype(str)
        return pl.from_pandas(df2)


def _flatten_rows(items: object, return_as_pandas: bool, where: str) -> pl.DataFrame | pd.DataFrame:
    """Generic: ``pd.json_normalize`` a list of dicts → tidy frame.

    Writes a list-valued cell as JSON text (``json.loads`` reads it back) so polars can ingest the frame.
    Returns a zero-row frame when ``items`` is missing or empty. ``where`` names the
    parser and payload path in the :class:`~sportsdataverse.errors.SchemaDriftWarning`
    warned when the list holds something other than objects (A-L60).
    """
    if not isinstance(items, list):
        return _empty_frame(return_as_pandas)
    try:
        rows = [row for row in _object_rows(items) if row]
        if not rows:
            return _empty_frame(return_as_pandas)
        df = _json_normalize(rows, sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift(where, exc, stacklevel=4)
        return _empty_frame(return_as_pandas)
    for col in df.columns:
        if df[col].apply(lambda v: isinstance(v, list)).any():
            df[col] = df[col].apply(_encode_nested)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ---------------------------------------------------------------------------
# Generic list flattener (covers venues / sports / leagues / divisions /
# seasons / awards / umpires / draft_prospects / etc.)
# ---------------------------------------------------------------------------


# Common top-level array keys in Stats API responses. Tried in order.
_LIST_KEYS = (
    "teams",
    "venues",
    "sports",
    "leagues",
    "divisions",
    "seasons",
    "awards",
    "awardRecipients",
    "umpires",
    "people",
    "players",
    "items",
    "records",
    # Additional top-level list wrappers used by the broader MLB Stats API
    # surface (conferences, jobs/roster directories, high/low, leaders,
    # free agents, team/league stats). Appended so the existing key order /
    # behavior above is unchanged.
    "conferences",
    "roster",
    "highLowResults",
    "leagueLeaders",
    "freeAgents",
    "stats",
    "series",
)


def parse_mlb_api_list(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Generic parser for any MLB Stats API response that wraps a list
    of records under a known top-level key.

    Walks the payload looking for the first key in
    ``{teams, venues, sports, leagues, divisions, seasons, awards,
    awardRecipients, umpires, people, players, items, records}`` that
    resolves to a non-empty list of dicts, then flattens it.

    Use a dedicated parser (:func:`parse_mlb_api_schedule`,
    :func:`parse_mlb_api_standings`, :func:`parse_mlb_api_person_stats`)
    for endpoints that need extra unrolling logic.

    Args:
        payload: Raw JSON dict from any ``mlb_*`` wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per item. Zero rows
        when no recognized list key resolves.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_team
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_list

            df = parse_mlb_api_list(mlb_team(team_id=10, return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    # Prefer a usable list over a scalar context array, but report a malformed
    # list when no record list follows it (R967-1).
    malformed = None
    for key in _LIST_KEYS:
        candidate = payload.get(key)
        if not isinstance(candidate, list):
            continue
        first = _first_row(candidate)
        if isinstance(first, dict):
            return _flatten_rows(candidate, return_as_pandas, where=f"parse_mlb_api_list: {key}")
        if first is not None and malformed is None:
            malformed = key
    if malformed is not None:
        _object_rows(payload[malformed], f"parse_mlb_api_list: {malformed}")
    return _empty_frame(return_as_pandas)


# ---------------------------------------------------------------------------
# Schedule
# ---------------------------------------------------------------------------


def parse_mlb_api_schedule(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Stats API schedule response into a tidy frame of games.

    Stats API ships the schedule as
    ``{dates: [{date, games: [...]}, ...], totalGames, ...}``. This
    parser walks every ``dates[].games[]``, prefixes the schedule date
    onto each game row, and produces one row per game with the rich
    nested ``teams.home.*`` / ``teams.away.*`` / ``venue.*`` / ``status.*``
    fields flattened.

    Args:
        payload: Raw JSON dict from :func:`mlb_schedule` or
            :func:`mlb_schedule_postseason`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per game.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_game_changes
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_schedule

            raw = mlb_game_changes(sport_id=1, updated_since="2023-09-01T00:00:00Z", return_parsed=False)
            df = parse_mlb_api_schedule(raw)
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    dates = payload.get("dates") or []
    if not isinstance(dates, list) or not dates:
        return _empty_frame(return_as_pandas)
    rows: list[dict[str, object]] = []
    for date_entry in dates:
        if not isinstance(date_entry, dict) or not isinstance(date_entry.get("games"), list):
            continue
        rows.extend(
            {"schedule_date": date_entry.get("date"), **game}
            for game in date_entry["games"]
            if isinstance(game, dict) and game
        )
    return _flatten_rows(rows, return_as_pandas, where="parse_mlb_api_schedule: rows")


# ---------------------------------------------------------------------------
# Teams + team roster
# ---------------------------------------------------------------------------


def parse_mlb_api_teams(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_teams()`` into one row per team."""
    return _flatten_rows(_as_dict(payload).get("teams"), return_as_pandas, where="parse_mlb_api_teams: teams")


def parse_mlb_api_team_roster(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_team_roster()`` into one row per player.

    Input: ``{roster: [{person, jerseyNumber, position, status}, ...],
    teamId, rosterType, ...}``. The ``person`` / ``position`` / ``status``
    sub-dicts are flattened (``person_id``, ``position_abbreviation``,
    ``status_code``).

    Args:
        payload: What ``mlb_team_roster()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_team_roster
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_team_roster

            df = parse_mlb_api_team_roster(mlb_team_roster(team_id=10, return_parsed=False))
            print(df.shape)
    """
    return _flatten_rows(_as_dict(payload).get("roster"), return_as_pandas, where="parse_mlb_api_team_roster: roster")


# ---------------------------------------------------------------------------
# Standings
# ---------------------------------------------------------------------------


def parse_mlb_api_standings(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_standings()`` into one row per (division × team).

    Input: ``{records: [{standingsType, league, division, sport,
    teamRecords: [...]}, ...]}``. This parser walks each division's
    ``teamRecords[]`` and prefixes the division identifiers onto each
    team row, so a single output row carries both the division context
    (``division_id``, ``league_id``) and the team's full standing stats
    (wins, losses, pct, gamesBack, streak, division/league/sport rank,
    home/away/extraInning records, etc.).
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    records = payload.get("records") or []
    if not isinstance(records, list) or not records:
        return _empty_frame(return_as_pandas)
    rows = []
    for div_entry in records:
        if not isinstance(div_entry, dict):
            continue
        # Namespace the division-level fields with a ``standings_`` prefix
        # so they don't collide with same-named team-record fields when
        # ``pd.json_normalize`` flattens the inner dict (e.g. teamRecords
        # has its own ``lastUpdated``).
        div_base = {
            "standings_type": div_entry.get("standingsType"),
            "standings_league_id": (div_entry.get("league") or {}).get("id"),
            "standings_league_name": (div_entry.get("league") or {}).get("name"),
            "standings_division_id": (div_entry.get("division") or {}).get("id"),
            "standings_division_name": (div_entry.get("division") or {}).get("name"),
            "standings_last_updated": div_entry.get("lastUpdated"),
        }
        for team_row in div_entry.get("teamRecords") or []:
            row = dict(div_base)
            row.update((team_row or {}).items())
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_mlb_api_standings: rows")


# ---------------------------------------------------------------------------
# Person stats (splits) — also matches mlb_team_stats
# ---------------------------------------------------------------------------


def parse_mlb_api_person_stats(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_person_stats()`` / ``mlb_team_stats()`` into
    one row per stats split.

    Input: ``{stats: [{type, group, exemptions, splits: [{season, stat,
    team, player, league, sport, gameType}, ...]}, ...]}``. Each
    ``stats[]`` entry corresponds to a (statsType × statsGroup) bucket
    (e.g. ``season`` × ``hitting``); each ``splits[]`` row is one
    sliced view (e.g. one season, one team, one game-type). This parser
    flattens each ``splits[]`` row and prefixes ``stats_type`` /
    ``stats_group`` from the parent so a single output row carries both
    context columns and the wide ``stat_*`` block (34+ columns of
    batting/pitching/fielding metrics depending on the group).

    Args:
        payload: Raw JSON dict from :func:`mlb_person_stats` or
            :func:`mlb_team_stats`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per split.
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    stats = payload.get("stats") or []
    if not isinstance(stats, list) or not stats:
        return _empty_frame(return_as_pandas)
    rows = []
    for block in stats:
        if not isinstance(block, dict):
            continue
        block_base = {
            "stats_type": (block.get("type") or {}).get("displayName"),
            "stats_group": (block.get("group") or {}).get("displayName"),
        }
        for split in block.get("splits") or []:
            row = dict(block_base)
            row.update((split or {}).items())
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_mlb_api_person_stats: rows")


_OFFICIALS_SCHEMA = {
    "game_pk": pl.Int64,
    "official_id": pl.Utf8,
    "official_name": pl.Utf8,
    "official_position": pl.Utf8,
}


def parse_mlb_api_boxscore(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_boxscore()`` into one row per (team-side × player).

    Input: ``{teams: {home: {team, teamStats, players: {ID######: {...}}},
    away: {...}}}``. The ``players`` block is a *dict keyed by* ``ID<id>``
    rather than a list, so this parser walks each side's players, prefixes
    ``team_side`` / ``team_id`` / ``team_name`` onto every player row, and
    flattens the nested ``person`` / ``position`` / ``stats.batting`` /
    ``stats.pitching`` / ``stats.fielding`` / ``seasonStats`` sub-dicts into a
    wide ``*_*`` column block.

    Args:
        payload: Raw JSON dict from :func:`mlb_boxscore`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per player on either roster.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_boxscore
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_boxscore

            df = parse_mlb_api_boxscore(mlb_boxscore(game_pk=716390, return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    teams = payload.get("teams") or {}
    rows = []
    for side in ("home", "away"):
        side_data = teams.get(side) or {}
        team = side_data.get("team") or {}
        team_base = {"team_side": side, "team_id": team.get("id"), "team_name": team.get("name")}
        for player in (side_data.get("players") or {}).values():
            row = dict(team_base)
            row.update((player or {}).items())
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_mlb_api_boxscore: rows")


def parse_mlb_api_officials(
    payload: dict, return_as_pandas: bool = False, game_pk: int | None = None
) -> pl.DataFrame | pd.DataFrame:
    """Parse a game's umpires into one row per umpire.

    Reads the ``officials`` list from either payload that carries it: the boxscore
    (``mlb_boxscore(..., return_parsed=False)``) or the live feed (``mlb_pbp_live()``, where it sits
    under ``liveData.boxscore``). Regular-season games have four umpires and postseason games six
    (``Left Field`` and ``Right Field`` are added). Before 2000 MLB's own record is incomplete: many
    games list only some of the crew, so check for a ``Home Plate`` row before relying on one.

    Args:
        payload: Raw JSON dict of a boxscore or a live feed.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.
        game_pk: MLB game id to stamp on the rows. The live feed carries its own; the boxscore does
            not, so ``game_pk`` is null for a boxscore parsed without it.

    Returns:
        ``pl.DataFrame`` (or pandas) with ``game_pk`` (Int64), ``official_id`` (Int64, the MLBAM
        person id), ``official_name`` and ``official_position``. Zero rows with the same columns when
        the payload lists no umpires.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_pbp_live, parse_mlb_api_officials
            parse_mlb_api_officials(mlb_pbp_live(716550))
    """
    payload = _as_dict(payload)
    box = _as_dict(_as_dict(payload.get("liveData")).get("boxscore")) or payload
    pk = game_pk if game_pk is not None else payload.get("gamePk")
    try:
        rows = []
        for entry in _object_rows(box.get("officials")):
            person = _as_dict(entry.get("official"))
            rows.append(
                {
                    "game_pk": pk,
                    "official_id": None if person.get("id") is None else str(person["id"]),
                    "official_name": person.get("fullName"),
                    "official_position": entry.get("officialType"),
                }
            )
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_mlb_api_officials: officials[]", exc)
        rows = []
    # The ids go in as text: a non-integer one keeps the column and every row, and warns.
    df = _cast_id_columns(pl.DataFrame(rows, schema=_OFFICIALS_SCHEMA), "parse_mlb_api_officials: officials[]")
    return _pandas_ids(df) if return_as_pandas else df


def parse_mlb_api_linescore(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_linescore()`` into one row per inning.

    Input: ``{innings: [{num, ordinalNum, home: {runs, hits, errors,
    leftOnBase}, away: {...}}, ...]}``. Each inning row is flattened so the
    home/away sub-dicts become ``home_runs`` / ``away_hits`` columns.

    Args:
        payload: Raw JSON dict from :func:`mlb_linescore`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per inning.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_linescore
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_linescore

            df = parse_mlb_api_linescore(mlb_linescore(game_pk=716390, return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    return _flatten_rows(payload.get("innings"), return_as_pandas, where="parse_mlb_api_linescore: innings")


def parse_mlb_api_play_by_play(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_play_by_play()`` into one row per play.

    Input: ``{allPlays: [{result, about, count, matchup, ...}, ...]}``. Each
    ``allPlays[]`` entry is flattened: nested ``result.*`` / ``about.*`` /
    ``count.*`` / ``matchup.*`` dicts become columns, and list fields
    (``runners``, ``play_events``) become JSON text. For the runners and the
    pitches as tables, pass the raw payload to :func:`parse_mlb_api_runners`
    or :func:`parse_mlb_api_pitches`.

    Args:
        payload: Raw JSON dict from :func:`mlb_play_by_play`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per play (at-bat).

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_play_by_play
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_play_by_play

            df = parse_mlb_api_play_by_play(mlb_play_by_play(game_pk=716390, return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    return _flatten_rows(payload.get("allPlays"), return_as_pandas, where="parse_mlb_api_play_by_play: allPlays")


_RUNNERS_SCHEMA = {
    "game_pk": pl.Int64,
    "at_bat_index": pl.Int64,
    "runner_id": pl.Utf8,
    "origin_base": pl.Utf8,
    "start_base": pl.Utf8,
    "end_base": pl.Utf8,
    "out_base": pl.Utf8,
    "is_out": pl.Boolean,
    "out_number": pl.Int64,
    "event": pl.Utf8,
    "event_type": pl.Utf8,
    "movement_reason": pl.Utf8,
    "is_scoring_event": pl.Boolean,
    "rbi": pl.Boolean,
    "earned": pl.Boolean,
    "responsible_pitcher_id": pl.Utf8,
    "runner_name": pl.Utf8,
    "play_index": pl.Int64,
}

_PITCHES_SCHEMA = {
    "game_pk": pl.Int64,
    "at_bat_index": pl.Int64,
    "pitch_number": pl.Int64,
    "batter_id": pl.Utf8,
    "pitcher_id": pl.Utf8,
    "pitch_type": pl.Utf8,
    "pitch_name": pl.Utf8,
    "call_code": pl.Utf8,
    "call_description": pl.Utf8,
    "balls": pl.Int64,
    "strikes": pl.Int64,
    "outs": pl.Int64,
    "start_speed": pl.Float64,
    "end_speed": pl.Float64,
    "spin_rate": pl.Float64,
    "extension": pl.Float64,
    "px": pl.Float64,
    "pz": pl.Float64,
    "sz_top": pl.Float64,
    "sz_bot": pl.Float64,
    "launch_speed": pl.Float64,
    "launch_angle": pl.Float64,
    "total_distance": pl.Float64,
    "trajectory": pl.Utf8,
    "hardness": pl.Utf8,
    "play_index": pl.Int64,
}


def _all_plays(payload: object) -> tuple[list[dict], int | None]:
    """The play objects of a play-by-play, live feed or win-probability payload, and the game id if it has one."""
    if isinstance(payload, list):
        return _object_rows(payload), None
    body = _as_dict(payload)
    plays = _as_dict(_as_dict(body.get("liveData")).get("plays")) or body
    return _object_rows(plays.get("allPlays")), body.get("gamePk")


def _id_text(entry: object) -> str | None:
    """The ``id`` of a person object as text, so one odd id warns at the cast instead of failing the frame."""
    value = _as_dict(entry).get("id")
    return None if value is None else str(value)


def _at_bat_index(play: dict) -> int | None:
    """``about.atBatIndex``, or the play's own ``atBatIndex`` where ``about`` lacks it."""
    index = _as_dict(play.get("about")).get("atBatIndex")
    return play.get("atBatIndex") if index is None else index


def _runner_row(play: dict, runner: dict, game_pk: int | None) -> dict:
    """One runner movement of one play, in the columns of ``_RUNNERS_SCHEMA``."""
    move, details = _as_dict(runner.get("movement")), _as_dict(runner.get("details"))
    return {
        "game_pk": game_pk,
        "at_bat_index": _at_bat_index(play),
        "runner_id": _id_text(details.get("runner")),
        "origin_base": move.get("originBase"),
        "start_base": move.get("start"),
        "end_base": move.get("end"),
        "out_base": move.get("outBase"),
        "is_out": move.get("isOut"),
        "out_number": move.get("outNumber"),
        "event": details.get("event"),
        "event_type": details.get("eventType"),
        "movement_reason": details.get("movementReason"),
        "is_scoring_event": details.get("isScoringEvent"),
        "rbi": details.get("rbi"),
        "earned": details.get("earned"),
        "responsible_pitcher_id": _id_text(details.get("responsiblePitcher")),
        "runner_name": _as_dict(details.get("runner")).get("fullName"),
        "play_index": details.get("playIndex"),
    }


def _pitch_row(play: dict, event: dict, game_pk: int | None) -> dict:
    """One pitch of one play, in the columns of ``_PITCHES_SCHEMA``."""
    matchup, details, count = (_as_dict(x) for x in (play.get("matchup"), event.get("details"), event.get("count")))
    pitch, hit = _as_dict(event.get("pitchData")), _as_dict(event.get("hitData"))
    kind, call, spot = (_as_dict(x) for x in (details.get("type"), details.get("call"), pitch.get("coordinates")))
    return {
        "game_pk": game_pk,
        "at_bat_index": _at_bat_index(play),
        "pitch_number": event.get("pitchNumber"),
        "batter_id": _id_text(matchup.get("batter")),
        "pitcher_id": _id_text(matchup.get("pitcher")),
        "pitch_type": kind.get("code"),
        "pitch_name": kind.get("description"),
        "call_code": call.get("code"),
        "call_description": call.get("description"),
        "balls": count.get("balls"),
        "strikes": count.get("strikes"),
        "outs": count.get("outs"),
        "start_speed": pitch.get("startSpeed"),
        "end_speed": pitch.get("endSpeed"),
        "spin_rate": _as_dict(pitch.get("breaks")).get("spinRate"),
        "extension": pitch.get("extension"),
        "px": spot.get("pX"),
        "pz": spot.get("pZ"),
        "sz_top": pitch.get("strikeZoneTop"),
        "sz_bot": pitch.get("strikeZoneBottom"),
        "launch_speed": hit.get("launchSpeed"),
        "launch_angle": hit.get("launchAngle"),
        "total_distance": hit.get("totalDistance"),
        "trajectory": hit.get("trajectory"),
        "hardness": hit.get("hardness"),
        "play_index": event.get("index"),
    }


def _play_table(
    payload: object,
    game_pk: int | None,
    schema: dict,
    rows_of: _Callable[[dict, int | None], list[dict]],
    where: str,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame:
    """Collect ``rows_of(play, game_pk)`` over every play into a frame with ``schema``; zero rows on a bad shape."""
    try:
        plays, own_pk = _all_plays(payload)
        pk = own_pk if game_pk is None else game_pk
        df = pl.DataFrame([row for play in plays for row in rows_of(play, pk)], schema=schema)
    except (*_SHAPE_ERRORS, pl.exceptions.PolarsError) as exc:
        _warn_schema_drift(where, exc, stacklevel=4)
        df = pl.DataFrame(schema=schema)
    df = _cast_id_columns(df, where)
    return _pandas_ids(df) if return_as_pandas else df


def parse_mlb_api_runners(
    payload: object, return_as_pandas: bool = False, game_pk: int | None = None
) -> pl.DataFrame | pd.DataFrame:
    """Parse a game's runner movements into one row per runner per movement.

    Reads ``runners`` from every play of a raw play-by-play (``mlb_play_by_play(...,
    return_parsed=False)``), live feed (``mlb_pbp_live()``) or win-probability payload. A batter who
    reaches or is put out has a row too, and a runner who moves twice on one play has two. The first
    16 columns are the ones ``load_mlb_runners()`` publishes, so a live game stacks onto a season
    with ``pl.concat(..., how="diagonal")``.

    Args:
        payload: Raw JSON of one of those three endpoints.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.
        game_pk: MLB game id to stamp on the rows. The live feed carries its own; the other two
            don't, so ``game_pk`` is null for them unless you pass it.

    Returns:
        ``pl.DataFrame`` (or pandas), in play order. Zero rows with the same columns when the payload
        has no plays.

        |col_name               |type    |description                                              |
        |:----------------------|:-------|:--------------------------------------------------------|
        |game_pk                |Int64   |MLB game id.                                             |
        |at_bat_index           |Int64   |Zero-based plate appearance number in the game.          |
        |runner_id              |Int64   |MLBAM id of the runner.                                  |
        |origin_base            |String  |Base held before the pitch or play; null for the batter. |
        |start_base             |String  |Base this movement started from; null for the batter.    |
        |end_base               |String  |Base reached (`score` for home); null when put out.      |
        |out_base               |String  |Base where the runner was put out.                       |
        |is_out                 |Boolean |Whether the movement ended in an out.                    |
        |out_number             |Int64   |Which out of the half-inning it was.                     |
        |event                  |String  |Name of the event that moved the runner.                 |
        |event_type             |String  |MLB code of that event.                                  |
        |movement_reason        |String  |MLB code for why the runner moved, such as `r_adv_play`. |
        |is_scoring_event       |Boolean |Whether the runner scored.                               |
        |rbi                    |Boolean |Whether the run was batted in.                           |
        |earned                 |Boolean |Whether the run was earned.                              |
        |responsible_pitcher_id |Int64   |MLBAM id of the pitcher charged with the run.            |
        |runner_name            |String  |Full name of the runner.                                 |
        |play_index             |Int64   |Position of the event within the plate appearance.       |

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_play_by_play, parse_mlb_api_runners
            raw = mlb_play_by_play(745282, return_parsed=False)
            runners = parse_mlb_api_runners(raw, game_pk=745282)
            print(runners.filter(runners["is_scoring_event"]))
    """

    def rows_of(play: dict, pk: int | None) -> list[dict]:
        return [_runner_row(play, r, pk) for r in _object_rows(play.get("runners"))]

    return _play_table(
        payload, game_pk, _RUNNERS_SCHEMA, rows_of, "parse_mlb_api_runners: allPlays[].runners[]", return_as_pandas
    )


def parse_mlb_api_pitches(
    payload: object, return_as_pandas: bool = False, game_pk: int | None = None
) -> pl.DataFrame | pd.DataFrame:
    """Parse a game's pitches into one row per pitch.

    Reads ``playEvents`` from every play of a raw play-by-play (``mlb_play_by_play(...,
    return_parsed=False)``), live feed (``mlb_pbp_live()``) or win-probability payload, and keeps the
    pitches (mound visits, substitutions, pickoffs and automatic calls are left out). The first 25
    columns are the ones ``load_mlb_pitches()`` publishes, so a live game stacks onto a season with
    ``pl.concat(..., how="diagonal")``.

    Args:
        payload: Raw JSON of one of those three endpoints.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.
        game_pk: MLB game id to stamp on the rows. The live feed carries its own; the other two
            don't, so ``game_pk`` is null for them unless you pass it.

    Returns:
        ``pl.DataFrame`` (or pandas), in the order thrown. Zero rows with the same columns when the
        payload has no plays.

        |col_name         |type    |description                                                      |
        |:----------------|:-------|:----------------------------------------------------------------|
        |game_pk          |Int64   |MLB game id.                                                     |
        |at_bat_index     |Int64   |Zero-based plate appearance number in the game.                  |
        |pitch_number     |Int64   |Pitch number within the plate appearance.                        |
        |batter_id        |Int64   |MLBAM id of the batter the plate appearance is credited to.      |
        |pitcher_id       |Int64   |MLBAM id of the pitcher the plate appearance is credited to.     |
        |pitch_type       |String  |Pitch type code, such as `FF`.                                   |
        |pitch_name       |String  |Pitch type name.                                                 |
        |call_code        |String  |Code of the call.                                                |
        |call_description |String  |The call in words.                                               |
        |balls            |Int64   |Balls after the pitch.                                           |
        |strikes          |Int64   |Strikes after the pitch.                                         |
        |outs             |Int64   |Outs when the pitch was thrown.                                  |
        |start_speed      |Float64 |Speed out of the hand, mph.                                      |
        |end_speed        |Float64 |Speed at the plate, mph.                                         |
        |spin_rate        |Float64 |Spin rate, rpm.                                                  |
        |extension        |Float64 |Release extension, feet.                                         |
        |px               |Float64 |Horizontal place at the plate, feet from the middle.             |
        |pz               |Float64 |Height at the plate, feet.                                       |
        |sz_top           |Float64 |Top of the batter's strike zone, feet.                           |
        |sz_bot           |Float64 |Bottom of the batter's strike zone, feet.                        |
        |launch_speed     |Float64 |Exit velocity of a batted ball, mph.                             |
        |launch_angle     |Float64 |Launch angle of a batted ball, degrees.                          |
        |total_distance   |Float64 |Distance of a batted ball, feet.                                 |
        |trajectory       |String  |Batted-ball type, such as `ground_ball`.                         |
        |hardness         |String  |How hard the ball was hit, as scored.                            |
        |play_index       |Int64   |Position of the pitch among the events of the plate appearance.  |

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_pbp_live, parse_mlb_api_pitches
            pitches = parse_mlb_api_pitches(mlb_pbp_live(745282))
            print(pitches.group_by("pitch_name").len())
    """

    def rows_of(play: dict, pk: int | None) -> list[dict]:
        return [_pitch_row(play, e, pk) for e in _object_rows(play.get("playEvents")) if e.get("isPitch")]

    return _play_table(
        payload, game_pk, _PITCHES_SCHEMA, rows_of, "parse_mlb_api_pitches: allPlays[].playEvents[]", return_as_pandas
    )


def parse_mlb_api_win_probability(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_win_probability()`` into one row per play.

    Unlike most Stats API endpoints, ``winProbability`` returns a *bare
    top-level JSON array* of play objects carrying win-probability series
    fields (``homeTeamWinProbability``, ``awayTeamWinProbability``,
    ``homeTeamWinProbabilityAdded``, ``contextMetrics``). Flattened directly.

    Args:
        payload: Raw JSON list from :func:`mlb_win_probability`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per play in win-prob order.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_win_probability
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_win_probability

            df = parse_mlb_api_win_probability(mlb_win_probability(game_pk=716390, return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, list):
        return _empty_frame(return_as_pandas)
    return _flatten_rows(payload, return_as_pandas, where="parse_mlb_api_win_probability: payload")


# ---------------------------------------------------------------------------
# Game-level endpoints (boxscore / linescore / play-by-play / win-probability)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Single-object / scalar-list endpoints
# ---------------------------------------------------------------------------


def parse_mlb_api_draft_latest(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_draft_latest()`` into a single-row frame.

    The latest-pick endpoint returns ``{pick: {...}, number, nextUp}`` -- a
    single object rather than a list -- so it is flattened as one row (with the
    ``copyright`` boilerplate dropped). The nested ``pick`` sub-dict is unrolled
    into ``pick_*`` columns.

    Args:
        payload: What ``mlb_draft_latest()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_draft_latest
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_draft_latest

            df = parse_mlb_api_draft_latest(mlb_draft_latest(year=2023, return_parsed=False))
            print(df.shape)
    """
    payload = _as_dict(payload)
    if not payload:
        return _empty_frame(return_as_pandas)
    row = {k: v for k, v in payload.items() if k != "copyright"}
    return _flatten_rows([row], return_as_pandas, where="parse_mlb_api_draft_latest: row")


def parse_mlb_api_draft(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_draft()`` into one row per pick, in the order made.

    The draft is ``{drafts: {draftYear, rounds: [{round, picks: [...]}]}}``. Each pick carries its own round
    (``pick_round``), so the rounds are only unrolled.

    Args:
        payload: Raw JSON dict from :func:`mlb_draft`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per pick; zero rows when the payload has none.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_draft
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_draft

            df = parse_mlb_api_draft(mlb_draft(year=2024, return_parsed=False))
            print(df.shape)
    """
    where = "parse_mlb_api_draft: drafts.rounds[].picks[]"
    try:
        rounds = _object_rows(_as_dict(_as_dict(payload).get("drafts")).get("rounds"))
        picks = [pick for each in rounds for pick in _object_rows(each.get("picks"))]
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift(where, exc, stacklevel=3)
        picks = []
    return _flatten_rows(picks, return_as_pandas, where=where)


def parse_mlb_api_game_content(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_game_content()`` into one row per broadcast of the game.

    Reads ``media.epg``, the guide to the game's television, radio and streaming feeds. ``epg_title`` is the group a
    broadcast is listed under. The articles, highlights and notes of the same answer are in the raw JSON
    (``return_parsed=False``).

    Args:
        payload: Raw JSON dict from :func:`mlb_game_content`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per broadcast; zero rows when none is listed.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_game_content
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_game_content

            df = parse_mlb_api_game_content(mlb_game_content(game_pk=716390, return_parsed=False))
            print(df.shape)
    """
    where = "parse_mlb_api_game_content: media.epg[].items[]"
    try:
        groups = _object_rows(_as_dict(_as_dict(payload).get("media")).get("epg"))
        rows = [
            {"epg_title": group.get("title"), **item} for group in groups for item in _object_rows(group.get("items"))
        ]
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift(where, exc, stacklevel=3)
        rows = []
    return _flatten_rows(rows, return_as_pandas, where=where)


def parse_mlb_api_game_context_metrics(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_game_context_metrics()`` into one row: the game, and each team's chance to win it now.

    A sacrifice-fly probability is a column only while MLB gives one (a runner on third, fewer than two outs).

    Args:
        payload: Raw JSON dict from :func:`mlb_game_context_metrics`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row; zero rows for an empty payload.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_game_context_metrics
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_game_context_metrics

            df = parse_mlb_api_game_context_metrics(mlb_game_context_metrics(game_pk=716390, return_parsed=False))
            print(df.shape)
    """
    body = _as_dict(payload)
    chances = {k: v for k, v in body.items() if k not in ("copyright", "game") and v != {}}
    row = {**_as_dict(body.get("game")), **chances}
    return _flatten_rows([row], return_as_pandas, where="parse_mlb_api_game_context_metrics: payload")


def parse_mlb_api_meta(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_meta()`` into one row per entry of the list asked for (game types, pitch codes, positions ...).

    The endpoint answers with a bare JSON list, whose fields depend on the list.

    Args:
        payload: Raw JSON list from :func:`mlb_meta`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per entry.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_meta
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_meta

            df = parse_mlb_api_meta(mlb_meta(meta_type="leagueLeaderTypes", return_parsed=False))
            print(df.shape)
    """
    return _flatten_rows(payload, return_as_pandas, where="parse_mlb_api_meta: payload[]")


def parse_mlb_api_timecodes(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a bare list of GUMBO/color timecodes into a one-column frame.

    The ``feed/live/timestamps`` and ``feed/color/timestamps`` endpoints return
    a bare JSON array of timecode strings (e.g. ``"20230929_215457"``). This
    parser shapes that into a single ``timecode`` column, one row per timestamp.

    Args:
        payload: What ``mlb_game_timestamps()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_game_timestamps
            from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_timecodes

            df = parse_mlb_api_timecodes(mlb_game_timestamps(game_pk=716390, return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, list):
        return _empty_frame(return_as_pandas)
    payload = [t for t in payload if t not in (None, {})]  # an empty entry carries no timecode
    codes = [t for t in payload if isinstance(t, str)]
    if len(codes) < len(payload):
        bad = next(t for t in payload if not isinstance(t, str))
        _warn_schema_drift("parse_mlb_api_timecodes: payload[]", TypeError(f"a timecode is {type(bad).__name__}"))
        return _empty_frame(return_as_pandas)
    return _flatten_rows([{"timecode": t} for t in codes], return_as_pandas, where="parse_mlb_api_timecodes: timecode")


# ---------------------------------------------------------------------------
# Endpoint → parser registry
# ---------------------------------------------------------------------------


# Maps an mlb_* wrapper name to its parser. Endpoints not in the
# registry can be parsed via :func:`parse_mlb_api_list` (generic
# list flattener) or via :func:`pd.json_normalize` directly.
MLB_API_ENDPOINT_PARSERS = {
    # Dedicated parsers (extra unrolling logic):
    "mlb_schedule": parse_mlb_api_schedule,
    "mlb_schedule_postseason": parse_mlb_api_schedule,
    "mlb_teams": parse_mlb_api_teams,
    "mlb_team_roster": parse_mlb_api_team_roster,
    "mlb_standings": parse_mlb_api_standings,
    "mlb_person_stats": parse_mlb_api_person_stats,
    "mlb_team_stats": parse_mlb_api_person_stats,
    "mlb_boxscore": parse_mlb_api_boxscore,
    "mlb_game_officials": parse_mlb_api_officials,
    "mlb_linescore": parse_mlb_api_linescore,
    "mlb_play_by_play": parse_mlb_api_play_by_play,
    "mlb_win_probability": parse_mlb_api_win_probability,
    # Generic list-shape endpoints:
    "mlb_people": parse_mlb_api_list,
    "mlb_sport_players": parse_mlb_api_list,
    "mlb_sports": parse_mlb_api_list,
    "mlb_leagues": parse_mlb_api_list,
    "mlb_divisions": parse_mlb_api_list,
    "mlb_seasons": parse_mlb_api_list,
    "mlb_venues": parse_mlb_api_list,
    "mlb_awards": parse_mlb_api_list,
    "mlb_award_recipients": parse_mlb_api_list,
    "mlb_umpires": parse_mlb_api_list,
    "mlb_team_leaders": parse_mlb_api_list,
    "mlb_team_alumni": parse_mlb_api_list,
    "mlb_team_affiliates": parse_mlb_api_list,
    "mlb_stats": parse_mlb_api_list,
    "mlb_stats_leaders": parse_mlb_api_list,
    "mlb_stats_streaks": parse_mlb_api_list,
    "mlb_draft": parse_mlb_api_draft,
    "mlb_game_content": parse_mlb_api_game_content,
    "mlb_game_context_metrics": parse_mlb_api_game_context_metrics,
    "mlb_meta": parse_mlb_api_meta,
    "mlb_pbp": parse_mlb_api_pbp,
    "mlb_pbp_live": parse_mlb_api_pbp,
    "mlb_draft_prospects": parse_mlb_api_list,
    "mlb_attendance": parse_mlb_api_list,
    # Broader Stats API surface (dedicated shapes):
    "mlb_draft_latest": parse_mlb_api_draft_latest,
    "mlb_game_timestamps": parse_mlb_api_timecodes,
    "mlb_game_color_timestamps": parse_mlb_api_timecodes,
    "mlb_game_changes": parse_mlb_api_schedule,
    "mlb_schedule_tied": parse_mlb_api_schedule,
    "mlb_schedule_postseason_tunein": parse_mlb_api_schedule,
}


def parser_for_mlb_api(fn_name: str) -> _Callable[..., pl.DataFrame | pd.DataFrame]:
    """Return the registered parser for an ``mlb_*`` wrapper name.

    Falls back to :func:`parse_mlb_api_list` (the generic list flattener)
    when no specific parser is registered, so the caller always gets a
    DataFrame-returning function rather than ``None``.

    Args:
        fn_name: The ``__name__`` of any ``mlb_*`` wrapper.

    Returns:
        Parser callable. Never ``None``.
    """
    return MLB_API_ENDPOINT_PARSERS.get(fn_name, parse_mlb_api_list)
