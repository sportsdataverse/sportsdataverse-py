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
* :func:`parse_mlb_api_list`         → generic fallback for any
                                       ``{copyright, <key>: [...]}`` payload
                                       (venues, sports, leagues, divisions,
                                       seasons, awards, umpires, etc.)
"""

from __future__ import annotations

from collections.abc import Callable as _Callable
from typing import Dict, Optional, Union

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _cast_id_columns, _pandas_ids
from sportsdataverse._parser_common import _FROM_PANDAS_ERRORS, _as_dict, _empty_frame, _json_normalize, _snake_columns
from sportsdataverse.errors import _SHAPE_ERRORS, _first_row, _object_rows, _warn_schema_drift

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

    Stringifies any list-valued cells so polars can ingest the frame.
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
            df[col] = df[col].apply(lambda v: str(v) if isinstance(v, list) else v)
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


def parse_mlb_api_list(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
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


def parse_mlb_api_schedule(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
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
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    dates = payload.get("dates") or []
    if not isinstance(dates, list) or not dates:
        return _empty_frame(return_as_pandas)
    rows = []
    for date_entry in dates:
        date_str = (date_entry or {}).get("date")
        for game in date_entry.get("games") or []:
            row = {"schedule_date": date_str}
            for k, v in (game or {}).items():
                row[k] = v
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_mlb_api_schedule: rows")


# ---------------------------------------------------------------------------
# Teams + team roster
# ---------------------------------------------------------------------------


def parse_mlb_api_teams(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_teams()`` into one row per team."""
    return _flatten_rows(_as_dict(payload).get("teams"), return_as_pandas, where="parse_mlb_api_teams: teams")


def parse_mlb_api_team_roster(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_team_roster()`` into one row per player.

    Input: ``{roster: [{person, jerseyNumber, position, status}, ...],
    teamId, rosterType, ...}``. The ``person`` / ``position`` / ``status``
    sub-dicts are flattened (``person_id``, ``position_abbreviation``,
    ``status_code``).
    """
    return _flatten_rows(_as_dict(payload).get("roster"), return_as_pandas, where="parse_mlb_api_team_roster: roster")


# ---------------------------------------------------------------------------
# Standings
# ---------------------------------------------------------------------------


def parse_mlb_api_standings(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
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
            for k, v in (team_row or {}).items():
                row[k] = v
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_mlb_api_standings: rows")


# ---------------------------------------------------------------------------
# Person stats (splits) — also matches mlb_team_stats
# ---------------------------------------------------------------------------


def parse_mlb_api_person_stats(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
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
            for k, v in (split or {}).items():
                row[k] = v
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_mlb_api_person_stats: rows")


_OFFICIALS_SCHEMA = {
    "game_pk": pl.Int64,
    "official_id": pl.Utf8,
    "official_name": pl.Utf8,
    "official_position": pl.Utf8,
}


def parse_mlb_api_boxscore(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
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
            for k, v in (player or {}).items():
                row[k] = v
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_mlb_api_boxscore: rows")


def parse_mlb_api_officials(
    payload: Dict, return_as_pandas: bool = False, game_pk: Optional[int] = None
) -> Union[pl.DataFrame, pd.DataFrame]:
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


def parse_mlb_api_linescore(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_linescore()`` into one row per inning.

    Input: ``{innings: [{num, ordinalNum, home: {runs, hits, errors,
    leftOnBase}, away: {...}}, ...]}``. Each inning row is flattened so the
    home/away sub-dicts become ``home_runs`` / ``away_hits`` columns.

    Args:
        payload: Raw JSON dict from :func:`mlb_linescore`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per inning.
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    return _flatten_rows(payload.get("innings"), return_as_pandas, where="parse_mlb_api_linescore: innings")


def parse_mlb_api_play_by_play(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_play_by_play()`` into one row per play.

    Input: ``{allPlays: [{result, about, count, matchup, ...}, ...]}``. Each
    ``allPlays[]`` entry is flattened: nested ``result.*`` / ``about.*`` /
    ``count.*`` / ``matchup.*`` dicts become columns, list fields are stringified.

    Args:
        payload: Raw JSON dict from :func:`mlb_play_by_play`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per play (at-bat).
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    return _flatten_rows(payload.get("allPlays"), return_as_pandas, where="parse_mlb_api_play_by_play: allPlays")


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


def parse_mlb_api_draft_latest(payload: Dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``mlb_draft_latest()`` into a single-row frame.

    The latest-pick endpoint returns ``{pick: {...}, number, nextUp}`` -- a
    single object rather than a list -- so it is flattened as one row (with the
    ``copyright`` boilerplate dropped). The nested ``pick`` sub-dict is unrolled
    into ``pick_*`` columns.
    """
    payload = _as_dict(payload)
    if not payload:
        return _empty_frame(return_as_pandas)
    row = {k: v for k, v in payload.items() if k != "copyright"}
    return _flatten_rows([row], return_as_pandas, where="parse_mlb_api_draft_latest: row")


def parse_mlb_api_timecodes(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a bare list of GUMBO/color timecodes into a one-column frame.

    The ``feed/live/timestamps`` and ``feed/color/timestamps`` endpoints return
    a bare JSON array of timecode strings (e.g. ``"20230929_215457"``). This
    parser shapes that into a single ``timecode`` column, one row per timestamp.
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
    "mlb_draft": parse_mlb_api_list,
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
