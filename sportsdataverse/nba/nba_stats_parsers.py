"""Parsers for the stats.nba.com / stats.wnba.com resultSets envelope.

One generic parser handles every endpoint. Most responses use the uniform
``{resultSets: [{name, headers, rowSet}]}`` envelope (a few use singular ``resultSet``);
the parser also normalizes the family's two non-uniform shapes — the shot-location
endpoints' single-dict ``resultSets`` with 2-level grouped headers (flattened to
composite columns like ``less_than_5_ft_fgm``), ``scoreboardv3``'s ``scoreboard.games``
feed (one row per game), and ``scheduleleaguev2``'s ``leagueSchedule.gameDates[].games[]``
feed (also one row per game), ``playbyplayv3``'s ``game.actions`` feed (one row per action), and the video endpoints'
(``videodetailsasset``/``videoevents``/``videoeventsasset``) dict envelope
``{Meta: {videoUrls: [...]}, playlist: [...]}`` (returned as a
``{"videoUrls": ..., "playlist": ...}`` dict of frames), and the nba.com "Inside the Game" endpoints' flat row list
(``shots`` / ``leaders`` / ``teamZoneDefense`` / ``handleScores`` / ``dunks``, one result set named after the key:
``Shots``, ``Leaders``, ``TeamZoneDefense``, ``HandleScores``, ``Dunks``). Honors the universal parser contract: polars by default, pandas
via flag, empty/malformed returns a zero-row frame, columns snake_cased via dl_utils.underscore. A result set
polars cannot build a frame from (an upstream schema change) is a zero-row frame too, and warns
:class:`~sportsdataverse.errors.SchemaDriftWarning` naming it, so drift never reads as "no data".
"""

from __future__ import annotations

import json
import warnings
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import SchemaDriftWarning, _warn_schema_drift

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "parse_nba_stats_commonallplayers",
    "parse_nba_stats_leaguedashplayerstats",
    "parse_nba_stats_playercareerstats",
    "parse_nba_stats_result_sets",
]


def _result_sets(raw: dict) -> list:
    """Extract the list of result-set dicts from a stats.nba.com response envelope.

    Handles both the plural ``resultSets`` and the singular ``resultSet`` variants.

    Args:
        raw: The raw JSON response dictionary from stats.nba.com.

    Returns:
        A list of result-set dicts, each containing ``name``, ``headers``, and ``rowSet``.
        Empty for a body that is not an object (``None``, ``""``, a list).
    """
    if not isinstance(raw, dict):
        return []
    plural = raw.get("resultSets")
    if isinstance(plural, list):
        return plural
    if isinstance(plural, dict):
        rs_dict = plural
        if "Meta" in rs_dict or "playlist" in rs_dict:
            # video family (videodetailsasset/videoevents/videoeventsasset) ships
            # a dict envelope {Meta: {videoUrls: [...]}, playlist: [...]} instead
            # of the tabular [{name, headers, rowSet}] list
            return _video_result_sets(rs_dict)
        # shot-location family ships a single result set as a dict (with 2-level headers)
        return [rs_dict]
    rs = raw.get("resultSet")
    if isinstance(rs, (dict, list)):
        return [rs] if isinstance(rs, dict) else rs
    return _unwrapped_result_sets(raw)


def _unwrapped_result_sets(raw: dict) -> list:
    """Recognize payloads without an explicit result set, in provider precedence order."""
    sb = raw.get("scoreboard")
    if isinstance(sb, dict) and isinstance(sb.get("games"), list):
        # scoreboardv3 has no resultSets envelope — synthesize one from scoreboard.games
        return [_scoreboard_result_set(sb)]
    ls = raw.get("leagueSchedule")
    if isinstance(ls, dict) and isinstance(ls.get("gameDates"), list):
        # scheduleleaguev2 has no resultSets envelope either — see below
        return [_league_schedule_result_set(ls)]
    game = raw.get("game")
    if isinstance(game, dict) and isinstance(game.get("actions"), list):
        # playbyplayv3 is {meta, game: {gameId, videoAvailable, actions: [...]}}: one row per action
        return [_play_by_play_v3_result_set(game)]
    for key, val in raw.items():
        # the stats *v3 boxscore family (boxScoreTraditional/Advanced/Misc/
        # Scoring/Usage/PlayerTrack/Matchups/Summary) has no resultSets
        # envelope: the payload nests under a single boxScore* key
        if key.startswith("boxScore") and isinstance(val, dict):
            return _boxscore_v3_result_sets(val)
    return _leader_result_sets(raw)


def _leader_result_sets(raw: dict) -> list:
    """Accept a single known row list and warn when competing lists make it ambiguous."""
    lists = [k for k, v in raw.items() if isinstance(v, list)]
    if len(lists) == 1 and lists[0] in _ROW_LIST_SETS:
        # the Inside the Game family is {params (or leagueId/seasonYear/...), <key>: [{row}, ...]}; requiring
        # the key to be the payload's only list keeps a multi-list body (an ESPN summary's ``leaders``) out
        records = raw[lists[0]]
        carried = any(  # decided once per payload: a mix of injected and own keys would collide as type_grouping
            isinstance(r, dict) and any(str(k).replace("_", "").lower() == "typegrouping" for k in r) for r in records
        )
        if isinstance(raw.get("typeGrouping"), str) and not carried:  # zonedefenseteamleaders echoes its ``type``
            records = [{**r, "TYPE_GROUPING": raw["typeGrouping"]} if isinstance(r, dict) else r for r in records]
        return [_row_list_result_set(_ROW_LIST_SETS[lists[0]], records)]
    if lists == ["teams"] and "seasonYear" in raw:
        return [_cup_standings_result_set(raw)]
    known = [k for k in lists if k in _ROW_LIST_SETS]
    if known:
        # a row key next to other lists: a reshaped Inside the Game body (or not one at all), so read nothing but say so
        _warn_schema_drift(
            f"parse_nba_stats_result_sets: {known[0]}", ValueError(f"row list beside other lists {sorted(lists)}")
        )
    return []


# Top-level row-list key -> result-set name (the key, capitalized, like the v3 boxscore list sections). One name
# per key, not per endpoint: gravityleaders and leverageleaders both answer under ``leaders``.
_ROW_LIST_SETS = {
    "shots": "Shots",  # shotqualityleaders
    "leaders": "Leaders",  # gravityleaders, leverageleaders
    "teamZoneDefense": "TeamZoneDefense",  # zonedefenseteamleaders
    "handleScores": "HandleScores",  # handlescore
    "dunks": "Dunks",  # dunkscoreleaders
}
# Run-together id/name keys (gravity, leverage and shot quality send ``PLAYERID``, ``TEAMID``...), split so the
# family joins on the same ``player_id`` / ``team_id`` as the rest of nba_stats. Row lists only: teamdetails keeps
# its ``playerid``.
_ROW_LIST_ID_KEYS = {
    "PLAYERID": "PLAYER_ID",
    "PLAYERNAME": "PLAYER_NAME",
    "FIRSTNAME": "FIRST_NAME",
    "LASTNAME": "LAST_NAME",
    "JERSEYNUM": "JERSEY_NUM",
    "TEAMID": "TEAM_ID",
    "TEAMABBREVIATION": "TEAM_ABBREVIATION",
    "TEAMNAME": "TEAM_NAME",
    "TEAMCITY": "TEAM_CITY",
}


def _row_list_result_set(name: str, records: list) -> dict:
    """Synthesize a result set from a flat list of row dicts.

    Headers are the union of the rows' keys in first-seen order; a row missing a key gets null.
    Nested values (handlescore's ``VIDEO_DATA``) are JSON-stringified, as in ``playbyplayv3``.

    Args:
        name: The result-set name (``_ROW_LIST_SETS``).
        records: The list under the payload's row key; items that are not dicts are skipped with a
            ``SchemaDriftWarning``.

    Returns:
        A result-set dict (``name``/``headers``/``rowSet``).
    """
    rows = [
        {k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in r.items()}
        for r in records
        if isinstance(r, dict)
    ]
    if len(rows) < len(records):
        warnings.warn(
            f"parse_nba_stats_result_sets: {name}: {len(records) - len(rows)} non-object rows skipped",
            SchemaDriftWarning,
            stacklevel=4,
        )
    headers = list(dict.fromkeys(k for r in rows for k in r))
    return {
        "name": name,
        # never rename onto a key the rows already carry (a duplicate column would empty the frame)
        "headers": [_ROW_LIST_ID_KEYS[h] if _ROW_LIST_ID_KEYS.get(h, h) not in headers else h for h in headers],
        "rowSet": [[r.get(h) for h in headers] for r in rows],
    }


def _cup_standings_result_set(raw: dict) -> dict:
    """``iststandings`` (the NBA Cup): one row per team, its group games spread over numbered columns.

    The body is ``{leagueId, seasonYear, ..., teams: [{..., games: [{gameId, gameNumber, ...}, ...]}, ...]}``.
    The set name and the ``gameId1`` ... ``outcome4`` columns are ``nba_api``'s ``ISTStandings``.

    Args:
        raw: The response body.

    Returns:
        A result-set dict (``name``/``headers``/``rowSet``), one row per team object.
    """
    rows = []
    for team in raw["teams"]:
        if not isinstance(team, dict):
            continue
        row = {"leagueId": raw.get("leagueId"), "seasonYear": raw["seasonYear"]}
        row |= {k: v for k, v in team.items() if k != "games"}
        games = team.get("games")
        for position, game in enumerate(games if isinstance(games, list) else [], start=1):
            if not isinstance(game, dict):
                continue
            number = game.get("gameNumber") or position
            row |= {f"{k}{number}": v for k, v in game.items() if k != "gameNumber"}
        rows.append(row)
    return _row_list_result_set("Standings", rows)


def _play_by_play_v3_result_set(game: dict) -> dict:
    """Synthesize a ``PlayByPlay`` result set from a ``playbyplayv3`` ``game`` block.

    Each action becomes a row, led by the game's scalar fields (``gameId``); an action's own
    field of the same name (``videoAvailable``) wins. Nested values are JSON-stringified. The assister, blocker and
    stealer of :func:`~sportsdataverse.nba.nba_pbp_roles.play_roles` follow the feed's own fields; a field the
    feed sends under one of those names is kept as sent.

    Args:
        game: The dict under the payload's ``game`` key.

    Returns:
        A result-set dict (``name``/``headers``/``rowSet``, and the role columns' ``dtypes``).
    """
    from sportsdataverse.nba.nba_pbp_roles import ROLE_COLUMNS, play_roles

    meta = {k: v for k, v in game.items() if not isinstance(v, (dict, list))}
    actions = [a for a in game["actions"] if isinstance(a, dict)]
    rows = [
        {**meta, **{k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in a.items()}} for a in actions
    ]
    headers = list(dict.fromkeys([*meta, *(k for r in rows for k in r)]))
    roles = [c for c in ROLE_COLUMNS if c not in headers] if headers else []
    cells = play_roles(actions).select(roles).rows() if roles else [()] * len(rows)
    return {
        "name": "PlayByPlay",
        "headers": [*headers, *roles],
        "rowSet": [[*(r.get(h) for h in headers), *role] for r, role in zip(rows, cells, strict=True)],
        # a game without a block, or without a play yet, still has the columns and their types
        "dtypes": {underscore(c): ROLE_COLUMNS[c] for c in roles},
    }


def _boxscore_v3_result_sets(box: dict) -> list:
    """Synthesize result-set dicts from a stats ``*v3`` boxscore payload.

    The v3 boxscore family nests per-player ``statistics`` under
    ``homeTeam``/``awayTeam`` instead of shipping ``resultSets``. Emits
    ``PlayerStats`` + ``TeamStats`` sets (mirroring the v2 names); a payload
    without team blocks (``boxscoresummaryv3``) becomes a single-row
    ``BoxScoreSummary`` set with nested structures stringified.

    Args:
        box: The dict under the payload's ``boxScore*`` key.

    Returns:
        A list of result-set dicts (``name``/``headers``/``rowSet``).
    """
    game_meta = {k: v for k, v in box.items() if not isinstance(v, (dict, list))}
    teams = [box[side] for side in ("homeTeam", "awayTeam") if isinstance(box.get(side), dict)]

    def _set(name: str, rows: list) -> dict:
        headers = list(dict.fromkeys(k for r in rows for k in r))
        return {"name": name, "headers": headers, "rowSet": [[r.get(h) for h in headers] for r in rows]}

    if not teams:
        row = {k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in box.items()}
        return [_set("BoxScoreSummary", [row])]

    player_rows: list = []
    team_rows: list = []
    for team in teams:
        ident = dict(game_meta)
        ident.update({k: v for k, v in team.items() if not isinstance(v, (dict, list))})
        tstats = team.get("statistics") or {}
        team_rows.append({**ident, **{k: v for k, v in tstats.items() if not isinstance(v, (dict, list))}})
        for player in team.get("players") or []:
            row = dict(ident)
            for k, v in player.items():
                if k == "statistics" and isinstance(v, dict):
                    row.update({sk: sv for sk, sv in v.items() if not isinstance(sv, (dict, list))})
                elif isinstance(v, (dict, list)):
                    row[k] = json.dumps(v)
                else:
                    row[k] = v
            player_rows.append(row)
    sets = [_set("PlayerStats", player_rows), _set("TeamStats", team_rows)]
    # summary-style payloads also carry top-level list-of-dict sections
    # (officials, line scores, last meetings, ...) -- emit each as its own set
    for k, v in box.items():
        if isinstance(v, list) and v and isinstance(v[0], dict):
            rows = [
                {rk: (json.dumps(rv) if isinstance(rv, (dict, list)) else rv) for rk, rv in rec.items()} for rec in v
            ]
            sets.append(_set(k[:1].upper() + k[1:], rows))
    return sets


def _video_result_sets(rs: dict) -> list:
    """Synthesize result-set dicts from the video-envelope ``resultSets``.

    The video endpoints (``videodetailsasset``/``videoevents``/``videoeventsasset``)
    ship ``resultSets`` as ``{"Meta": {"videoUrls": [...]}, "playlist": [...]}`` —
    two lists of dicts, not the tabular ``[{name, headers, rowSet}]`` list. Emits
    a ``videoUrls`` set (clip URLs/durations/thumbnails) and a ``playlist`` set
    (per-event game/description metadata) so the generic parser renders both.

    Args:
        rs: The dict under the payload's ``resultSets`` key.

    Returns:
        A 2-element list of result-set dicts (``name``/``headers``/``rowSet``).
    """

    def _set(name: str, rows: list) -> dict:
        rows = [r for r in rows if isinstance(r, dict)]
        headers = list(dict.fromkeys(k for r in rows for k in r))
        return {"name": name, "headers": headers, "rowSet": [[r.get(h) for h in headers] for r in rows]}

    meta = rs.get("Meta")
    video_urls = meta.get("videoUrls") if isinstance(meta, dict) else None
    playlist = rs.get("playlist")
    return [
        _set("videoUrls", video_urls if isinstance(video_urls, list) else []),
        _set("playlist", playlist if isinstance(playlist, list) else []),
    ]


def _flatten_headers(headers: list) -> list:
    """Flatten stats.nba.com 2-level shot-location headers into composite column names.

    The shot-location endpoints (``leaguedash{player,team}shotlocations``) return
    ``headers`` as ``[group_header, flat_header]`` rather than a flat list of strings:
    ``group_header`` carries the distance-range group names plus ``columnsToSkip``
    (leading identity columns) and ``columnSpan`` (columns per group). Identity columns
    keep their name; each grouped column becomes ``"<group> <stat>"``. A plain flat
    header list is returned unchanged.

    Args:
        headers: Either a flat ``list[str]`` or the 2-element nested-header form.

    Returns:
        A flat ``list[str]`` of column names.
    """
    if not headers or not isinstance(headers[0], dict):
        return list(headers)
    group, flat_hdr = headers[0], headers[1]
    flat = list(flat_hdr.get("columnNames") or [])
    skip = group.get("columnsToSkip", 0)
    span = group.get("columnSpan", 1)
    out = list(flat[:skip])
    idx = skip
    for grp in group.get("columnNames") or []:
        # join with underscores so the later ``underscore()`` pass (which keeps spaces)
        # yields the same snake name the catalog schema uses (e.g. less_than_5_ft_fgm)
        prefix = str(grp).replace(".", "").strip().replace(" ", "_")
        for _ in range(span):
            if idx < len(flat):
                out.append(f"{prefix}_{flat[idx]}")
                idx += 1
    out.extend(flat[idx:])
    return out


def _flatten_game(record: dict, prefix: str = "") -> dict:
    """Flatten a nested scoreboardv3 game object (home/away team dicts inlined with a
    prefix; list-valued keys like gameLeaders/broadcasters dropped). Keys are lowered so
    the subsequent ``underscore`` pass is idempotent and matches the catalog schema."""
    out: dict = {}
    for key, value in record.items():
        name = f"{prefix}{key}" if prefix else key
        if isinstance(value, dict):
            out.update(_flatten_game(value, f"{name}_"))
        elif isinstance(value, list):
            continue
        else:
            out[name.lower()] = value
    return out


def _scoreboard_result_set(sb: dict) -> dict:
    """Build a ``{name, headers, rowSet}`` result-set (one row per game) from the v3
    ``scoreboard.games`` feed so the generic parser can render it as a tidy frame."""
    base = {k: v for k, v in sb.items() if k != "games" and not isinstance(v, (dict, list))}
    rows = [
        _flatten_game({**base, **{k: v for k, v in g.items() if not isinstance(v, list)}})
        for g in sb.get("games", [])
        if isinstance(g, dict)
    ]
    headers = sorted({k for r in rows for k in r})
    return {"name": "GameHeader", "headers": headers, "rowSet": [[r.get(h) for h in headers] for r in rows]}


_SEASON_TYPE_BY_ID = {
    "1": "Pre-Season",
    "2": "Regular Season",
    "3": "All-Star",
    "4": "Playoffs",
    "5": "Play-In Game",
    "6": "NBA Cup",  # Emirates NBA Cup Championship (2023-24+); not a regular-season game
    "9": "International",  # Team USA summer 2004-06: Athens Olympics, 2006 FIBA Worlds + warm-ups
}


def _nested_name(outer: str, inner: str) -> str:
    """Snake-case a nested key pair, collapsing the ``team_team`` stutter.

    ``homeTeam.teamId`` -> ``home_team_id`` (not ``home_team_team_id``), matching
    ``hoopR::nba_schedule()`` / ``wehoop::wnba_schedule()``, which do the same via
    ``janitor::clean_names()`` + ``gsub("team_team", "team", ...)``.
    """
    return f"{underscore(outer)}_{underscore(inner)}".replace("team_team", "team")


def _league_schedule_result_set(ls: dict) -> dict:
    """Build a ``{name, headers, rowSet}`` result-set from the ``leagueSchedule`` feed.

    ``scheduleleaguev2`` (and the CDN mirror the R packages now read,
    ``cdn.{nba,wnba}.com/static/json/staticData/scheduleLeagueV2.json``) ships
    ``{leagueSchedule: {seasonYear, leagueId, gameDates: [{gameDate, games: [...]}]}}``
    — no ``resultSets`` envelope at all. This unrolls it to one row per game so the
    generic parser can render it, reproducing the R accessors' column contract:
    ``homeTeam``/``awayTeam`` inlined as ``home_team_*``/``away_team_*``, the
    list-valued ``broadcasters``/``pointsLeaders`` dropped, and ``season_type_id`` /
    ``season_type_description`` derived from the 3rd character of ``game_id``.
    """
    season, league_id = ls.get("seasonYear"), ls.get("leagueId")
    rows: list = []
    for game_date in ls.get("gameDates") or []:
        if not isinstance(game_date, dict):
            continue
        day = {underscore(k): v for k, v in game_date.items() if k != "games" and not isinstance(v, (dict, list))}
        for game in game_date.get("games") or []:
            if not isinstance(game, dict):
                continue
            row = dict(day)
            for key, value in game.items():
                if isinstance(value, list):
                    continue  # broadcasters / pointsLeaders — dropped, as the R readers do
                if isinstance(value, dict):
                    row.update({_nested_name(key, k): v for k, v in value.items() if not isinstance(v, (dict, list))})
                else:
                    row[underscore(key)] = value
            gid = row.get("game_id")
            season_type_id = str(gid)[2:3] if gid else None
            row["season_type_id"] = season_type_id
            row["season_type_description"] = _SEASON_TYPE_BY_ID.get(season_type_id or "")
            row["season"] = season
            row["league_id"] = league_id
            rows.append(row)
    headers = sorted({k for r in rows for k in r})
    # "SeasonGames" is the name the canonical catalog / returns-table schema uses.
    return {"name": "SeasonGames", "headers": headers, "rowSet": [[r.get(h) for h in headers] for r in rows]}


# Headers the API spells two ways for the same column, mapped to the spelling the
# returns tables document. The ``SeasonHighs`` / ``CareerHighs`` sets of
# ``playerprofilev2`` and ``playercareerstats`` carry ``GAME_ID`` + ``STAT_VALUE`` for
# a player with games that season, and an older layout with no ``GAME_ID`` and
# ``STATS_VALUE`` otherwise (e.g. ``SeasonHighs`` for a retired player). A set that
# already has the documented spelling keeps both columns as sent.
_HEADER_ALIASES = {"stats_value": "stat_value"}


def _canonical_headers(headers: list) -> list:
    """Rename the alternate spellings in ``_HEADER_ALIASES`` to the documented ones."""
    present = set(headers)
    return [_HEADER_ALIASES[h] if h in _HEADER_ALIASES and _HEADER_ALIASES[h] not in present else h for h in headers]


def _to_frame(rs: dict) -> pl.DataFrame:
    """Convert a single result-set dict to a polars DataFrame.

    Args:
        rs: A dict with ``headers`` (list of str) and ``rowSet`` (list of lists), and optionally ``dtypes``
            (snake_cased column name to dtype) for the columns this module adds.

    Returns:
        A polars DataFrame with snake_cased column names (alternate spellings in
        ``_HEADER_ALIASES`` renamed to the documented ones; a header that is not
        a string takes its text, a null or blank one ``column_<position>``). Rows whose
        width differs from the headers are dropped. Returns an empty DataFrame
        when ``headers`` is absent, and a zero-row frame of ``Utf8`` columns (``dtypes``
        aside) when no row is left or the frame cannot be built (duplicate headers, say),
        the last with a schema-drift warning.
    """
    headers = _canonical_headers(
        [
            underscore(f"column_{i}" if h is None or not str(h).strip() else str(h))
            for i, h in enumerate(_flatten_headers(rs.get("headers") or []), 1)
        ]
    )
    rows = rs.get("rowSet", []) or []
    added: dict = rs.get("dtypes") or {}
    if not headers:
        return pl.DataFrame()
    # Never interpret a string as a sequence of cells or a mapping as a row of its keys.
    where = f"parse_nba_stats_result_sets: {rs.get('name', 'resultSet')}.rowSet"
    if not isinstance(rows, (list, tuple)):
        _warn_schema_drift(where, TypeError("expected a list of rows"))
        rows = []
    norm = []
    for i, row in enumerate(rows):
        if not isinstance(row, (list, tuple)):
            _warn_schema_drift(f"{where}[{i}]", TypeError("expected a list of cells"))
            continue
        if len(row) != len(headers):
            continue  # a short row gives no evidence of which column was lost
        # Stringify any list-valued cells so polars accepts a uniform schema.
        norm.append(["|".join(map(str, c)) if isinstance(c, list) else c for c in row])
    if norm:
        try:
            # infer_schema_length=None scans EVERY row before choosing dtypes.
            # The default (100) infers Null for a column whose first rows are
            # all null, then errors when a real value appears deeper in the
            # rowSet — and the except below would silently turn a 3k-row
            # payload into an empty frame (observed: WNBA 1998 leaguegamelog,
            # PLUS_MINUS null until late in the season).
            return pl.DataFrame(
                norm, schema=headers, schema_overrides=added, orient="row", infer_schema_length=None
            )
        except (TypeError, ValueError, pl.exceptions.PolarsError) as exc:  # e.g. duplicate headers
            _warn_schema_drift(f"parse_nba_stats_result_sets: {rs.get('name', 'resultSet')}.rowSet", exc)
    return pl.DataFrame(schema=dict.fromkeys(headers, pl.Utf8) | {c: t for c, t in added.items() if c in headers})


def parse_nba_stats_result_sets(
    raw: dict,
    result_set: str | None = None,
    *,
    return_as_pandas: bool = False,
    documented_table: str | None = None,
) -> pl.DataFrame | pd.DataFrame | dict:
    """Parse a stats.nba.com / stats.wnba.com ``resultSets`` response.

    The stats.nba.com / stats.wnba.com API wraps every endpoint response in the
    same envelope: ``{resultSets: [{name, headers, rowSet}]}``. This function
    converts that envelope into tidy polars DataFrames (or pandas if requested).

    Args:
        raw: Raw JSON response dict from stats.nba.com or stats.wnba.com.
            Malformed or empty payloads return a zero-row frame rather than raising.
        result_set: If given, return only the named result-set as a DataFrame.
            If the name is not found, returns a zero-row polars DataFrame.
            If ``None`` and the response has exactly one result-set, returns that
            frame directly. If ``None`` and there are multiple result-sets, returns
            a ``dict`` mapping result-set names to DataFrames.
        return_as_pandas: When ``True``, convert the output to a pandas DataFrame
            (or dict of pandas DataFrames for multi-set responses). Defaults to
            ``False`` (polars output).
        documented_table: The returns table (``native/<family>_stats/<endpoint>``: ``nba``, ``wnba`` or ``nbagl``) for an empty
            single-frame result when ``result_set`` is ``None``: a result with no columns becomes
            a zero-row frame with the table's columns and dtypes, and a header-only result keeps
            its own columns, cast to the documented dtypes where no value changes. The table
            describes the endpoint's default variant (``leaguedashptstats`` documents
            SpeedDistance, say). The generated wrappers pass their own; ``None`` keeps the frame
            as parsed.

    Returns:
        * ``pl.DataFrame`` (or ``pd.DataFrame``) when ``result_set`` is given or
          the payload has exactly one result-set.
        * ``dict[str, pl.DataFrame]`` (or ``dict[str, pd.DataFrame]``) when
          ``result_set`` is ``None`` and the payload has multiple result-sets.
        * Zero-row ``pl.DataFrame`` (or ``pd.DataFrame``) on empty/malformed input.

    Example:
        Quick start — named result-set::

            import json
            from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_result_sets

            with open("leaguedashplayerstats.json", encoding="utf-8") as f:
                raw = json.load(f)
            df = parse_nba_stats_result_sets(raw, result_set="LeagueDashPlayerStats")
            print(df.shape)

        All result-sets as a dict::

            out = parse_nba_stats_result_sets(raw)  # dict[str, pl.DataFrame]
            print(list(out.keys()))

        Pandas output::

            df_pd = parse_nba_stats_result_sets(raw, result_set="LeagueDashPlayerStats",
                                                 return_as_pandas=True)

        See Also:
            * `nba_api`_ — comprehensive NBA/WNBA stats Python client
            * `hoopR`_ — men's basketball (R)
            * `wehoop`_ — women's basketball / WNBA (R)

        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    sets = []
    for rs in _result_sets(raw):
        if isinstance(rs, dict):
            sets.append(rs)
        else:  # a result set that is not an object is dropped, but never silently (A-L60)
            _warn_schema_drift(
                "parse_nba_stats_result_sets: resultSets[]", TypeError(f"a result set is {type(rs).__name__}")
            )
    frames: dict[str, pl.DataFrame] = {rs.get("name", f"set_{i}"): _to_frame(rs) for i, rs in enumerate(sets)}

    from sportsdataverse._codegen_runtime import _empty_from_schema, _pandas_ids, _pin_documented

    def _maybe_pandas(df: pl.DataFrame) -> pl.DataFrame | pd.DataFrame:
        return _pandas_ids(df) if return_as_pandas else df  # ids as nullable Int64, like the empty frame

    def _single(df: pl.DataFrame) -> pl.DataFrame | pd.DataFrame:
        if documented_table and not df.columns:  # an empty row list or a body with no result set (A-M12)
            return _empty_from_schema(documented_table, return_as_pandas=return_as_pandas)
        if documented_table and df.height == 0:  # header-only (an off-season log): all-String columns
            df = _pin_documented(documented_table, df)
        return _maybe_pandas(df)

    if result_set is not None:  # a named set may not be the one documented_table describes
        return _maybe_pandas(frames.get(result_set, pl.DataFrame()))
    if not frames:
        return _single(pl.DataFrame())
    if len(frames) == 1:
        return _single(next(iter(frames.values())))
    return {name: _maybe_pandas(df) for name, df in frames.items()}


def parse_nba_stats_leaguedashplayerstats(
    raw: dict,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse the ``LeagueDashPlayerStats`` result-set from a stats.nba.com response.

    Convenience wrapper around :func:`parse_nba_stats_result_sets` that selects
    the ``LeagueDashPlayerStats`` result-set, which is present on the
    ``leaguedashplayerstats`` endpoint for NBA, WNBA, G-League, and Summer League.

    Args:
        raw: Raw JSON response dict from stats.nba.com or stats.wnba.com.
        return_as_pandas: When ``True``, return a pandas DataFrame. Defaults to
            ``False`` (polars output).

    Returns:
        A polars DataFrame (or pandas if ``return_as_pandas=True``) with one row per
        player. Zero-row frame when the result-set is absent or payload is malformed.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_leaguedashplayerstats

            df = parse_nba_stats_leaguedashplayerstats(raw)
            print(df.select(["player_name", "pts"]).head())

        See Also:
            * `nba_api`_ — comprehensive NBA/WNBA stats Python client
            * `hoopR`_ — men's basketball (R)

        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    out = parse_nba_stats_result_sets(raw, "LeagueDashPlayerStats", return_as_pandas=return_as_pandas)
    assert not isinstance(out, dict)  # a fixed result_set always yields a single frame
    return out


def parse_nba_stats_playercareerstats(
    raw: dict,
    *,
    return_as_pandas: bool = False,
) -> dict | pd.DataFrame | pl.DataFrame:
    """Parse all result-sets from a stats.nba.com ``playercareerstats`` response.

    The ``playercareerstats`` endpoint returns up to 14 named result-sets
    (regular season, post-season, all-star, college, etc.). This wrapper returns
    the full dict so callers can access any result-set by name.

    Args:
        raw: Raw JSON response dict from stats.nba.com.
        return_as_pandas: When ``True``, each dict value is a pandas DataFrame.
            Defaults to ``False`` (polars output).

    Returns:
        A ``dict`` mapping result-set names to DataFrames (polars or pandas).
        Falls back to a single DataFrame when the response has exactly one result-set.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_playercareerstats

            out = parse_nba_stats_playercareerstats(raw)
            df_reg = out["SeasonTotalsRegularSeason"]
            print(df_reg.shape)

        See Also:
            * `nba_api`_ — comprehensive NBA/WNBA stats Python client
            * `hoopR`_ — men's basketball (R)

        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    return parse_nba_stats_result_sets(raw, return_as_pandas=return_as_pandas)


def parse_nba_stats_commonallplayers(
    raw: dict,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse the ``CommonAllPlayers`` result-set from a stats.nba.com response.

    Convenience wrapper around :func:`parse_nba_stats_result_sets` targeting the
    ``CommonAllPlayers`` result-set returned by the ``commonallplayers`` endpoint.

    Args:
        raw: Raw JSON response dict from stats.nba.com.
        return_as_pandas: When ``True``, return a pandas DataFrame. Defaults to
            ``False`` (polars output).

    Returns:
        A polars DataFrame (or pandas if ``return_as_pandas=True``) with one row
        per player. Zero-row frame when the result-set is absent or payload is malformed.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_commonallplayers

            df = parse_nba_stats_commonallplayers(raw)
            print(df.columns)

        See Also:
            * `nba_api`_ — comprehensive NBA/WNBA stats Python client
            * `hoopR`_ — men's basketball (R)

        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    out = parse_nba_stats_result_sets(raw, "CommonAllPlayers", return_as_pandas=return_as_pandas)
    assert not isinstance(out, dict)  # a fixed result_set always yields a single frame
    return out
