"""Parsers for the generated ``mls_api`` wrappers (official MLS web API, Sportec).

Three auth-free MLS-owned hosts back ``mlssoccer.com`` and this module covers all
of them: ``stats-api`` (competitions / seasons / standings / schedule / match
detail / clubs), ``sportapi`` (match + club batch lookups, club rosters) and
``dapi`` (Contentful season content). They share no envelope convention, so there
are five parsers rather than one:

* :func:`parse_mls_api` -- list bodies and single-rows-key envelopes
  (``{"competitions": [...]}``, ``{"seasons": [...]}``, ``{"schedule": [...]}``,
  ``{"items": [...]}``).
* :func:`parse_mls_entity` -- a body that *is* one record (a club, a sportapi
  match, a season content entity), where the generic rows-key search would
  wrongly latch onto an incidental nested array such as ``broadcasters``.
* :func:`parse_mls_standings` -- ``{"tables": [{..., "entries": [...]}]}``.
* :func:`parse_mls_match` -- the stats-api match detail, a genuinely multi-table
  payload (match info, environment, both team blocks, lineups, staff, referees,
  recent meetings).
* :func:`parse_mls_match_events` -- the stats-api key events of one match, split
  into the match, its shots (with locations and xG) and every event.

**Spec-vs-capture note.** The committed OpenAPI spec declares bare arrays for
``/competitions``, ``/competitions/{id}/seasons``, ``/matches/seasons/{seasonId}``
and the standings route; the committed captures show all four wrapped in an
envelope (``competitions`` / ``seasons`` / ``schedule`` / ``tables``). The
captures are ground truth and these parsers follow them, while still accepting a
bare array should the spec's shape ever appear.

Ids are opaque Sportec strings (``MLS-COM/SEA/MAT/CLU/OBJ-*``) and are pinned to
``Utf8``; the parallel ``optaId`` integer namespace is routed through ``Int64``
before stringifying so it can never become ``"123.0"``.
"""

from __future__ import annotations

import math
from collections import Counter
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse.errors import _data_only, _object_rows
from sportsdataverse.soccer._frames import as_output, as_tables, rows_to_frame

__all__ = [
    "parse_mls_api",
    "parse_mls_entity",
    "parse_mls_match",
    "parse_mls_match_commentary",
    "parse_mls_match_events",
    "parse_mls_standings",
]

# Envelope keys that carry metadata rather than rows -- never treated as the rows
# array by the generic parser.
_META_KEYS = frozenset({"meta", "pagination", "next_page_token"})

# The stats-api match-detail sub-blocks, in the order they are returned.
_MATCH_TABLES = ("match_information", "environment", "teams", "players", "staff", "referees", "last_matches")


def _rows_key(raw: dict[str, Any]) -> list[Any] | None:
    """First non-metadata list-of-dicts value in an envelope, else ``None``."""
    for key, value in raw.items():
        if key in _META_KEYS or not isinstance(value, list) or not value:
            continue
        if all(isinstance(v, dict) for v in value):
            return value
    return None


@_data_only
def parse_mls_api(
    raw: dict[str, Any] | list[Any] | None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse a list-shaped MLS payload (bare array or single-rows-key envelope).

    Used by ``mls_competitions``, ``mls_competition_seasons``,
    ``mls_season_matches``, ``mls_content_seasons`` and the three ``sportapi``
    batch/roster routes.

    Args:
        raw: an MLS JSON body -- a top-level list, or an envelope whose one
            non-metadata array holds the rows.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per record, snake_cased and ``json_normalize``-flattened, with
        every ``*_id`` column pinned to ``Utf8``. A zero-row frame when the
        payload is ``None``, empty or malformed.

    Example:
        Quick start::

            from sportsdataverse.soccer.mls import mls_competitions

            df = mls_competitions()
            print(df.select("competition_id", "competition_name").head())

        Pipeline next step (one line)::

            df.filter(pl.col("competition_type") == "League").head()

    See Also:
        * `MLS Season Pass`_ -- the public site these hosts render.

    .. _MLS Season Pass: https://www.mlssoccer.com/
    """
    if isinstance(raw, list):
        rows: list[Any] = raw
    elif isinstance(raw, dict) and raw:
        found = _rows_key(raw)
        rows = found if found is not None else [raw]
    else:
        rows = []
    return as_output(rows_to_frame(rows), return_as_pandas=return_as_pandas)


@_data_only
def parse_mls_entity(
    raw: dict[str, Any] | list[Any] | None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse a single-record MLS payload into a one-row frame.

    Used by ``mls_club``, ``mls_sportapi_match`` and ``mls_content_season``. These
    bodies are one entity whose nested arrays (``broadcasters``, ``tags``,
    ``references``) are attributes, not rows -- so the generic rows-key search of
    :func:`parse_mls_api` would return the wrong table.

    Args:
        raw: an MLS JSON body that represents one record. A list is accepted and
            parsed as-is, so a batch route can share this parser.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        A single row (or one row per element for a list body) with nested objects
        flattened to dotted, snake_cased columns and nested arrays JSON-encoded.
        A zero-row frame when the payload is ``None``, empty or malformed.

    Example:
        Quick start::

            from sportsdataverse.soccer.mls import mls_club

            df = mls_club(club_id="MLS-CLU-000001")
            print(df.select("club_id", "club_name", "stadium_name"))

        Pipeline next step (one line)::

            df.select(pl.col("club_id").cast(pl.Utf8), "city", "country")

    See Also:
        * `MLS Season Pass`_ -- the public site these hosts render.

    .. _MLS Season Pass: https://www.mlssoccer.com/
    """
    if isinstance(raw, list):
        # an entity list holds records: a row that is not an object is drift (R945-3)
        # stacklevel 4: _object_rows <- this parser <- its _data_only wrapper <- the caller
        rows: list[Any] = _object_rows(raw, "parse_mls_entity: payload", stacklevel=4) or []
    elif isinstance(raw, dict) and raw:
        rows = [raw]
    else:
        rows = []
    return as_output(rows_to_frame(rows), return_as_pandas=return_as_pandas)


def parse_mls_standings(
    raw: dict[str, Any] | list[Any] | None,
    *,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame | pd.DataFrame]:
    """Parse an MLS standings payload into table metadata + ranked entries.

    The body is ``{"tables": [{category, group, season_id, ..., entries: [...]}]}``
    -- one table per conference/split. Both levels are useful, so both are
    returned instead of collapsing them.

    Args:
        raw: a stats-api standings JSON body.
        return_as_pandas: return pandas DataFrames instead of polars.

    Returns:
        Two sub-frames, both present even when the payload is empty:

        * ``"tables"`` -- one row per standings table (``category``, ``group``,
          ``type``, ``time_scope``, ``competition_id``, ``season_id``,
          ``match_day``), with the nested ``entries`` dropped.
        * ``"entries"`` -- one row per ranked club, carrying the parent table's
          ``competition_id`` / ``season_id`` / ``group`` / ``category`` plus
          ``position``, ``team_id``, record and per-game rate columns.

        Malformed payloads yield zero-row frames rather than an exception.

    Example:
        Quick start::

            from sportsdataverse.soccer.mls import mls_standings

            tables = mls_standings(competition_id="MLS-COM-000001", season_id="MLS-SEA-0001KA")
            print(tables["entries"].select("group", "position", "team", "points").head())

        Pipeline next step (one line)::

            tables["entries"].filter(pl.col("group") == "Eastern Conference").head()

    See Also:
        * `MLS Season Pass`_ -- the public site these hosts render.

    .. _MLS Season Pass: https://www.mlssoccer.com/
    """
    if isinstance(raw, dict):
        raw_tables = raw.get("tables")
    elif isinstance(raw, list):
        raw_tables = raw
    else:
        raw_tables = None
    tables = _object_rows(raw_tables, "parse_mls_standings: tables") or []
    meta = [{k: v for k, v in t.items() if k != "entries"} for t in tables]
    entries: list[dict[str, Any]] = []
    for table in tables:
        keys = {k: table.get(k) for k in ("competition_id", "season_id", "group", "category", "type") if k in table}
        rows = _object_rows(table.get("entries"), "parse_mls_standings: tables[].entries") or []
        entries.extend({**keys, **entry} for entry in rows)
    out = {"tables": rows_to_frame(meta), "entries": rows_to_frame(entries)}
    return as_tables(out, return_as_pandas=return_as_pandas)


def _match_team(side: str, block: dict[str, Any]) -> dict[str, Any]:
    """Read the team metadata once, excluding the nested lineup and staff."""
    scalars = {
        k: v
        for k, v in block.items()
        if k not in ("players", "trainer_staff", "official_staff") and not isinstance(v, (list, dict))
    }
    # A null official_staff is a documented teams column. Populated
    # collections belong to staff, and malformed scalars must stay out.
    if "official_staff" in block and block["official_staff"] is None:
        scalars["official_staff"] = None
    return {"side": side, **scalars}


def _match_side_rows(match: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Split the ``home`` / ``away`` team blocks into team, lineup and staff rows."""
    teams: list[dict[str, Any]] = []
    players: list[dict[str, Any]] = []
    staff: list[dict[str, Any]] = []
    for side in ("home", "away"):
        block = match.get(side)
        if not isinstance(block, dict):
            continue
        team = _match_team(side, block)
        teams.append(team)
        keys = {"side": side, "team_id": team.get("team_id"), "team_name": team.get("team_name")}
        roster = _object_rows(block.get("players"), f"parse_mls_match: {side}.players", stacklevel=4) or []
        players.extend({**keys, **person} for person in roster)
        for group in ("trainer_staff", "official_staff"):
            members = _object_rows(block.get(group), f"parse_mls_match: {side}.{group}", stacklevel=4) or []
            staff.extend({**keys, "staff_group": group, **person} for person in members)
    return {"teams": teams, "players": players, "staff": staff}


def parse_mls_match(
    raw: dict[str, Any] | list[Any] | None,
    *,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame | pd.DataFrame]:
    """Parse a stats-api match-detail payload into its seven sub-tables.

    The body is ``{match_information, environment, home, away, referees,
    last_matches}``. ``home`` / ``away`` each mix team metadata with a lineup
    (``players``) and two staff arrays, so this parser splits them by role rather
    than flattening the whole match into an unusable single row.

    Note the route answers 200 only for **played** matches -- an unplayed match id
    returns 404, which reaches this parser as an empty body and therefore as
    zero-row frames.

    Args:
        raw: a stats-api ``/matches/{matchId}`` JSON body.
        return_as_pandas: return pandas DataFrames instead of polars.

    Returns:
        Seven sub-frames, all present even when the payload is empty:
        ``"match_information"`` (one row: competition, season, kickoff, result,
        period timings), ``"environment"`` (one row: stadium, weather, attendance),
        ``"teams"`` (two rows, one per ``side``: formation, kit colors, team ids),
        ``"players"`` (lineup rows with ``side``, ``person_id``,
        ``playing_position``, ``shirt_number``, ``starting``), ``"staff"``
        (coaching + official staff with a ``staff_group`` column), ``"referees"``
        (one row per official with ``role``), and ``"last_matches"`` (recent
        head-to-head meetings).
        Malformed payloads yield zero-row frames rather than an exception.

    Example:
        Quick start::

            from sportsdataverse.soccer.mls import mls_match

            tables = mls_match(match_id="MLS-MAT-0009H8")
            print(tables["players"].select("side", "person_id", "playing_position").head())

        Pipeline next step (one line)::

            tables["players"].filter(pl.col("starting") == "true").group_by("side").len()

    See Also:
        * `MLS Season Pass`_ -- the public site these hosts render.

    .. _MLS Season Pass: https://www.mlssoccer.com/
    """
    match = raw if isinstance(raw, dict) else {}
    sides = _match_side_rows(match)
    blocks: dict[str, list[Any]] = {
        "match_information": [match["match_information"]] if isinstance(match.get("match_information"), dict) else [],
        "environment": [match["environment"]] if isinstance(match.get("environment"), dict) else [],
        "teams": sides["teams"],
        "players": sides["players"],
        "staff": sides["staff"],
        "referees": _object_rows(match.get("referees"), "parse_mls_match: referees") or [],
        "last_matches": _object_rows(match.get("last_matches"), "parse_mls_match: last_matches") or [],
    }
    out = {name: rows_to_frame(blocks[name]) for name in _MATCH_TABLES}
    return as_tables(out, return_as_pandas=return_as_pandas)


# Every match in the feed is laid out on a 105 x 68 meter pitch.
_PITCH_LENGTH = 105.0
_PITCH_WIDTH = 68.0

_EVENT_SCHEMA: dict[str, Any] = {
    "event_id": pl.String,
    "event_type": pl.String,
    "sub_type": pl.String,
    "game_section": pl.String,
    "minute": pl.Int64,
    "stoppage_minute": pl.Int64,
    "event_time": pl.String,
    "side": pl.String,
    "team_id": pl.String,
    "team_name": pl.String,
    "player_id": pl.String,
    "player_name": pl.String,
    "other_player_id": pl.String,
    "other_player_name": pl.String,
    "card_color": pl.String,
    "foul_type": pl.String,
    "corner_side": pl.String,
    "result": pl.String,
}

_SHOT_SCHEMA: dict[str, Any] = {
    "event_id": pl.String,
    "game_section": pl.String,
    "minute": pl.Int64,
    "stoppage_minute": pl.Int64,
    "event_time": pl.String,
    "side": pl.String,
    "team_id": pl.String,
    "team_name": pl.String,
    "player_id": pl.String,
    "player_name": pl.String,
    "assist_player_id": pl.String,
    "assist_player_name": pl.String,
    "second_assist_player_id": pl.String,
    "second_assist_player_name": pl.String,
    "assist_type": pl.String,
    "shot_type": pl.String,
    "origin": pl.String,
    "chance_evaluation": pl.String,
    "shot_result": pl.String,
    "is_goal": pl.Boolean,
    "is_penalty": pl.Boolean,
    "is_shootout": pl.Boolean,
    "xg": pl.Float64,
    "x": pl.Float64,
    "y": pl.Float64,
    "distance_to_goal": pl.Float64,
    "inside_box": pl.Boolean,
    "goal_mouth_y": pl.Float64,
    "goal_mouth_z": pl.Float64,
    "woodwork_location": pl.String,
    "shot_speed": pl.Float64,
    "position_x": pl.Float64,
    "position_y": pl.Float64,
    "result": pl.String,
}

_COMMENTARY_SCHEMA: dict[str, Any] = {
    "event_id": pl.String,
    "event_type": pl.String,
    "sub_type": pl.String,
    "game_section": pl.String,
    "minute": pl.Int64,
    "stoppage_minute": pl.Int64,
    "clock_seconds": pl.Int64,
    "event_time": pl.String,
    "team_id": pl.String,
    "team_name": pl.String,
    "team_abbreviation": pl.String,
    "player_id": pl.String,
    "other_player_id": pl.String,
    "commentary": pl.String,
}

# event type -> prefixes of its main and its second person's id / first_name / last_name / alias fields
_EVENT_PEOPLE = {
    "substitutions": ("player_in_", "player_out_"),
    "fouls": ("fouler_", "fouled_"),
    "shot_at_goals": ("player_", "assist_player_"),
    "penalties": ("player_", "causing_player_"),
}


def _text(value: Any) -> str | None:
    """A feed value as text; the feed's empty string means "none"."""
    return None if value is None or value == "" else str(value)


def _number(value: Any) -> float | None:
    """A feed number as a float; anything else is null."""
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _person(event: dict[str, Any], prefix: str) -> tuple[str | None, str | None]:
    """``(id, name)`` of the person whose fields start with ``prefix`` (``""`` for a coach)."""
    person_id = event.get(f"{prefix}id") if prefix else event.get("person_id")
    names = [_text(event.get(f"{prefix}{part}")) for part in ("first_name", "last_name")]
    return _text(person_id), " ".join(n for n in names if n) or _text(event.get(f"{prefix}alias"))


def _minutes(event: dict[str, Any]) -> tuple[int | None, int | None]:
    """``"45+2"`` (``"45'+2"`` in the commentary) as ``(45, 2)``; stoppage time is null outside it."""
    minute, _, stoppage = str(event.get("minute_of_play") or "").replace("'", "").partition("+")
    return (int(minute) if minute.isdigit() else None, int(stoppage) if stoppage.isdigit() else None)


def _event_base(event: dict[str, Any], team: str = "team") -> dict[str, Any]:
    """The columns the shots and the events table share."""
    minute, stoppage = _minutes(event)
    role = _text(event.get(f"{team}_role"))
    return {
        "event_id": _text(event.get("event_id")),
        "game_section": _text(event.get("game_section")),
        "minute": minute,
        "stoppage_minute": stoppage,
        "event_time": _text(event.get("event_time")),
        "side": "away" if role == "guest" else role,
        "team_id": _text(event.get(f"{team}_id")),
        "team_name": _text(event.get(f"{team}_name")),
        "result": _text(event.get("result") or event.get("final_result")),
    }


def _event_row(record: dict[str, Any], event: dict[str, Any]) -> dict[str, Any]:
    """One row of the events table."""
    kind = record.get("type")
    main, other = _EVENT_PEOPLE.get(str(kind), ("player_", None))
    player_id, player_name = _person(event, "" if kind == "card_coaches" else main)
    other_id, other_name = _person(event, other) if other else (None, None)
    return {
        **_event_base(event, "team_fouler" if kind == "fouls" else "team"),
        "event_type": _text(kind),
        "sub_type": _text(record.get("sub_type")),
        "player_id": player_id,
        "player_name": player_name,
        "other_player_id": other_id,
        "other_player_name": other_name,
        "card_color": _text(event.get("card_color")),
        "foul_type": _text(event.get("foul_type")),
        "corner_side": _text(event.get("side")) if kind == "corner_kicks" else None,
    }


def _shot_row(record: dict[str, Any], shot: dict[str, Any]) -> dict[str, Any]:
    """One row of the shots table, before the coordinates are turned to one direction."""
    player_id, player_name = _person(shot, "player_")
    assist_id, assist_name = _person(shot, "assist_player_")
    second_id, second_name = _person(shot, "second_assist_player_")
    mouth = (_number(shot.get("target_position_y")), _number(shot.get("target_position_z")))
    if mouth == (0.0, 0.0):  # the feed's placeholder on a shot that never reached the goal line
        mouth = (None, None)
    inside = _text(shot.get("inside_box"))
    return {
        **_event_base(shot),
        "player_id": player_id,
        "player_name": player_name,
        "assist_player_id": assist_id,
        "assist_player_name": assist_name,
        "second_assist_player_id": second_id,
        "second_assist_player_name": second_name,
        "assist_type": _text(shot.get("assist_type_shot_at_goal")),
        "shot_type": _text(shot.get("type_of_shot")),
        "origin": _text(shot.get("origin")),
        "chance_evaluation": _text(shot.get("chance_evaluation")),
        "shot_result": _text(shot.get("shot_result")),
        "is_goal": record.get("sub_type") == "goals",
        "is_penalty": record.get("type") == "penalties",
        "is_shootout": shot.get("game_section") == "penalty",
        "xg": _number(shot.get("xG")),
        "distance_to_goal": _number(shot.get("distance_to_goal")),
        "inside_box": None if inside is None else inside.lower() == "true",
        "goal_mouth_y": mouth[0],
        "goal_mouth_z": mouth[1],
        "woodwork_location": _text(shot.get("woodwork_location")),
        "shot_speed": _number(shot.get("shot_speed")),
        "position_x": _number(shot.get("position_x")),
        "position_y": _number(shot.get("position_y")),
    }


def _attacks_high_x(shot: dict[str, Any]) -> bool:
    """Whether one shot was aimed at the goal at ``position_x`` 105.

    The feed's own distance to goal says so, even for a shot from the other half; without it, the nearer goal.
    """
    x, off_center = shot["position_x"], shot["position_y"] - _PITCH_WIDTH / 2
    to_high, to_low = math.hypot(_PITCH_LENGTH - x, off_center), math.hypot(x, off_center)
    distance = shot["distance_to_goal"]
    return to_high < to_low if distance is None else abs(to_high - distance) < abs(to_low - distance)


def _turn_to_one_goal(shots: list[dict[str, Any]]) -> None:
    """Add ``x`` / ``y``: every shot as if its team attacked the goal at ``x`` 105.

    A team attacks one goal for a whole period, so its shots vote on which one.
    """
    votes: Counter[tuple[Any, Any]] = Counter()
    located = [s for s in shots if s["position_x"] is not None and s["position_y"] is not None]
    for shot in located:
        votes[shot["game_section"], shot["side"]] += 1 if _attacks_high_x(shot) else -1
    for shot in located:
        high = votes[shot["game_section"], shot["side"]] >= 0
        shot["x"] = shot["position_x"] if high else round(_PITCH_LENGTH - shot["position_x"], 2)
        shot["y"] = shot["position_y"] if high else round(_PITCH_WIDTH - shot["position_y"], 2)


def _typed_frame(rows: list[dict[str, Any]], schema: dict[str, Any]) -> pl.DataFrame:
    """Rows in time order with the same columns and types for every match; no rows, no columns."""
    if not rows:
        return pl.DataFrame()
    ordered = sorted(rows, key=lambda row: row["event_time"] or "")
    return pl.DataFrame([{name: row.get(name) for name in schema} for row in ordered], schema=schema)


def parse_mls_match_events(
    raw: dict[str, Any] | list[Any] | None,
    *,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame] | dict[str, pd.DataFrame]:
    """Parse a match's key events into the match, its shots and every event.

    The body is ``{events, match_info, next_page_token}``, newest event first. Shots from open play and free kicks
    are ``shot_at_goals`` events; a penalty nests its shot in a ``penalties`` event. Both become rows of ``"shots"``.

    The feed records positions on the pitch as it lies, so the two teams shoot at opposite goals and swap at
    half-time. ``x`` / ``y`` turn every shot to one goal: ``x`` 0 to 105 meters toward it, ``y`` 0 to 68 with the
    attacking team's left at the high end. ``position_x`` / ``position_y`` keep the feed's values.

    Args:
        raw: a stats-api ``/matches/{matchId}/key_events`` JSON body.
        return_as_pandas: return pandas DataFrames instead of polars.

    Returns:
        Three sub-frames, all present even when the payload is empty:

        * ``"match_info"`` -- one row: teams, score, competition, season and period times.
        * ``"shots"`` -- one row per shot, penalties and shootout kicks included, with location, xG, where it
          crossed the goal line, shooter and assists. xG has only been seen for the MLS regular season.
          An own goal is not a shot: it is an ``own_goals`` row of ``"events"``.
        * ``"events"`` -- one row per event: shots, fouls, cards, corners, offsides, substitutions, own goals,
          kick-offs and whistles.

        Malformed payloads yield zero-row frames rather than an exception.

    Example:
        Quick start::

            from sportsdataverse.soccer.mls import mls_match_events

            tables = mls_match_events(match_id="MLS-MAT-0009HM")
            print(tables["shots"].select("minute", "team_name", "player_name", "xg", "x", "y", "is_goal").head())

        Pipeline next step (one line)::

            tables["shots"].filter(~pl.col("is_shootout")).group_by("team_name").agg(pl.col("xg").sum())

    See Also:
        * `MLS Season Pass`_ -- the public site these hosts render.

    .. _MLS Season Pass: https://www.mlssoccer.com/
    """
    body = raw if isinstance(raw, dict) else {}
    info = body.get("match_info")
    events: list[dict[str, Any]] = []
    shots: list[dict[str, Any]] = []
    for record in _object_rows(body.get("events"), "parse_mls_match_events: events") or []:
        event = record.get("event")
        if not isinstance(event, dict):
            continue
        nested = event.get("shot_at_goal") if record.get("type") == "penalties" else None
        if isinstance(nested, dict):
            event = {**event, **nested}
        events.append(_event_row(record, event))
        if record.get("type") in ("shot_at_goals", "penalties"):
            shots.append(_shot_row(record, event))
    _turn_to_one_goal(shots)
    out = {
        "match_info": rows_to_frame([info] if isinstance(info, dict) and info else []),
        "shots": _typed_frame(shots, _SHOT_SCHEMA),
        "events": _typed_frame(events, _EVENT_SCHEMA),
    }
    return as_tables(out, return_as_pandas=return_as_pandas)


def _commentary_row(item: dict[str, Any]) -> dict[str, Any]:
    """One row of the commentary table."""
    minute, stoppage = _minutes(item)
    on_clock = [_number(item.get(part)) for part in ("minute", "second")]
    return {
        "event_id": _text(item.get("event_id")),
        "event_type": _text(item.get("type")),
        "sub_type": _text(item.get("sub_type")),
        "game_section": _text(item.get("game_section")),
        "minute": minute,
        "stoppage_minute": stoppage,
        "clock_seconds": None if None in on_clock else int((on_clock[0] or 0) * 60 + (on_clock[1] or 0)),
        "event_time": _text(item.get("event_time")),
        "team_id": _text(item.get("team_id")),
        "team_name": _text(item.get("team_short_name")),
        "team_abbreviation": _text(item.get("team_three_letter_code")),
        "player_id": _text(item.get("player_id")),
        "other_player_id": _text(item.get("second_player_id")),
        "commentary": _text(item.get("commentary")),
    }


def _within_a_second(row: dict[str, Any]) -> tuple[bool, int]:
    """Order of items that share a second, which :func:`_typed_frame` keeps: by event id, the end of the match last."""
    event_id = row["event_id"] or ""
    return row["event_type"] == "MatchEnd", int(event_id) if event_id.isdigit() else 0


def parse_mls_match_commentary(
    raw: dict[str, Any] | list[Any] | None,
    *,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame] | dict[str, pd.DataFrame]:
    """Parse a match's text commentary into the match and one row per item, first item first.

    The body is ``{commentary, match_info, next_page_token}``, newest item first. ``event_id`` is the id of the same
    event in :func:`parse_mls_match_events`, so the text joins its shots and events. The line-ups, a disallowed goal
    and the end of the match are in the commentary only.

    Args:
        raw: a stats-api ``/matches/{matchId}/commentary`` JSON body.
        return_as_pandas: return pandas DataFrames instead of polars.

    Returns:
        Two sub-frames, both present even when the payload is empty:

        * ``"match_info"`` -- one row: competition, season, match status, kick-off times and score.
        * ``"commentary"`` -- one row per item: its text, kind, minute, running clock, team and player ids.

        Malformed payloads yield zero-row frames rather than an exception.

    Example:
        Quick start::

            from sportsdataverse.soccer.mls import mls_match_commentary

            tables = mls_match_commentary(match_id="MLS-MAT-0009HM")
            print(tables["commentary"].select("minute", "stoppage_minute", "commentary"))

        Pipeline next step (one line)::

            tables["commentary"].filter(pl.col("event_type") == "Goal")["commentary"].to_list()

    See Also:
        * `MLS Season Pass`_ -- the public site these hosts render.

    .. _MLS Season Pass: https://www.mlssoccer.com/
    """
    body = raw if isinstance(raw, dict) else {}
    info = body.get("match_info")
    items = _object_rows(body.get("commentary"), "parse_mls_match_commentary: commentary") or []
    out = {
        "match_info": rows_to_frame([info] if isinstance(info, dict) and info else []),
        "commentary": _typed_frame(sorted(map(_commentary_row, items), key=_within_a_second), _COMMENTARY_SCHEMA),
    }
    return as_tables(out, return_as_pandas=return_as_pandas)
