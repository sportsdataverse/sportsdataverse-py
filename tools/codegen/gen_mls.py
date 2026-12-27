"""Generate the ``mls_api`` flat-API endpoint YAML + returns-schemas from the
official MLS web API OpenAPI spec (three auth-free mlssoccer.com hosts).

Idempotent: same spec + same captures -> byte-identical output. Modeled on
``gen_on3.py``, with the shared plumbing in ``gen_soccer_common.py``.

Emits:

* ``tools/codegen/endpoints/mls_api.yaml`` -- one endpoint per GET route (13).
  The family host is ``stats-api``; the ``sportapi`` and ``dapi`` routes carry an
  endpoint-level ``host`` override (the same mechanism ``on3.yaml`` uses for its
  ``/rdb/v2`` op) so ``host + path`` is the real URL for all three.
* ``tools/codegen/schemas/native/mls_api/<short>.yaml`` -- returns-schema per
  endpoint, columns taken from running the endpoint's parser over the committed
  capture.

The spec's declared 200 shapes are **wrong for four routes** (``/competitions``,
``/competitions/{id}/seasons``, ``/matches/seasons/{seasonId}`` and the standings
route declare bare arrays; the captures show envelopes). Deriving the returns
columns from the captures rather than from the spec's response components is what
keeps the generated docs honest -- see ``mls_api_parsers`` for the same note.

Run: ``python tools/codegen/gen_mls.py``
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, List, Optional

from gen_soccer_common import (
    ROOT,
    get_ops,
    load_spec,
    markdown_descriptions,
    refs_dir,
    rewrite_schema_dir,
    schema_doc,
    spec_descriptions,
    write_yaml,
)
from openapi_params import _query_params

from sportsdataverse.dl_utils import underscore
from sportsdataverse.soccer.mls.mls_api_parsers import (
    parse_mls_api,
    parse_mls_entity,
    parse_mls_match,
    parse_mls_match_commentary,
    parse_mls_match_events,
    parse_mls_standings,
)

STATS_API = "https://stats-api.mlssoccer.com"
SPORT_API = "https://sportapi.mlssoccer.com"
DAPI = "https://dapi.mlssoccer.com"

# Live captures committed here (2026-12-22, match_events 2026-12-25, match_commentary 2026-12-26), newer or fuller than the reference checkout's.
FIXTURES = ROOT / "tests/fixtures/mls_api"
_LIVE = ("content_season", "match_commentary", "match_events", "sportapi_matches_by_sportec_ids")

_TOKEN = re.compile(r"\{([^}]+)\}")

# Curated per-route metadata. Fourteen routes across three hosts with no shared
# naming convention -- a slug algorithm would only produce worse names than this
# table (``matches_seasons_season_id`` for the season schedule, say).
#   path -> (short, host override, parser, capture file)
_ROUTES: Dict[str, tuple] = {
    "/competitions": ("competitions", None, "parse_mls_api", "statsapi_competitions.json"),
    "/competitions/{competitionId}/seasons": (
        "competition_seasons",
        None,
        "parse_mls_api",
        "statsapi_competitions_seasons.json",
    ),
    "/competitions/{competitionId}/seasons/{seasonId}/standings": (
        "standings",
        None,
        "parse_mls_standings",
        "statsapi_standings_conference.json",
    ),
    "/matches/seasons/{seasonId}": (
        "season_matches",
        None,
        "parse_mls_api",
        "statsapi_matches_by_season.json",
    ),
    "/matches/{matchId}": ("match", None, "parse_mls_match", "statsapi_match_single.json"),
    "/matches/{matchId}/key_events": (
        "match_events",
        None,
        "parse_mls_match_events",
        "statsapi_match_key_events.json",
    ),
    "/matches/{matchId}/commentary": (
        "match_commentary",
        None,
        "parse_mls_match_commentary",
        "statsapi_match_commentary.json",
    ),
    "/clubs/{clubId}": ("club", None, "parse_mls_entity", "statsapi_club_single.json"),
    "/api/matches/{matchId}": (
        "sportapi_match",
        SPORT_API,
        "parse_mls_entity",
        "sportapi_match_single.json",
    ),
    "/api/matches/bySportecIds/{ids}": (
        "sportapi_matches_by_sportec_ids",
        SPORT_API,
        "parse_mls_api",
        "sportapi_matches_bysportecids.json",
    ),
    "/api/clubs/bySportecIds/{ids}": (
        "sportapi_clubs_by_sportec_ids",
        SPORT_API,
        "parse_mls_api",
        "sportapi_clubs_bysportecids.json",
    ),
    "/api/players/byClub/{clubId}": (
        "sportapi_club_players",
        SPORT_API,
        "parse_mls_api",
        "sportapi_players_byclub.json",
    ),
    "/v2/content/en-us/seasons": ("content_seasons", DAPI, "parse_mls_api", "dapi_seasons_query.json"),
    "/v2/content/en-us/seasons/{slug}": (
        "content_season",
        DAPI,
        "parse_mls_entity",
        "dapi_season_content.json",
    ),
}

_PARSERS = {
    "parse_mls_api": parse_mls_api,
    "parse_mls_entity": parse_mls_entity,
    "parse_mls_match": parse_mls_match,
    "parse_mls_match_commentary": parse_mls_match_commentary,
    "parse_mls_match_events": parse_mls_match_events,
    "parse_mls_standings": parse_mls_standings,
}

# Query wire keys whose snake_cased form is not a usable Python argument name.
# ``type`` shadows a builtin; the bracketed date-window keys and the dotted
# Contentful field filters are not identifiers at all.
_QUERY_NAMES = {
    "type": "standings_type",
    "match_date[gte]": "match_date_gte",
    "match_date[lte]": "match_date_lte",
    "fields.competitionSportecId": "competition_sportec_id",
    "fields.sportecId": "sportec_id",
}

# Wire keys that need a runtime coercion before they hit the query string.
_QUERY_TRANSFORMS = {"is_live": "bool_str"}

# Defaults of query parameters, by endpoint: the feed's own page size cuts a match short.
_QUERY_DEFAULTS: dict[str, dict[str, Any]] = {
    "match_commentary": {"per_page": 1000},
    "match_events": {"per_page": 1000},
}

_PYTYPE = {"integer": "int", "boolean": "bool", "string": "str"}

# Live-verified example ids from the committed captures.
_EXAMPLE: Dict[str, Any] = {
    "competition_id": "MLS-COM-000001",
    "season_id": "MLS-SEA-0001KA",
    "match_id": "MLS-MAT-0009H8",
    "club_id": "MLS-CLU-000001",
    "ids": "MLS-MAT-0009H8",
    "slug": "mls-regular-season-2026",
}

# Endpoints whose example is another match, club or season than ``_EXAMPLE``'s (that match ended 0-0).
_EXAMPLE_BY_SHORT: dict[str, dict[str, Any]] = {
    "match_commentary": {"match_id": "MLS-MAT-0009HM"},
    "match_events": {"match_id": "MLS-MAT-0009HM"},
}

_SEE_ALSO = [
    {
        "name": "MLS",
        "url": "https://www.mlssoccer.com/",
        "note": "the public site these hosts render",
    },
    {
        "name": "American Soccer Analysis",
        "url": "https://www.americansocceranalysis.com/",
        "note": "advanced MLS xG / g+ metrics (``asa_*`` wrappers)",
    },
]

_TERMS = (
    "Terms: the MLS terms of service (https://www.mlssoccer.com/legal/terms-of-service) allow personal, "
    "noncommercial use and forbid scraping or harvesting to build a database. Call this for the matches "
    "you look at; do not loop it over seasons, republish its rows as a dataset or use it in a "
    "commercial product."
)

# An endpoint's own docstring block, read instead of the family's.
_DOCSTRINGS: dict[str, dict[str, Any]] = {
    "match_commentary": {
        "example_import": True,
        "raises": [
            "sportsdataverse.errors.NoESPNDataError: the MLS host returned 404 (unknown match id).",
        ],
        "notes": [
            _TERMS,
            "``event_id`` is the id of the same event in ``mls_match_events``: join on it for shot locations, xG and "
            "player names. The line-ups, a disallowed goal and the end of the match have no row there.",
        ],
    },
    "match_events": {
        "example_import": True,
        "raises": [
            "sportsdataverse.errors.NoESPNDataError: the MLS host returned 404 (unknown match id).",
        ],
        "notes": [
            _TERMS,
            "Direction: ``x`` / ``y`` of ``shots`` turn every shot to one goal, ``x`` 0 to 105 meters toward it and "
            "``y`` 0 to 68 with the attacking team's left at the high end. ``position_x`` / ``position_y`` are the "
            "feed's own values, where the teams swap ends at half-time.",
            "Own goals are ``own_goals`` rows of ``events``, not shots, and ``team_id`` is the team that conceded. "
            "A team's shot count can be one or two off the club totals MLS shows.",
            "``xg`` has only been seen for the MLS regular season. MLS NEXT Pro matches carry locations without it.",
        ],
    },
}

# Text for columns neither the spec nor ``mls-returns.md`` describes. Consulted last.
_EXTRA: Dict[str, str] = {
    "air_humidity": "Relative humidity at the stadium, in percent.",
    "air_pressure": "Air pressure at the stadium, in hPa.",
    "floodlight": "Whether the floodlights were on (on or off).",
    "pitch_erosion": "Reported wear of the pitch, e.g. none.",
    "pitch_x": "Pitch length in meters.",
    "pitch_y": "Pitch width in meters.",
    "precipitation": "Rain or snow during the match, e.g. none.",
    "roof": "State of the stadium roof, e.g. open.",
    "sold_out": "Whether the match was sold out.",
    "temperature": "Air temperature at the stadium, in degrees Celsius.",
    "number_of_spectators": "Attendance.",
    "house_number": "Street number of the stadium's address.",
    "street": "Street of the stadium's address.",
    "side": "home or away.",
    "official_staff": "Officials listed with the team, stringified; null when the feed sends none.",
    "person_id": "Sportec id of the person (MLS-OBJ-...).",
    "playing_position": "Position code in the lineup, e.g. CDM.",
    "shirt_number": "Shirt number.",
    "starting": "Whether the player started, as the text true or false.",
    "team_leader": "Whether the player is the captain.",
    "is_on_field": "Whether the player is on the field, as the text true or false.",
    "staff_group": "Group the staff member belongs to, e.g. trainer_staff.",
    "competition": "Name of the competition.",
    "leagues_cup_group": "Leagues Cup group; empty outside that competition.",
    "category": "Kind of table, e.g. conference.",
    "time_scope": "Whether the table is live or a past match day's, e.g. live.",
    "fields_third_block_clubs": "Number of clubs in the standings' third highlighted block.",
    "fields_third_block_clubs_legend": "Legend for the standings' third highlighted block.",
    "round_number": "Round number; 0 for a regular-season match.",
    "hide_promotional_sponsor_branded_image_on_match_hub": "Site display flag: hide the sponsor's image on the match page.",
    "home_abbreviation": "Home club abbreviation, e.g. MTL.",
    "away_abbreviation": "Away club abbreviation, e.g. TOR.",
}

# The columns that ``mls_match_events``' two event tables share.
_EVENT_TEXT: dict[str, str] = {
    "event_id": "Id of the event in the feed.",
    "game_section": "Period: firstHalf, secondHalf, penalty (the shootout), half or afterMatch.",
    "minute": "Match minute; 45 or 90 in stoppage time. Null in the shootout.",
    "stoppage_minute": "Minute of stoppage time, 2 for 45+2; null outside it.",
    "event_time": "Time of day of the event (UTC).",
    "result": "Score after a goal or at a period's end, home first, e.g. 1:0; null otherwise.",
}

# Columns whose name means something else in one table of a payload, read before the maps above.
_BY_SECTION: Dict[str, Dict[str, Dict[str, str]]] = {
    "match": {
        "staff": {"role": "Job of the staff member, e.g. headcoach."},
        "referees": {"role": "Job of the official, e.g. videoRefereeAssistant."},
        "last_matches": {"match_date": "Date of the match (YYYY-MM-DD)."},
        "match_information": {
            "total_time_first_half": "Elapsed time of the first half, in milliseconds.",
            "total_time_second_half": "Elapsed time of the second half, in milliseconds.",
            "playing_time_first_half": "Time the ball was in play in the first half, in milliseconds.",
            "playing_time_second_half": "Time the ball was in play in the second half, in milliseconds.",
            # Only zeros in the capture, so the unit is not proven for these four.
            "total_time_first_half_extra": "Stoppage time of the first half.",
            "total_time_second_half_extra": "Stoppage time of the second half.",
            "total_time_penalty": "Elapsed time of the penalty shootout.",
            "playing_time_penalty": "Playing time of the penalty shootout.",
        },
    },
    "match_commentary": {
        "match_info": {
            "competition_name": "Name of the competition.",
            "match_title": "Home and away team names, joined by a colon.",
            "result": "Score, home first, e.g. 3:2.",
            "minute_of_play": "Last minute played, e.g. 90+9.",
            "match_status": "State of the match, e.g. finalWhistle.",
            "data_status": "State of the data, e.g. postmatch.",
            "kickoff_time": "Actual kick-off time (UTC).",
            "planned_kickoff_time": "Scheduled kick-off time (UTC).",
            "created": "When the feed last wrote this record (UTC).",
            "match_day": "Match day number within the season.",
            "match_day_id": "Sportec id of the match day (MLS-DAY-...).",
        },
        "commentary": {
            "event_id": "Id of the event in the feed, the same as in the events of mls_match_events.",
            "event_type": "Kind of item, e.g. Goal, ShotAtGoal, Foul, Caution, Substitution or Lineups.",
            "sub_type": "The feed's finer kind, e.g. SavedShot, OwnGoal or Yellow; null for most kinds.",
            "game_section": "Period of the item: firstHalf or secondHalf in the matches read.",
            "minute": "Match minute; 45 or 90 in stoppage time, 0 before the kick-off.",
            "stoppage_minute": "Minute of stoppage time, 2 for 45+2; null outside it.",
            "clock_seconds": "Seconds on the running clock, 2700 at the start of the second half.",
            "event_time": "Time of day of the item (UTC).",
            "team_id": "Sportec id of the item's team: the fouling team of a foul, the conceding one of an own goal.",
            "team_name": "Short name of the item's team, e.g. Miami.",
            "team_abbreviation": "Three-letter code of the item's team, e.g. MIA.",
            "player_id": "Sportec id of the main player: shooter, fouler, booked player, player coming on.",
            "other_player_id": "Sportec id of the second player: fouled player or player going off.",
            "commentary": "The sentence MLS shows for the item, in English.",
        },
    },
    "match_events": {
        "match_info": {
            "result": "Score, home first, e.g. 3:2; a shootout's kicks are added to it.",
            "home_team_goals": "Goals of the home team, with its shootout kicks when there was one.",
            "away_team_goals": "Goals of the away team, with its shootout kicks when there was one.",
            "game_section": "JSON list of the periods, each with its score, kick-off and final whistle.",
            "minute_of_play": "Last minute played, e.g. 90+9.",
            "match_status": "State of the match, e.g. finalWhistle.",
            "data_status": "State of the data, e.g. postmatch.",
            "game_title": "Home and away team names, joined by a colon.",
            "kick_off": "Actual kick-off time (UTC).",
            "planned_kick_off": "Scheduled kick-off time (UTC).",
            "creation_date": "When the feed last wrote this record (UTC).",
            "match_day": "Match day number within the season.",
            "match_day_id": "Sportec id of the match day (MLS-DAY-...).",
        },
        "shots": {
            **_EVENT_TEXT,
            "side": "home or away: the shooting team.",
            "team_id": "Sportec id of the shooting team (MLS-CLU-...).",
            "team_name": "Name of the shooting team.",
            "player_id": "Sportec id of the shooter (MLS-OBJ-...).",
            "player_name": "Name of the shooter.",
            "assist_player_id": "Sportec id of the player who set up the shot; the shot need not score.",
            "assist_player_name": "Name of the player who set up the shot; the shot need not score.",
            "second_assist_player_id": "Sportec id of the player who passed to the assister.",
            "second_assist_player_name": "Name of the player who passed to the assister.",
            "assist_type": "How the shot was set up: direct, indirect, freekick or others.",
            "shot_type": "Part of the body: leftLeg, rightLeg, head or noHeader.",
            "origin": "What the shot came from: Other (open play), FreeKick or Penalty.",
            "chance_evaluation": "Quality of the chance: none, chance or sitter.",
            "shot_result": "SuccessfulShot (a goal), SavedShot, BlockedShot, ShotWide, ShotWoodWork or OtherShot.",
            "is_goal": "Whether the shot scored.",
            "is_penalty": "Whether the shot was a penalty kick, shootout kicks included.",
            "is_shootout": "Whether the shot was a kick of the penalty shootout, which no goal total counts.",
            "xg": "Expected goals of the shot, from the feed; null outside the MLS regular season.",
            "x": "Meters toward the goal the team attacks: 0 is its own goal line, 105 the opponent's.",
            "y": "Meters across the pitch, 0 to 68; higher is the attacking team's left, 34 the middle.",
            "distance_to_goal": "Distance to the goal in meters, as the feed gives it; it can differ from x and y by a "
            "few meters.",
            "inside_box": "Whether the shot was taken inside the penalty area.",
            "goal_mouth_y": "Meters from the middle of the goal where the ball crossed the goal line, positive "
            "to the shooter's right; null when it never got there.",
            "goal_mouth_z": "Height in meters where the ball crossed the goal line; null when it never got there.",
            "woodwork_location": "Part of the frame the ball hit: leftPost, rightPost or crossBar.",
            "shot_speed": "Speed of the shot as the feed gives it, about 70 to 130 (it reads as km/h); mostly null.",
            "position_x": "The feed's own x in meters, 0 to 105, on the pitch as it lies.",
            "position_y": "The feed's own y in meters, 0 to 68, on the pitch as it lies.",
        },
        "events": {
            **_EVENT_TEXT,
            "event_type": "Kind of event, e.g. shot_at_goals, fouls, cards. penalties_not_successful repeats a miss "
            "already listed under penalties.",
            "sub_type": "The feed's finer kind, e.g. goals on a shot that scored.",
            "side": "home or away: the event's team.",
            "team_id": "Sportec id of the event's team: the fouling team of a foul, the conceding one of an own goal.",
            "team_name": "Name of the event's team.",
            "player_id": "Sportec id of the main person: shooter, fouler, booked player or coach, player coming on.",
            "player_name": "Name of the main person: shooter, fouler, booked player or coach, player coming on.",
            "other_player_id": "Sportec id of the second person: assister, fouled player, player going off.",
            "other_player_name": "Name of the second person: assister, fouled player, player going off.",
            "card_color": "Color of a card: yellow, red or yellowRed (a second yellow).",
            "foul_type": "Kind of foul: foul, handBall, lackOfSportsmanship or other.",
            "corner_side": "Side of the pitch a corner was taken from: left or right.",
        },
    },
    "standings": {
        "tables": {"group": "Conference or group the table ranks, e.g. EASTERN CONFERENCE."},
        "entries": {"group": "Conference or group the club is ranked in, e.g. EASTERN CONFERENCE."},
    },
}


def _snake_token(token: str) -> str:
    return underscore(token)


def _emit_path(path: str) -> str:
    return _TOKEN.sub(lambda m: "{" + _snake_token(m.group(1)) + "}", path)


def _path_params(path: str) -> List[Dict[str, Any]]:
    return [{"name": _snake_token(t), "type": "str", "required": True} for t in _TOKEN.findall(path)]


def _endpoint_entry(path: str, op: dict) -> Dict[str, Any]:
    short, host, parser, _capture = _ROUTES[path]
    pps = _path_params(path)
    entry: Dict[str, Any] = {
        "short": short,
        "summary": op.get("summary") or f"GET {path}",
        "path": _emit_path(path),
        "parser": parser,
        "returns_schema": f"native/mls_api/{short}",
    }
    if host:
        entry["host"] = host
    if short in _DOCSTRINGS:
        entry["docstring"] = {**_DOCSTRINGS[short], "see_also": [dict(link) for link in _SEE_ALSO]}
    if pps:
        entry["path_params"] = pps
        known = {**_EXAMPLE, **_EXAMPLE_BY_SHORT.get(short, {})}
        example = {p["name"]: known[p["name"]] for p in pps if p["name"] in known}
        if example:
            entry["example_args"] = example
    qps = _query_params(op, path_names={p["name"] for p in pps}, on_clash="prefix", names=_QUERY_NAMES, pytypes=_PYTYPE)
    for qp in qps:
        if qp["name"] in _QUERY_TRANSFORMS:
            qp["transform"] = _QUERY_TRANSFORMS[qp["name"]]
        if qp["name"] in _QUERY_DEFAULTS.get(short, {}):
            qp["default"] = _QUERY_DEFAULTS[short][qp["name"]]
    if qps:
        entry["extra_params"] = qps
    return entry


def _capture_path(refs: Path, short: str, filename: Optional[str]) -> Optional[Path]:
    if short in _LIVE:
        return FIXTURES / f"{short}.json"
    return (refs / "captures" / filename) if filename else None


def main() -> None:
    refs = refs_dir("mls", "mls.openapi.yaml")
    spec = load_spec(refs, "mls.openapi.yaml")
    ops = sorted(get_ops(spec), key=lambda pv: _ROUTES[pv[0]][0])
    unknown = sorted(set(spec["paths"]) - set(_ROUTES))
    if unknown:
        raise SystemExit(f"mls: spec paths missing from the curated route table: {unknown}")

    doc = {
        "api": "mls_api",
        "host": STATS_API,
        "name_pattern": "mls_{short}",
        "module": "mls_api",
        "parser_module": "soccer.mls.mls_api_parsers",
        "qualifier": "",
        "passthrough_query": True,
        "getter_module": "sportsdataverse.soccer.mls.mls_api_runtime",
        "docstring": {
            "example_import": True,
            "raises": [
                "sportsdataverse.errors.NoESPNDataError: the MLS host returned 404 "
                "(unknown id, or an unplayed match on ``/matches/{matchId}``). On the season-addressable stats-api "
                "endpoints (``season_matches``, ``standings``, ``competition_seasons``) a season before 2024 has no "
                "addressable id -- the stats-api serves 2024+ only.",
            ],
            "see_also": _SEE_ALSO,
        },
        "runtime_imports": ["_get", "bool_str"],
        "endpoints": [_endpoint_entry(p, op) for p, op in ops],
    }
    write_yaml(ROOT / "tools/codegen/endpoints/mls_api.yaml", doc)

    descriptions = [spec_descriptions(spec), markdown_descriptions(refs / "mls-returns.md"), _EXTRA]
    schema_dir = ROOT / "tools/codegen/schemas/native/mls_api"
    rewrite_schema_dir(schema_dir)
    for path, _op in ops:
        short, _host, parser, capture = _ROUTES[path]
        write_yaml(
            schema_dir / f"{short}.yaml",
            schema_doc(
                short, _capture_path(refs, short, capture), _PARSERS[parser], descriptions, _BY_SECTION.get(short)
            ),
        )
    print(f"mls_api: {len(ops)} endpoints")


if __name__ == "__main__":
    main()
