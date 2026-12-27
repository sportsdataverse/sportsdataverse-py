"""Write the ``laliganacional`` endpoint YAML, returns schemas and column descriptions from the parsers and fixtures.

Offline: reads ``tests/fixtures/laliganacional`` only, through the shipped runtime. Outputs
``endpoints/laliganacional.yaml``, ``schemas/native/laliganacional/*.yaml`` and
``notes/laliganacional_descriptions.yaml`` (the ``laliganacional_*`` blocks of ``manual_column_descriptions.yaml``).

Run: ``python tools/codegen/gen_laliganacional.py``, then ``python tools/codegen/generate.py``.
"""

from __future__ import annotations

import gzip
from typing import Any, Dict, List
from unittest import mock

import requests
from gen_soccer_common import ROOT, columns_from_frame, rewrite_schema_dir, write_yaml
from requests.adapters import HTTPAdapter

from sportsdataverse.basketball.laliganacional import laliganacional_parsers as P
from sportsdataverse.basketball.laliganacional import laliganacional_runtime as R

FIXTURES = ROOT / "tests" / "fixtures" / "laliganacional"
NOTES = ROOT / "tools" / "codegen" / "notes" / "laliganacional_descriptions.yaml"

_GAME_PATH = "/{league}/partido/{game_token}"
#: A token the site gave on 2026-12-26 for a game of 2026-12-03; it still opened that game later the same day.
TOKEN = "v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw=="

LEAGUE = {
    "name": "league",
    "type": "str",
    "required": True,
    "choices": list(R.LEAGUES),
    "description": "``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina.",
}
_ID = {"required": True, "type": "int"}
PARAMS: Dict[str, Dict[str, Any]] = {
    "league": LEAGUE,
    "game_token": {
        "name": "game_token",
        "type": "str",
        "required": True,
        "description": "The game's token from ``laliganacional_schedule``. The site makes a new one on every request; "
        "an earlier one still opens the game.",
    },
    "phase_id": {"name": "phase_id", **_ID, "description": "Phase id from ``laliganacional_phases``."},
    "group_id": {"name": "group_id", **_ID, "description": "Group id from ``laliganacional_groups``."},
    "club_id": {"name": "club_id", **_ID, "description": "Club id, e.g. ``home_club_id`` of the schedule."},
    "team_id": {"name": "team_id", **_ID, "description": "Team id of the season, e.g. ``home_team_id``."},
}

#: short -> (path, example arguments, fixture, summary). A fixture is named after the body it holds.
ENDPOINTS: Dict[str, Any] = {
    "schedule": (
        "/api/fixture/{league}",
        {"league": "laliga"},
        "schedule_laliga",
        "The current season's games, played or not, with the token that opens each game.",
    ),
    "game": (
        _GAME_PATH,
        {"league": "laliga", "game_token": TOKEN},
        "game_men",
        "One game: date, arena, teams, coaches and final score.",
    ),
    "periods": (_GAME_PATH, {"league": "laliga", "game_token": TOKEN}, "game_men", "Points by period of one game."),
    "box_players": (
        _GAME_PATH,
        {"league": "laliga", "game_token": TOKEN},
        "game_men",
        "Box score of one game by player.",
    ),
    "box_teams": (_GAME_PATH, {"league": "laliga", "game_token": TOKEN}, "game_men", "Box score of one game by team."),
    "pbp": (
        _GAME_PATH,
        {"league": "laliga", "game_token": TOKEN},
        "game_men",
        "Play-by-play of one game, with clock and players.",
    ),
    "shots": (
        _GAME_PATH,
        {"league": "laliga", "game_token": TOKEN},
        "game_men",
        "Field goal attempts of one game with their positions.",
    ),
    "phases": ("/{league}", {"league": "lfb"}, "phases_lfb", "The current season's phases that have a table."),
    "groups": (
        "/api/clasificacion/{phase_id}/grupos",
        {"phase_id": 21913},
        "groups_lfb",
        "The groups (conferences) of one phase.",
    ),
    "standings": (
        "/{league}/clasificacion/{phase_id}/{group_id}",
        {"league": "laliga", "phase_id": 21871, "group_id": 41209},
        "standings_laliga",
        "The table of one group of a phase.",
    ),
    "roster": (
        "/{league}/equipo/{club_id}/{team_id}/roster",
        {"league": "laliga", "club_id": 46, "team_id": 112566},
        "roster_laliga",
        "The players on one team's page.",
    ),
}

NOTES_TEXT = [
    "Unofficial and unsupported: these are the pages of the leagues' own site, laliganacional.com.ar. Its robots.txt "
    "is open to general clients, shuts out a list of AI crawlers and states ``ai-train=no``: don't train AI models on "
    "what it serves. ``laliganacional_runtime`` spaces requests at least 1 s apart. Payloads are not redistributed as "
    "release assets.",
    "The site lists the current season only (checked for 2026-27; earlier seasons came back empty).",
    "``game_id`` is made of the date and both team ids. The site's own ``game_token`` differs on every request, so use "
    "it to open a game and never to join or store one. A game moved to another day gets another ``game_id``.",
    "One game page feeds laliganacional_game, laliganacional_periods, laliganacional_box_players, "
    "laliganacional_box_teams, laliganacional_pbp and laliganacional_shots: fetch it once with "
    "``return_parsed=False`` and hand it to the six parsers.",
    "A game, a table or a roster of another league or team than the one asked for raises an error. A table does not name "
    "its phase and group, so those two can't be checked.",
]

_TEAM = {
    "team_id": "The site's id of the team in this season.",
    "team": "Name of the team as the site writes it.",
    "is_home": "Whether the row's team is the home team; null on rows that belong to neither team.",
}
#: Descriptions by column, for every table; :data:`LOCAL_BY` overrides one table's.
LOCAL: Dict[str, str] = {
    **_TEAM,
    "league": "The league: laliga (men) or lfb (women).",
    "game_id": "Date and both team ids, e.g. 20261203-112566-114607; joins the schedule and the tables of a game.",
    "season": "Season END year (2027 = 2026-27).",
    "game_date": "Local (Argentine) calendar date of the game.",
    "tipoff_local": "Scheduled start in Argentine local time, without a time zone; null while the site shows 00:00.",
    "venue": "Name of the arena where the game is played.",
    "home_club_id": "The site's id of the home club; home_team_id is its team of this season.",
    "home_team_id": "The site's id of the home team in this season.",
    "home_team": "Name of the home team as the site writes it.",
    "away_club_id": "The site's id of the away club; away_team_id is its team of this season.",
    "away_team_id": "The site's id of the away team in this season.",
    "away_team": "Name of the away team as the site writes it.",
    "home_score": "Points of the home team.",
    "away_score": "Points of the away team.",
    "home_coach": "Head coach of the home team, last name first.",
    "away_coach": "Head coach of the away team, last name first.",
    "tv_channels": "Broadcasters, joined with a semicolon; null when none is listed.",
    "game_token": "The site's token for the game page, to pass as game_token; a new one on every request, so no key.",
    "player_id": "The site's player id.",
    "player_name": "Player's name, last name first.",
    "jersey_number": "Shirt number as text (0 and 00 differ).",
    "is_starter": "Whether the player was in the starting five.",
    "minutes": "Minutes played, seconds as a fraction; five players' minutes added up for a team.",
    "points": "Points scored by the player in the game.",
    "fg2_made": "Two-point field goals made.",
    "fg2_attempted": "Two-point field goals attempted.",
    "fg3_made": "Three-point field goals made.",
    "fg3_attempted": "Three-point field goals attempted.",
    "ft_made": "Free throws made.",
    "ft_attempted": "Free throws attempted.",
    "offensive_rebounds": "Offensive rebounds.",
    "defensive_rebounds": "Defensive rebounds.",
    "rebounds": "Total rebounds.",
    "assists": "Assists credited to the player in the game.",
    "steals": "Steals credited to the player in the game.",
    "turnovers": "Turnovers committed by the player in the game.",
    "blocks": "Opponents' shots blocked by the player in the game.",
    "shots_blocked_against": "Own shots blocked by the opponent.",
    "fouls": "Fouls committed.",
    "fouls_drawn": "Opponents' fouls committed on the player in the game.",
    "efficiency": "The site's efficiency rating (valoración).",
    "plus_minus": "Point difference while the player was on the court.",
    "period": "Period number: 1 to 4 for quarters, 5 on for overtimes.",
    "clock": "Time left in the period as MM:SS.",
    "seconds_remaining": "Seconds left in the period.",
    "action_number": "The scoring software's number of the action; unique in a game, with gaps.",
    "shot_value": "Points the attempt is worth: 1, 2 or 3; null on rows that are no attempt.",
    "shot_made": "Whether the attempt went in; null on rows that are no attempt.",
    "phase_id": "The site's id of the phase.",
    "phase": "Phase name in Spanish, e.g. APERTURA | SERIE REGULAR.",
    "group_id": "The site's id of the group.",
    "group": "Group name in Spanish, e.g. CONFERENCIA NORTE.",
    "position": "Place in the table.",
    "club_id": "The site's id of the club; team_id is its team of this season.",
    "games": "Games the team has played in this table.",
    "wins": "Games the team has won in this table.",
    "losses": "Games the team has lost in this table.",
    "points_for": "Points the team has scored in all games of this table.",
    "points_against": "Points allowed.",
    "win_percentage": "Share of games won, in percent.",
}
#: Descriptions of a team's row, where LOCAL has the player's.
_TEAM_GAME = {
    "points": "Points scored by the team in the game.",
    "blocks": "Opponents' shots blocked by the team in the game.",
    "fouls_drawn": "Opponents' fouls committed on the team's players in the game.",
    "assists": "Assists credited to the team in the game.",
    "steals": "Steals credited to the team in the game.",
    "turnovers": "Turnovers committed by the team in the game.",
}
LOCAL_BY: Dict[str, Dict[str, str]] = {
    "box_teams": _TEAM_GAME,
    "schedule": {
        "game_id": "Date and both team ids, e.g. 20261203-112566-114607; joins the tables of a game. Null for a game "
        "without a date.",
        "home_score": "Points of the home team; null until the game has a score. The list has no status, so this may be "
        "a running score while a game is played.",
        "away_score": "Points of the away team; null until the game has a score, and like home_score otherwise.",
    },
    "periods": {
        "home_score": "Points the home team scored in the period.",
        "away_score": "Points the away team scored in the period.",
    },
    "standings": {"points": "Table points: two for a win, one for a loss."},
    "pbp": {
        "event_index": "Position of the play in the game, from 1, oldest first.",
        "clock": "Time left in the period as MM:SS; null on the rows that start or end a period or the game.",
        "seconds_remaining": "Seconds left in the period; null where clock is.",
        "wall_clock": "Local time of day as HH:MM:SS; only on the rows that start or end a period or the game.",
        "player_id": "The site's player id; null on team rows and on fouls of the bench.",
        "coach_id": "The site's id of the coach a bench foul is called on; null on every other row.",
        "event_type": "The site's Spanish code: CANASTA-2P (two-pointer made), TIRO2-FALLADO (missed), ASISTENCIA "
        "(assist), REBOTE-DEFENSIVO (defensive rebound), PERDIDA (turnover), FALTA-COMETIDA (foul) and others. The site's "
        "list has one to three fouls fewer than its box score in the games checked.",
        "points": "Points the play scored: 0 for a miss, null on rows that are no attempt.",
        "home_score": "Home score after a basket; null on other rows.",
        "away_score": "Away score after a basket; null on other rows.",
        "period": "Period number: 1 to 4 for quarters, 5 on for overtimes; null on the rows that start the game.",
    },
    "shots": {
        "shot_index": "Position of the attempt in the game, from 1, oldest first.",
        "action_number": "The action's number, the join to laliganacional_pbp; null when the site's plays and shots "
        "differ.",
        "clock": "Time left in the period as MM:SS; null when the site's plays and shots differ.",
        "seconds_remaining": "Seconds left in the period; null when the site's plays and shots differ.",
        "player_name": "Player's name, last name first; null when the site's plays and shots differ.",
        "shot_value": "Points the attempt is worth, 2 or 3.",
        "shot_made": "Whether the attempt went in.",
        "zone": "The site's code of the court zone, e.g. Z2-IZ (IZ = left, DE = right).",
        "x_percent": "Position along the court's length in percent of the site's chart; the home team shoots at the "
        "left basket and the away team at the right one, all game.",
        "y_percent": "Position across the court's width in percent of the site's chart, from the top.",
    },
}


class Bodies(HTTPAdapter):
    """Answers every request with one committed body."""

    def __init__(self, name: str) -> None:
        super().__init__()
        self.body = next(FIXTURES.glob(f"{name}.*.gz"))
        self.urls: List[str] = []

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:  # type: ignore[override]
        self.urls.append(str(request.url))
        resp = requests.Response()
        resp.status_code, resp._content = 200, gzip.decompress(self.body.read_bytes())
        resp.url, resp.request, resp.encoding = str(request.url), request, "utf-8"
        return resp


def record(name: str, path: str, **args: Any) -> Dict[str, Any]:
    """The raw record the runtime makes of a committed body."""
    session = requests.Session()
    session.mount("https://", Bodies(name))
    with mock.patch.object(R, "SESSION", session):
        return R._get(R.HOST + path.format(**args))


def fixture(short: str) -> Dict[str, Any]:
    """An endpoint's raw record for its example arguments."""
    path, args, name, _summary = ENDPOINTS[short]
    return record(name, path, **args)


def _endpoint(short: str) -> Dict[str, Any]:
    path, args, _name, summary = ENDPOINTS[short]
    return {
        "short": short,
        "summary": summary,
        "path": path,
        "path_params": [dict(param) for name, param in PARAMS.items() if f"{{{name}}}" in path],
        "example_args": dict(args),
        "parser": f"parse_laliganacional_{short}",
        "returns_schema": f"native/laliganacional/{short}",
    }


def main() -> None:
    assert set(ENDPOINTS) == set(P.SCHEMAS)
    doc = {
        "api": "laliganacional",
        "host": R.HOST,
        "name_pattern": "laliganacional_{short}",
        "module": "laliganacional",
        "parser_module": "basketball.laliganacional.laliganacional_parsers",
        "getter_module": "sportsdataverse.basketball.laliganacional.laliganacional_runtime",
        "qualifier": "",
        "passthrough_query": False,
        "parser_columns": False,
        "schema_prefix": "laliganacional_",
        "runtime_imports": ["_get"],
        "docstring": {
            "example_import": True,
            "raw_doc": "the raw record (``dict``): ``{'rows': <rows, or a game's parts>, '_request': {...}}``",
            "raises": [
                "sportsdataverse.errors.NoDataError: the site has nothing for the request (HTTP 404, an empty list, "
                "a phase that is a bracket, a game that is not finished).",
                "sportsdataverse.errors.AssetFetchError: the fetch failed or the page is not the one asked for.",
                "ValueError: an unknown league, an id that is not an integer, or a malformed token.",
                "TypeError: a query in ``params``, or an unsupported keyword argument.",
            ],
            "notes": NOTES_TEXT,
            "see_also": [
                {"name": "La Liga Nacional", "url": R.HOST, "note": "the league site these wrappers read"},
                {
                    "name": "hoopR",
                    "url": "https://hoopR.sportsdataverse.org",
                    "note": "SportsDataverse men's basketball (R)",
                },
                {
                    "name": "wehoop",
                    "url": "https://wehoop.sportsdataverse.org",
                    "note": "SportsDataverse women's basketball (R)",
                },
            ],
        },
        "endpoints": [_endpoint(short) for short in ENDPOINTS],
    }
    write_yaml(ROOT / "tools/codegen/endpoints/laliganacional.yaml", doc)

    schema_dir = ROOT / "tools/codegen/schemas/native/laliganacional"
    rewrite_schema_dir(schema_dir)
    notes: Dict[str, Dict[str, str]] = {}
    for short in ENDPOINTS:
        cols = columns_from_frame(getattr(P, f"parse_laliganacional_{short}")(fixture(short)), [], leaf_fallback=False)
        words = {**LOCAL, **LOCAL_BY.get(short, {})}
        notes[f"laliganacional_{short}"] = {c["name"]: words[c["name"]] for c in cols}
        for col in cols:
            col["description"] = ""
        name = f"laliganacional_{short}"
        write_yaml(schema_dir / f"{short}.yaml", {"schema": name, "kind": "dataframe", "columns": cols})
    write_yaml(NOTES, notes)
    print(f"laliganacional: {len(ENDPOINTS)} endpoints, {sum(map(len, notes.values()))} descriptions -> {NOTES.name}")


if __name__ == "__main__":
    main()
