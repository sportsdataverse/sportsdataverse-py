"""Write the ``kls`` endpoint YAML, returns schemas and column descriptions from the parsers and fixtures.

Offline: reads ``tests/fixtures/kls`` only, through the shipped runtime. Outputs ``endpoints/kls.yaml``,
``schemas/native/kls/*.yaml`` and ``notes/kls_descriptions.yaml`` (the ``kls_*`` blocks of
``manual_column_descriptions.yaml``).

Run: ``python tools/codegen/gen_kls.py``, then ``python tools/codegen/generate.py``.
"""

from __future__ import annotations

import gzip
from typing import Any, Dict, List
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import requests
from gen_soccer_common import ROOT, columns_from_frame, rewrite_schema_dir, write_yaml
from requests.adapters import HTTPAdapter

from sportsdataverse.basketball.kls import kls_parsers as P
from sportsdataverse.basketball.kls import kls_runtime as R

FIXTURES = ROOT / "tests" / "fixtures" / "kls"
NOTES = ROOT / "tools" / "codegen" / "notes" / "kls_descriptions.yaml"

GAME = "2026-2-10"
_ID = {"required": True, "type": "int"}
PARAMS: Dict[str, Dict[str, Any]] = {
    "season": {
        "name": "season",
        **_ID,
        "description": "Season END year (2026 = 2025-26). The first season on the site is 2024.",
    },
    "game_id": {
        "name": "game_id",
        "type": "str",
        "required": True,
        "description": "``game_id`` of ``kls_schedule``: END year, phase and game number, e.g. ``2026-2-10``.",
    },
    "phase": {
        "name": "phase",
        "type": "int",
        "default": R.REGULAR,
        "choices": [R.REGULAR, R.PLAYOFFS],
        "description": "``1`` for the regular season, ``2`` for the playoffs.",
    },
    "team_id": {"name": "team_id", **_ID, "description": "The team's id in that season and phase."},
    "player_id": {"name": "player_id", **_ID, "description": "The player's id in that season and phase."},
}
_BOX = "/{game_id}/box.php"
_TEAM_PAGE = "/{season}/{phase}/{team_id}/tim_podaci.php"
_TEAM_ARGS = {"season": 2026, "phase": 2, "team_id": 5}

#: short -> (path, example arguments, summary).
ENDPOINTS: Dict[str, Any] = {
    "schedule": (
        "/{season}/rezultati.php",
        {"season": 2026},
        "Every game of a season, played or not: regular season and playoffs.",
    ),
    "game": (_BOX, {"game_id": GAME}, "One game: teams, final score, attendance and officials."),
    "periods": (_BOX, {"game_id": GAME}, "Points by period of one game."),
    "box_players": (_BOX, {"game_id": GAME}, "Box score of one game by player."),
    "box_teams": (_BOX, {"game_id": GAME}, "Box score of one game by team."),
    "pbp": (
        "/{game_id}/play_by_play.php",
        {"game_id": GAME},
        "Play-by-play of one game, with players and the court zone of each shot.",
    ),
    "standings": ("/{season}/tabela.php", {"season": 2027}, "The regular season's table."),
    "team_games": (_TEAM_PAGE, _TEAM_ARGS, "One team's totals in each game of a season's phase."),
    "player_season_stats": (_TEAM_PAGE, _TEAM_ARGS, "Season totals of one team's players in a season's phase."),
    "player_games": (
        "/{season}/{phase}/{player_id}/igrac_stat.php",
        {"season": 2026, "phase": 2, "player_id": 25},
        "One player's line in each game of a season's phase.",
    ),
}

NOTES_TEXT = [
    "Unofficial and unsupported: these are the pages kss-live.com serves to the league's own site, kls.rs. The "
    "robots.txt of kss-live.com asks automated clients to stay out. "
    "``kls_runtime`` spaces requests at least 1 s apart. Payloads are not redistributed as release assets.",
    "``game_id`` is unique over all seasons. ``team_id`` and ``player_id`` are not: the site numbers teams and players "
    "anew in each season and in each phase, so join them on ``season`` and ``phase`` too. Only names carry a player or "
    "a team from one season or phase to the next, and team names change with their sponsors.",
    "A team's or a player's page has the name but not the id asked for, so ``kls_team_games``, "
    "``kls_player_season_stats`` and ``kls_player_games`` cannot check that it is the right one: compare the name.",
    "Seasons 2024 (2023-24) on. Five or six clubs a season, Partizan among them, are in the playoffs only.",
    "The site has no list of the playoff games: ``kls_schedule`` opens their box score pages one after the other, so a "
    "whole season takes two requests plus one a playoff game (12 to 15 so far) plus two. The site gives no date for "
    "them.",
    "The plays have no clock, only the minute of the game each play falls in. There are no shot coordinates, only the "
    "number of the court zone.",
    "``kls_pbp`` takes two requests, because only the box score has the players' ids. Fetch it once with "
    "``return_parsed=False`` and hand the record to the parsers of kls_game, kls_periods, kls_box_players, "
    "kls_box_teams and kls_pbp. In the same way one team page feeds kls_team_games and kls_player_season_stats.",
    "The site shows no 2026 (2025-26) table: that address holds the next season's teams, so ``kls_standings`` raises "
    "``AssetFetchError`` (seen on 2026-12-26).",
]

_NOT_LASTING = "numbered anew in each season and phase, so join on season and phase too."
#: Descriptions by column, for every table; :data:`LOCAL_BY` overrides one table's.
LOCAL: Dict[str, str] = {
    "game_id": "END year, phase and the site's game number, e.g. 2026-2-10; unique over all seasons.",
    "season": "Season END year (2026 = 2025-26).",
    "phase": "1 for the regular season, 2 for the playoffs.",
    "game_number": "The site's number of the game; it starts at 1 in each season and phase.",
    "round": "Round (kolo) of the regular season; null in the playoffs.",
    "game_date": "Local (Serbian) calendar date of the game; null for a postponed game "
    "without a new date, and in the playoffs, for which the site gives none.",
    "tipoff_local": "Scheduled start in Serbian local time, without a time zone; null while the site gives no hour, "
    "and in the playoffs.",
    "is_postponed": "Whether the calendar shows the game as postponed (odloženo), without a new date; null in the "
    "playoffs, which have no calendar.",
    "home_team_id": f"The site's id of the home team, {_NOT_LASTING}",
    "home_team": "Home team name as the site writes it, in capitals and with the sponsor.",
    "away_team_id": f"The site's id of the away team, {_NOT_LASTING}",
    "away_team": "Away team name as the site writes it, in capitals and with the sponsor.",
    "home_score": "Points of the home team.",
    "away_score": "Points of the away team.",
    "status": "final, or awarded for a result without a played game (such a game has no box score and no plays).",
    "attendance": "Number of spectators; 0 when the site has none.",
    "officials": "The referees, last name first, joined with a semicolon.",
    "delegate": "The league's delegate (commissioner) at the game, last name first.",
    "period": "Period number: 1 to 4 for quarters, 5 for overtime.",
    "team_id": f"The site's id of the team, {_NOT_LASTING}",
    "team": "Team name as the site writes it, in capitals and with the sponsor.",
    "is_home": "Whether the row's team is the home team; null on rows that belong to neither team.",
    "player_id": f"The site's id of the player, {_NOT_LASTING}",
    "player_name": "Player's name as the site writes it, last name first.",
    "jersey_number": "Shirt number as text.",
    "is_starter": "Whether the player was in the starting five.",
    "minutes": "Minutes played, whole; five players' minutes added up for a team.",
    "points": "Points scored by the player in the game.",
    "fg2_made": "Two-point field goals made.",
    "fg2_attempted": "Two-point field goals attempted.",
    "fg3_made": "Three-point field goals made.",
    "fg3_attempted": "Three-point field goals attempted.",
    "ft_made": "Free throws made.",
    "ft_attempted": "Free throws attempted.",
    "offensive_rebounds": "Offensive rebounds by players; team rebounds are in the plays only.",
    "defensive_rebounds": "Defensive rebounds by players; team rebounds are in the plays only.",
    "assists": "Assists credited to the player in the game.",
    "steals": "Steals credited to the player in the game.",
    "turnovers": "Turnovers committed by the player in the game.",
    "blocks": "Opponents' shots blocked by the player in the game.",
    "shots_blocked_against": "Own shots blocked by the opponent.",
    "fouls": "Fouls committed, a player's technical fouls included.",
    "fouls_drawn": "Opponents' fouls committed on the player in the game.",
    "efficiency": "The site's efficiency index (Ind.).",
    "games": "Games the team has played in this table.",
    "matchup": "The two teams' three-letter codes, home team first, e.g. PAR-SLO.",
    "position": "Place in the table.",
    "wins": "Games the team has won in this table.",
    "losses": "Games the team has lost in this table.",
    "points_for": "Points the team has scored in all games of this table.",
    "points_against": "Points allowed.",
    "event_index": "Position of the play in the game, from 1, oldest first.",
    "minute": "Minute of the game the play falls in, from 1 (41 to 45 is the first overtime). 0 for the starters. A "
    "substitution in a break has the last minute played. Null on the rows that start or end a period or the game.",
    "event_type": "Kind of play: field_goal_made, field_goal_missed, free_throw_made, free_throw_missed, "
    "offensive_rebound, defensive_rebound, assist, steal, turnover, block, foul, technical_foul, bench_technical_foul, "
    "substitution, timeout, starter, game_start, period_end or game_end.",
    "description": "The site's own words, in Serbian.",
    "other_player_id": "The second player's id: who was fouled, whose shot was blocked, or who left the court; "
    f"{_NOT_LASTING}",
    "other_player_name": "The second player's name, last name first.",
    "other_jersey_number": "The second player's shirt number as text.",
    "shot_value": "Points the attempt is worth: 1, 2 or 3; null on rows that are no attempt.",
    "shot_made": "Whether the attempt went in; null on rows that are no attempt.",
    "shot_zone": "The site's number (1 to 6) of the court zone a field goal was tried from. The site has no key to "
    "the numbers; about 85% of the two-pointers in 30 games are from 5, and no three-pointer is. In a "
    "2023-24 game all two-pointers are from 5 and all but one of the threes from 1, which looks like a default.",
    "turnover_type": "The site's Serbian word for the turnover, e.g. koraci (traveling) or loše dodavanje (bad pass).",
    "player": "Player's name, last name first, with the team in brackets.",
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
#: The same for a player's season line.
_PLAYER_SEASON = {
    "points": "Points scored by the player over the season's phase.",
    "blocks": "Opponents' shots blocked by the player over the season's phase.",
    "fouls_drawn": "Opponents' fouls committed on the player over the season's phase.",
    "assists": "Assists credited to the player over the season's phase.",
    "steals": "Steals credited to the player over the season's phase.",
    "turnovers": "Turnovers committed by the player over the season's phase.",
    "games": "Games played by the player over the season's phase.",
}
LOCAL_BY: Dict[str, Dict[str, str]] = {
    "box_teams": _TEAM_GAME,
    "team_games": _TEAM_GAME,
    "schedule": {
        "home_score": "Points of the home team; null until the game is played. While a regular-season game is played it "
        "may be the running score.",
        "away_score": "Points of the away team; null until the game is played. While a regular-season game is played it "
        "may be the running score.",
    },
    "periods": {
        "home_score": "Points the home team scored in the period.",
        "away_score": "Points the away team scored in the period.",
        "period": "Period number: 1 to 4 for quarters, 5 for overtime (the site has one column for it).",
    },
    "standings": {"points": "Table points: two for a win, one for a loss."},
    "pbp": {
        "period": "Period number: 1 to 4 for quarters, 5 on for overtimes.",
        "player_id": f"The site's id of the player, {_NOT_LASTING} Null on team rows.",
        "points": "Points the play scored: 0 for a miss, null on rows that are no attempt.",
        "home_score": "Home score after the play; null on the rows that start or end a period or the game.",
        "away_score": "Away score after the play; null on the rows that start or end a period or the game.",
    },
    "player_season_stats": {**_PLAYER_SEASON, "minutes": "Minutes played, whole."},
    "player_games": {"minutes": "Minutes played, whole."},
}


class Pages(HTTPAdapter):
    """Answers with the committed page of an address; a box score that is not committed is no game of the season."""

    def __init__(self) -> None:
        super().__init__()
        self.urls: List[str] = []

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:  # type: ignore[override]
        url = urlsplit(str(request.url))
        self.urls.append(str(request.url))
        query = {key: values[0] for key, values in parse_qs(url.query).items()}
        name = "_".join([url.path.split("/")[1], url.path.split("/")[-1].removesuffix(".php"), *query.values()])
        page = FIXTURES / f"{name}.html.gz"
        if not page.exists():
            assert "_box_" in name, f"no committed page for {request.url}"
            page = FIXTURES / "no_such_game.html.gz"
        resp = requests.Response()
        resp.status_code, resp._content = 200, gzip.decompress(page.read_bytes())
        resp.url, resp.request, resp.encoding = str(request.url), request, "utf-8"
        return resp


def record(path: str, **args: Any) -> Dict[str, Any]:
    """The raw record the runtime makes of the committed pages."""
    session = requests.Session()
    session.mount("https://", Pages())
    with mock.patch.object(R, "SESSION", session):
        return R._get(R.HOST + path.format(**args))


def fixture(short: str) -> Dict[str, Any]:
    """An endpoint's raw record for its example arguments."""
    path, args, _summary = ENDPOINTS[short]
    return record(path, **args)


def _endpoint(short: str) -> Dict[str, Any]:
    path, args, summary = ENDPOINTS[short]
    return {
        "short": short,
        "summary": summary,
        "path": path,
        "path_params": [dict(param) for name, param in PARAMS.items() if f"{{{name}}}" in path],
        "example_args": dict(args),
        "parser": f"parse_kls_{short}",
        "returns_schema": f"native/kls/{short}",
    }


def main() -> None:
    assert set(ENDPOINTS) == set(P.SCHEMAS)
    doc = {
        "api": "kls",
        "host": R.HOST,
        "name_pattern": "kls_{short}",
        "module": "kls",
        "parser_module": "basketball.kls.kls_parsers",
        "getter_module": "sportsdataverse.basketball.kls.kls_runtime",
        "qualifier": "",
        "passthrough_query": False,
        "parser_columns": False,
        "schema_prefix": "kls_",
        "runtime_imports": ["_get"],
        "docstring": {
            "example_import": True,
            "raw_doc": "the raw record (``dict``): ``{'rows': <rows, or a page's parts>, '_request': {...}}``",
            "raises": [
                "sportsdataverse.errors.NoDataError: the site has nothing for the request (HTTP 404, a game the season "
                "does not have, a game that has not been played).",
                "sportsdataverse.errors.AssetFetchError: the fetch failed, the page is not the one asked for, or the "
                "game has not ended.",
                "ValueError: a season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422).",
                "TypeError: a query in ``params``, or an unsupported keyword argument.",
            ],
            "notes": NOTES_TEXT,
            "see_also": [
                {"name": "Košarkaška liga Srbije", "url": "https://kls.rs", "note": "the league's own site"},
                {
                    "name": "hoopR",
                    "url": "https://hoopR.sportsdataverse.org",
                    "note": "SportsDataverse men's basketball (R)",
                },
            ],
        },
        "endpoints": [_endpoint(short) for short in ENDPOINTS],
    }
    write_yaml(ROOT / "tools/codegen/endpoints/kls.yaml", doc)

    schema_dir = ROOT / "tools/codegen/schemas/native/kls"
    rewrite_schema_dir(schema_dir)
    notes: Dict[str, Dict[str, str]] = {}
    for short in ENDPOINTS:
        cols = columns_from_frame(getattr(P, f"parse_kls_{short}")(fixture(short)), [], leaf_fallback=False)
        words = {**LOCAL, **LOCAL_BY.get(short, {})}
        notes[f"kls_{short}"] = {c["name"]: words[c["name"]] for c in cols}
        for col in cols:
            col["description"] = ""
        write_yaml(schema_dir / f"{short}.yaml", {"schema": f"kls_{short}", "kind": "dataframe", "columns": cols})
    write_yaml(NOTES, notes)
    print(f"kls: {len(ENDPOINTS)} endpoints, {sum(map(len, notes.values()))} descriptions -> {NOTES.name}")


if __name__ == "__main__":
    main()
