"""Write the ``plk`` endpoint YAML, returns schemas and column descriptions from the parsers and committed fixtures.

Offline: reads ``tests/fixtures/plk`` only. Outputs ``endpoints/plk.yaml``, ``schemas/native/plk/*.yaml`` and
``notes/plk_descriptions.yaml`` (the ``plk_*`` blocks of ``manual_column_descriptions.yaml``).

Run: ``python tools/codegen/gen_plk.py``, then ``python tools/codegen/generate.py``.
"""

from __future__ import annotations

import gzip
import json
from typing import Any, Dict, Tuple

from gen_soccer_common import ROOT, columns_from_frame, rewrite_schema_dir, write_yaml

from sportsdataverse.basketball.plk import plk_parsers as P
from sportsdataverse.basketball.plk.plk_runtime import HOST

FIXTURES = ROOT / "tests" / "fixtures" / "plk"
NOTES = ROOT / "tools" / "codegen" / "notes" / "plk_descriptions.yaml"

SEASON = {
    "name": "season",
    "type": "int",
    "required": True,
    "description": "Required. Season END year (2026 = 2025-26). The site lists 2004 (2003-04) on; an earlier year "
    "raises NoDataError. ``plk_runtime`` sends the site's own season id, so the example URL shows the year.",
}
GAME_ID = {
    "name": "game_id",
    "type": "int",
    "required": True,
    "description": "Required. The site's game id (``game_id`` in plk_games), e.g. 200474. The game must be finished.",
}
_SEASON_ARGS = {"season": 2026}
_GAME_ARGS = {"game_id": 200474}
_GAME_PATH = "/api/webpage/game/{game_id}"

#: short -> (path, fixture, summary)
ENDPOINTS: Dict[str, Tuple[str, str, str]] = {
    "games": (
        "/archiwum/{season}/terminarz",
        "games_2026",
        "A season's schedule and results: every league, Polish Cup and Supercup game, playoffs included (2003-04 on).",
    ),
    "standings": ("/archiwum/{season}/tabele", "standings_2026", "A season's league table (2004-05 on)."),
    "players": (
        "/archiwum/{season}/zawodnicy",
        "players_2026",
        "A season's players with club, birth date, height, nationality and positions (2003-04 on).",
    ),
    "game": (_GAME_PATH, "game_200474", "One game's header: teams, score, attendance, arena, coaches and referees."),
    "box_players": (_GAME_PATH, "game_200474", "One game's player box score (2003-04 on)."),
    "box_teams": (
        _GAME_PATH,
        "game_200474",
        "One game's team box score, with points by source from the end of 2019-20.",
    ),
    "pbp": (_GAME_PATH, "game_200474", "One game's play-by-play, one row per event (2005-06 on)."),
    "shots": (_GAME_PATH, "game_200474", "One game's field-goal attempts with court position (2012-13 on)."),
}

NOTES_TEXT = [
    "Unofficial and unsupported: these are the pages and the game route of the league's own site, plk.pl. The site "
    "has no robots.txt. ``plk_runtime`` spaces requests at least 1 s apart. Payloads are not redistributed as release "
    "assets.",
    "Coverage by season (END year): schedules, box scores and players from 2004; play-by-play from 2006, with quarter "
    "and clock from 2011; shot positions from 2013. Shots of 2013 to 2017 games are missing for the fourth quarter, or "
    "for every overtime when there is one, because the site files each period's shots one period late.",
    "The site's own play lists miss baskets in most games of 2006 and 2007 and in about one in twenty of 2008: there the "
    "points of plk_pbp add up to less than the final score. About one game in twenty is a few points off in 2011 and "
    "2012 as well.",
    "Before 2013 players can appear in the plays under another id than in the box score, without a name, or without "
    "an id. Team sums hold; sums by player can fall short.",
    "One game body feeds plk_game, plk_box_players, plk_box_teams, plk_pbp and plk_shots: fetch it once with "
    "``return_parsed=False`` and hand it to the five parsers.",
    "Club and arena phone numbers, e-mail and street addresses and the teams' hotel are dropped from every body.",
]

_TEAM = {
    "team_id": "The site's team id, stable across seasons and sponsor names; joins every plk table.",
    "team": "Team name of that season, sponsor included.",
    "is_home": "Whether the row's team is the home team; null on rows that belong to neither team, "
    "and on a few plays before 2012-13 whose team the site does not say.",
}
_PLAYER = {
    "player_id": "The site's player id, stable across seasons and clubs; joins plk_players. In plays it is null when the "
    "name fits no player of the game or more than one; before 2012-13 it can also differ from the box score's.",
    "player_name": "Player's first and last name; the initial and last name when the play names a player the game's "
    "roster does not list, null when it names nobody.",
}
_CLOCK = {
    "period": "Period number: 1 to 4 for quarters, 5 on for overtimes. Null before 2010-11, when plays carry none.",
    "clock": "Time left in the period as MM:SS. Null before 2010-11.",
    "seconds_remaining": "Seconds left in the period, with hundredths from 2017-18. Null before 2010-11.",
}
#: Descriptions by column, for every table; :data:`LOCAL_BY` overrides one table's.
LOCAL: Dict[str, str] = {
    **_TEAM,
    **_PLAYER,
    **_CLOCK,
    "game_id": "The site's game id, the key of every game wrapper.",
    "season": "Season END year (2026 = 2025-26).",
    "competition_id": "Competition: 2 = the league (PLK), 22 = Polish Cup, 29 = Supercup, 32 = All-Star Game.",
    "competition": "Competition name with its sponsor, in Polish.",
    "stage_id": "The site's id of the phase, e.g. 1 = regular season.",
    "stage": "Phase in Polish: Runda Zasadnicza (regular season), Ćwierćfinały (quarterfinals), Finał (final) ...",
    "round": "Round within the phase in Polish, e.g. 11 kolejka (round 11) or 2 mecz (game 2 of a series).",
    "game_number": "The league's game number within the season, zero-padded.",
    "game_date": "Local (Polish) calendar date of the game.",
    "tipoff_local": "Scheduled start in Polish local time, without a time zone.",
    "tipoff_utc": "Scheduled start in UTC.",
    "is_finished": "Whether the site marks the game as finished.",
    "home_team_id": "The site's team id of the home team.",
    "home_team": "Home team name of that season.",
    "away_team_id": "The site's team id of the away team.",
    "away_team": "Away team name of that season.",
    "home_score": "Final points of the home team.",
    "away_score": "Final points of the away team.",
    "period_scores": "Points by period as home:away, joined with a semicolon; overtimes can be missing.",
    "slug": "Last part of the page's URL on plk.pl.",
    "attendance": "Attendance; null when the site has 0 (unknown or closed doors).",
    "venue_id": "The site's arena id.",
    "venue": "Name of the arena where the game is played.",
    "venue_city": "City of the arena.",
    "home_coaches": "Home team's coaches, head coach first, joined with a semicolon.",
    "away_coaches": "Away team's coaches, head coach first, joined with a semicolon.",
    "referees": "Names of the referees, joined with a semicolon.",
    "position": "Place in the league table.",
    "games": "Games the team has played in this table.",
    "wins": "Games the team has won in this table.",
    "losses": "Games the team has lost in this table.",
    "home_wins": "Home games won.",
    "home_losses": "Home games lost.",
    "away_wins": "Away games won.",
    "away_losses": "Away games lost.",
    "points_for": "Points scored over the season.",
    "points_against": "Points allowed over the season.",
    "points_for_average": "Points scored per game.",
    "points_against_average": "Points allowed per game.",
    "points_for_max": "Most points scored in one game.",
    "points_against_max": "Most points allowed in one game.",
    "points_ratio": "Points scored divided by points allowed.",
    "first_name": "Player's first name.",
    "last_name": "Player's last name.",
    "birth_date": "Player's date of birth, as the league publishes it.",
    "height_cm": "Player's height in centimeters; null when the site has none.",
    "nationality": "Country of the player's passport for the league, in Polish.",
    "positions": "Playing positions in Polish, joined with a semicolon.",
    "has_left_league": "Whether the player left the league during the season.",
    "photo_url": "URL of the player's photo.",
    "jersey_number": "Shirt number as text (0 and 00 differ).",
    "is_starter": "Whether the player was in the starting five; null when the site marks no starter of the team.",
    "seconds_played": "Time on court in seconds; the sum over the players on a team row.",
    "points": "Points scored by the player in the game.",
    "two_points_made": "Two-point field goals made.",
    "two_points_attempted": "Two-point field goals attempted.",
    "three_points_made": "Three-point field goals made.",
    "three_points_attempted": "Three-point field goals attempted.",
    "field_goals_made": "Field goals made, twos and threes.",
    "field_goals_attempted": "Field goals attempted, twos and threes.",
    "free_throws_made": "Free throws made.",
    "free_throws_attempted": "Free throws attempted.",
    "offensive_rebounds": "Offensive rebounds.",
    "defensive_rebounds": "Defensive rebounds.",
    "rebounds": "Offensive and defensive rebounds together.",
    "assists": "Assists credited.",
    "turnovers": "Turnovers committed.",
    "steals": "Steals credited.",
    "blocks": "Opponents' shots blocked by the player in the game.",
    "blocks_received": "Own shots blocked by the opponent; 0 before 2007-08, when it was not scored.",
    "personal_fouls": "Personal fouls committed.",
    "fouls_drawn": "Fouls drawn; 0 before 2007-08, when it was not scored.",
    "technical_fouls": "Technical fouls; 0 before 2017-18, when they were not scored.",
    "unsportsmanlike_fouls": "Unsportsmanlike fouls; 0 before 2017-18, when they were not scored.",
    "disqualifying_fouls": "Disqualifying fouls; 0 before 2017-18, when they were not scored.",
    "plus_minus": "Points scored minus points allowed while on court, as the site reports it; null before "
    "2010-11 and in a few games of 2010-11 and 2011-12, where the site has none.",
    "evaluation": "The league's evaluation index (EVAL).",
    "team_offensive_rebounds": "Offensive rebounds credited to the team rather than to a player; 0 in most seasons before 2010-11, "
    "when they were not scored.",
    "team_defensive_rebounds": "Defensive rebounds credited to the team rather than to a player.",
    "team_turnovers": "Turnovers charged to the team rather than to a player.",
    "points_from_turnovers": "Points scored after opponent turnovers.",
    "points_in_the_paint": "Points scored in the paint.",
    "points_in_the_paint_made": "Field goals made in the paint.",
    "points_in_the_paint_attempted": "Field goals attempted in the paint.",
    "second_chance_points": "Points scored after offensive rebounds.",
    "fast_break_points": "Points scored on fast breaks.",
    "bench_points": "Points scored by players who did not start.",
    "biggest_lead": "Largest lead in points.",
    "biggest_scoring_run": "Longest run of unanswered points.",
    "lead_changes": "Lead changes in the game.",
    "times_level": "Times the score was level.",
    "seconds_leading": "Seconds the team was ahead.",
    "event_index": "Row number in playing order, from 1; with game_id it identifies the row.",
    "event_number": "The site's play number. One 2012-13 to 2016-17 play can fill several rows (see event_part).",
    "event_part": "Position of the event within its play, from 1.",
    "action_number": "The scoring software's action number; joins plk_shots from 2017-18.",
    "event_type": "Event in English: shot, free_throw, offensive_rebound, defensive_rebound, team_rebound, assist, "
    "steal, block, block_received, turnover, foul, foul_drawn, substitution_in, substitution_out, timeout, jump_ball, "
    "starter, game_start, game_end, period_start, period_end, cancellation or other.",
    "event_text": "The site's own Polish text of the event, without the player's name.",
    "shot_value": "Points the attempt is worth: 1, 2 or 3; null when the row is not an attempt.",
    "shot_made": "Whether the attempt went in; null when the row is not an attempt.",
    "is_canceled": "Whether the scorers took the play back; true on the cancellation too. Before 2012-13 only.",
    "shot_index": "Row number within the game, from 1.",
    "x": "Horizontal position: 0-100 along the court from 2017-18, pixels before; null when not placed.",
    "y": "Vertical position: 0-100 across the court from 2017-18, pixels before; null when not placed.",
    "side": "Half of the court the shot was taken in, left or right, from x; null before 2017-18.",
    "coordinate_system": "court_percent (whole court, 0-100, from 2017-18) or half_court_pixels (one basket near "
    "x 750, y 150, 2012-13 to 2016-17).",
}
LOCAL_BY: Dict[str, Dict[str, str]] = {
    "box_teams": {
        "points": "Points scored by the team in the game.",
        "blocks": "Opponents' shots blocked by the team in the game.",
        "plus_minus": "Sum of the players' plus-minus: five times the final margin; null where the players have none.",
    },
    "standings": {"points": "League points: 2 for a win, 1 for a loss."},
    "pbp": {
        "points": "Points the event scored; 0 on a miss, null on a canceled attempt and on other events.",
        "home_score": "Home score after the basket; null on rows that do not change the score.",
        "away_score": "Away score after the basket; null on rows that do not change the score.",
    },
    "shots": {
        "action_number": "The scoring software's action number, the join to plk_pbp; null before 2017-18.",
        "event_text": "The play's Polish text (shot type); null when no play matches the shot.",
        "shot_value": "Points the attempt is worth, 2 or 3; null when no play matches the shot.",
        "shot_made": "Whether the attempt went in; null when no play matches the shot.",
    },
}


def fixture(name: str) -> Dict[str, Any]:
    """A committed body, as the runtime returns it."""
    with gzip.open(FIXTURES / f"{name}.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _endpoint(short: str) -> Dict[str, Any]:
    path, _fix, summary = ENDPOINTS[short]
    by_season = "{season}" in path
    return {
        "short": short,
        "summary": summary,
        "path": path,
        "path_params": [dict(SEASON if by_season else GAME_ID)],
        "example_args": dict(_SEASON_ARGS if by_season else _GAME_ARGS),
        "parser": f"parse_plk_{short}",
        "returns_schema": f"native/plk/{short}",
    }


def main() -> None:
    assert set(ENDPOINTS) == set(P.SCHEMAS)
    doc = {
        "api": "plk",
        "host": HOST,
        "name_pattern": "plk_{short}",
        "module": "plk",
        "parser_module": "basketball.plk.plk_parsers",
        "getter_module": "sportsdataverse.basketball.plk.plk_runtime",
        "qualifier": "",
        "passthrough_query": False,
        "parser_columns": False,
        "schema_prefix": "plk_",
        "runtime_imports": ["_get"],
        "docstring": {
            "example_import": True,
            "raw_doc": "the raw record (``dict``): ``{'rows': <games, table rows, players or the game object>, "
            "'_request': {...}}``",
            "raises": [
                "sportsdataverse.errors.NoDataError: the site has nothing for the request (HTTP 404, a season before "
                "2003-04, a page that lists nothing).",
                "sportsdataverse.errors.AssetFetchError: the fetch failed or the answer is not the one asked for (a "
                "page for another season, another game, a game that is not finished, an unreadable body).",
                "ValueError: a season or game id that is not an integer.",
                "TypeError: a query in ``params``, or an unsupported keyword argument.",
            ],
            "notes": NOTES_TEXT,
            "see_also": [
                {"name": "PLK", "url": "https://plk.pl", "note": "the league site these wrappers read"},
                {
                    "name": "hoopR",
                    "url": "https://hoopR.sportsdataverse.org",
                    "note": "SportsDataverse men's basketball (R)",
                },
            ],
        },
        "endpoints": [_endpoint(short) for short in ENDPOINTS],
    }
    write_yaml(ROOT / "tools/codegen/endpoints/plk.yaml", doc)

    schema_dir = ROOT / "tools/codegen/schemas/native/plk"
    rewrite_schema_dir(schema_dir)
    notes: Dict[str, Dict[str, str]] = {}
    for short, (_path, fix, _summary) in ENDPOINTS.items():
        cols = columns_from_frame(getattr(P, f"parse_plk_{short}")(fixture(fix)), [], leaf_fallback=False)
        notes[f"plk_{short}"] = {c["name"]: {**LOCAL, **LOCAL_BY.get(short, {})}[c["name"]] for c in cols}
        for col in cols:
            col["description"] = ""
        write_yaml(schema_dir / f"{short}.yaml", {"schema": f"plk_{short}", "kind": "dataframe", "columns": cols})
    write_yaml(NOTES, notes)
    print(f"plk: {len(ENDPOINTS)} endpoints, {sum(map(len, notes.values()))} descriptions -> {NOTES.name}")


if __name__ == "__main__":
    main()
