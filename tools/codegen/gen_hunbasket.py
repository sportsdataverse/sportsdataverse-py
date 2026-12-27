"""Generate the ``hunbasket`` flat-API endpoint YAML + returns-schemas (Hungary's NB I/A, men and women).

Idempotent: same tables -> byte-identical output. The site has no published API, so :data:`ENDPOINTS` and
:data:`COLUMNS` below are the source of truth, and the columns and dtypes come from the parsers' own fixed specs
(``hunbasket_parsers.SPECS``). Emits:

* ``tools/codegen/endpoints/hunbasket.yaml`` -- one wrapper per frame. One page feeds several frames (the match page
  feeds ``game``, ``periods``, ``box_players`` and ``box_teams``; the player page ``player`` and ``player_career``).
* ``tools/codegen/schemas/native/hunbasket/<short>.yaml`` -- one returns-schema per wrapper, ``description: ''``.
* ``tools/codegen/notes/hunbasket_descriptions.yaml`` -- ``{hunbasket_<short>: {column: text}}``, the block for
  ``manual_column_descriptions.yaml``. A missing or unused description stops the run.

Run: ``python tools/codegen/gen_hunbasket.py``
"""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

import polars as pl

from sportsdataverse.basketball.hunbasket import hunbasket_parsers as P
from sportsdataverse.basketball.hunbasket.hunbasket_runtime import HOST

if __package__:
    from .gen_soccer_common import ROOT, columns_from_frame, rewrite_schema_dir, write_yaml
else:
    from gen_soccer_common import ROOT, columns_from_frame, rewrite_schema_dir, write_yaml

SEASON = {
    "name": "season",
    "type": "int",
    "required": True,
    "description": "Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``).",
}
GAME = {
    "name": "game_code",
    "type": "str",
    "required": True,
    "description": (
        "Required. The site's game key, e.g. ``hun_123069`` or ``whun_ply_12``; ``game_code`` in hunbasket_schedule. "
        "It carries the league, so no ``league`` argument is needed. In older seasons a code can come back in "
        "another season, so pass the game's own ``season``. The site has no box score for the 12 playoff games of "
        "2009-10 with a regular-season code (``hun_815`` to ``hun_826``): only hunbasket_schedule has them."
    ),
}
TEAM = {
    "name": "team_id",
    "type": "int",
    "required": True,
    "description": "Required. The site's club id, e.g. 9003 (Körmend); ``home_team_id`` in hunbasket_schedule.",
}
PLAYER = {
    "name": "player_id",
    "type": "str",
    "required": True,
    "description": "Required. The site's player id, a letter and digits, e.g. ``A53266``; in hunbasket_box_players.",
}
LEAGUE = {
    "name": "league",
    "query_key": "league",
    "type": "str",
    "default": "hun",
    "choices": ["hun", "whun"],
    "description": "League: ``hun`` (men's NB I/A) or ``whun`` (women's NB I/A).",
}


def _stage(default: str) -> Dict[str, Any]:
    return {
        "name": "stage",
        "query_key": "stage",
        "type": "str",
        "description": f"Stage code from hunbasket_stages, e.g. ``hun_ply`` (playoffs). {default}",
    }


_S26 = {"season": 2026}
_G26 = {"season": 2026, "game_code": "hun_123069"}
_P26 = {"season": 2026, "player_id": "A53266"}
_EVERY = "Default: every league stage, one request each plus one for the list."
_REGULAR = "Default: the regular season."
#: short -> (route, path parameters, query parameters, example, summary)
ENDPOINTS: Dict[str, Tuple[str, List[Dict[str, Any]], List[Dict[str, Any]], Dict[str, Any], str]] = {
    "stages": (
        "/menetrend/{season}",
        [SEASON],
        [LEAGUE],
        _S26,
        "Stages the site lists for one season: regular season, second phase, playoffs, relegation round, cups.",
    ),
    "schedule": (
        "/menetrend-teljes/{season}",
        [SEASON],
        [LEAGUE, _stage(_EVERY)],
        _S26,
        "Every game of one season, played and unplayed, with clubs, score, arena and officials. Without ``stage``, a "
        "game that a later stage lists again comes once, with the stage that has its date.",
    ),
    "standings": (
        "/tabella/{season}",
        [SEASON],
        [LEAGUE, _stage(_REGULAR)],
        _S26,
        "Standings table of one stage of one season.",
    ),
    "game": (
        "/merkozes/{season}/{game_code}",
        [SEASON, GAME],
        [],
        _G26,
        "Header of one finished game: round, date, clubs, final score, arena and officials.",
    ),
    "periods": (
        "/merkozes/{season}/{game_code}",
        [SEASON, GAME],
        [],
        _G26,
        "Points of each quarter and overtime of one finished game.",
    ),
    "box_players": (
        "/merkozes/{season}/{game_code}",
        [SEASON, GAME],
        [],
        _G26,
        "Player box score of one finished game.",
    ),
    "box_teams": (
        "/merkozes/{season}/{game_code}",
        [SEASON, GAME],
        [],
        _G26,
        "Team totals of one finished game.",
    ),
    "pbp": (
        "/merkozes-esemenylista/{season}/{game_code}",
        [SEASON, GAME],
        [],
        _G26,
        "Play-by-play of one finished game with the running score (2017-18 onward).",
    ),
    "shots": (
        "/dobasterkep/{season}/{game_code}",
        [SEASON, GAME],
        [],
        _G26,
        "Field-goal attempts of one finished game with court positions (2021-22 onward).",
    ),
    "roster": (
        "/csapat/{season}/{team_id}",
        [SEASON, TEAM],
        [LEAGUE],
        {"season": 2026, "team_id": 9003},
        "Roster of one club in one season.",
    ),
    "player": (
        "/jatekos/{season}/{player_id}",
        [SEASON, PLAYER],
        [LEAGUE],
        _P26,
        "Profile of one player: club, position, height, birth year and nationality.",
    ),
    "player_career": (
        "/jatekos/{season}/{player_id}",
        [SEASON, PLAYER],
        [LEAGUE],
        _P26,
        "Season-by-season totals of one player, by club and part of the season. Empty for a player without statistics.",
    ),
}

_BLANK = "Null when the site leaves it blank."
#: Column -> description, for every frame that has the column (:data:`COLUMNS_BY` wins).
COLUMNS: Dict[str, str] = {
    "season": "Season END year (2026 = 2025-26).",
    "league": "League asked for: hun (men's NB I/A) or whun (women's NB I/A).",
    "stage": "Stage code: hun / whun is the regular season; a suffix names the part (_ply playoffs, _plo relegation).",
    "game_code": "The site's game key, e.g. hun_123069; unique together with season.",
    "game_no": "Number inside game_code. In older seasons a number can come back in another season or stage.",
    "round": "Round number, or the playoff round in Hungarian (Negyeddöntő, Elődöntő, Döntő). Null when not printed.",
    "date": "Date of the game in Hungary. Null when the site has none, as for some games between 2008-09 and 2012-13.",
    "time": "Tip-off as HH:MM, local time in Hungary.",
    "home_team_id": "Club id of the home club, the same in every season.",
    "home_team": "Name of the home club as this page prints it; join on the id, the schedule and the game page can differ.",
    "home_score": "Points of the home club.",
    "away_team_id": "Club id of the away club, the same in every season.",
    "away_team": "Name of the away club as this page prints it; join on the id, the schedule and the game page can differ.",
    "away_score": "Points of the away club.",
    "venue": f"Arena name. {_BLANK}",
    "referees": f"Referees, separated by semicolons. {_BLANK}",
    "commissioner": f"Game commissioner (Ellenőr). {_BLANK}",
    "side": "Which club the row belongs to: home or away.",
    "team_id": "Club id, the same in every season; join on it, not on the name.",
    "team": "Club name that season.",
    "player_id": "The site's player id, a letter and digits (A53266), the same in every season.",
    "player_name": "Player name as the site prints it, family name first.",
    "jersey": f"Shirt number as text (0 and 00 differ). {_BLANK}",
    "points": "Points scored, from field goals and free throws.",
    "minutes": "Minutes played, whole minutes.",
    "close_made": "Close two-pointers made (közeli). In 2026-27 it seems to hold all two-pointers: the mid-range columns are 0.",
    "close_att": "Close two-pointers attempted (közeli). In 2026-27 it seems to hold all two-pointers: the mid-range columns are 0.",
    "close_pct": "Close two-point percentage, 0-100; 0 when there was no attempt.",
    "mid_made": "Mid-range two-pointers made (középtávoli). In 2026-27 always 0 so far; see close_made.",
    "mid_att": "Mid-range two-pointers attempted (középtávoli). In 2026-27 always 0 so far; see close_att.",
    "mid_pct": "Mid-range percentage, 0-100; 0 when there was no attempt.",
    "fg2_made": "Two-pointers made.",
    "fg2_att": "Two-pointers attempted.",
    "fg2_pct": "Two-point percentage, 0-100; 0 when there was no attempt.",
    "fg3_made": "Three-pointers made.",
    "fg3_att": "Three-pointers attempted.",
    "fg3_pct": "Three-point percentage, 0-100; 0 when there was no attempt.",
    "ft_made": "Free throws made.",
    "ft_att": "Free throws attempted.",
    "ft_pct": "Free-throw percentage, 0-100; 0 when there was no attempt.",
    "reb_def": "Defensive rebounds.",
    "reb_off": "Offensive rebounds.",
    "reb_tot": "Total rebounds.",
    "steals": "Steals (labdaszerzés).",
    "turnovers": "Turnovers (eladott labda).",
    "fouls": "Fouls committed.",
    "fouls_drawn": "Fouls drawn (kiharcolt fault).",
    "assists": "Assists (gólpassz).",
    "blocks": "Opponent shots blocked.",
    "blocks_against": "Own shots blocked by an opponent.",
    "valuation": "Valuation (VAL), the site's single-number rating of the box score line.",
    "off_rtg": "Offensive rating as the site computes it; 0 in older seasons, where it is not computed.",
    "def_rtg": "Defensive rating as the site computes it; 0 in older seasons, where it is not computed.",
    "ts_pct": "True shooting percentage as the site prints it (TS%); 0 where it is not computed.",
    "efg_pct": "Effective field-goal percentage as the site prints it (ES%); 0 where it is not computed.",
    "period": "Period: 1-4 are the quarters, 5 and up the overtimes. Null, with a warning, where the site contradicts itself.",
    "play_no": "Order of the play in the game, from 1.",
    "clock": "Time gone in the period as MM:SS, counting up from 00:00. Null where the site prints an impossible time.",
    "seconds_elapsed": "Seconds gone in the period. Null where the site prints an impossible time.",
    "seconds_left": "Seconds left in the period (10-minute quarters, 5-minute overtimes).",
    "made": "True for a made shot, false for a miss.",
    "position": f"Playing position: numbers 1-5 on a roster, Hungarian words on a player page. {_BLANK}",
    "height_cm": f"Height in centimeters. {_BLANK}",
    "birth_year": f"Year of birth. {_BLANK}",
    "nationality": f"Country code of the flag beside the name, e.g. HUN, USA. {_BLANK}",
    "competition": "Competition name as the site prints it that season.",
}
#: Frame -> column -> description, where a column means something else there.
COLUMNS_BY: Dict[str, Dict[str, str]] = {
    "stages": {
        "stage": "Stage code, the ``stage`` argument of hunbasket_schedule and hunbasket_standings.",
        "stage_name": "Name of the stage in Hungarian.",
        "is_league": "True for a stage of the league itself, false for a cup or another competition in the list.",
        "groups": "How often the site lists the code. Above 1 it holds several groups and the site serves one.",
    },
    "schedule": {
        "status": (
            "final, scheduled, in_progress (a score that is level, or of a game dated today or later), or the site's own "
            "words when it prints neither a score nor its preview link."
        ),
        "home_score": "Points of the home club. Null until the game starts; while it is played, possibly the score so far.",
        "away_score": "Points of the away club. Null until the game starts; while it is played, possibly the score so far.",
    },
    "standings": {
        "rank": "Place in the table.",
        "games": "Number of games played.",
        "wins": "Number of games won.",
        "losses": "Number of games lost.",
        "table_points": "Table points: 2 for a win, 1 for a loss, less any deduction.",
        "points_pct": "Table points won as a share of those possible, 0-1 with two decimals.",
        "points_for": "Points the club scored in total.",
        "points_against": "Points allowed.",
        "streak": "Current streak: W or L and its length, e.g. W3.",
        "home_record": "Wins and losses at home, e.g. 12-1.",
        "away_record": "Wins and losses away, e.g. 11-2.",
        "last_five": "Wins and losses in the last five games, e.g. 3-2.",
    },
    "game": {"overtimes": "Number of overtimes played."},
    "periods": {
        "home_points": "Points of the home club in the period.",
        "away_points": "Points of the away club in the period.",
    },
    "box_players": {
        "player_id": "The site's player id, mostly a letter and digits (A53266). Null on the team row.",
        "player_name": "Player name, family name first. Null on the team row.",
        "is_team": "True for the row of rebounds, turnovers and fouls charged to the team, not to a player.",
        "starter": "True for a player of the starting five.",
    },
    "pbp": {
        "home_score": "Points of the home club after the play.",
        "away_score": "Points of the away club after the play.",
        "clock": "Time gone in the period as MM:SS, counting up. Null on period_end, game_end and impossible times.",
        "side": "Club of the play: home or away. Null on period_end and game_end.",
        "team_id": "Club id of the play. Null on period_end and game_end.",
        "player_id": "Player of the play; on a substitution, the one coming in. Null on a team play or when the site names nobody.",
        "player_name": "Name of that player as the play prints it, family name first.",
        "event_type": (
            "made_2pt, missed_2pt, made_3pt, missed_3pt, made_ft, missed_ft, rebound_off, rebound_def, assist, "
            "turnover, steal, block, blocked, foul_drawn, substitution, timeout, period_end, game_end or other."
        ),
        "shot_type": (
            "two (a two-pointer the plays call close, which in practice is any but a dunk), mid_range, dunk, three or "
            "free_throw. Null on other plays."
        ),
        "made": "True for a made shot or free throw, false for a miss, null on other plays.",
        "points": "Points of the play: 0, 1, 2 or 3.",
        "player_out_id": "On a substitution, the player going out. Null when that name has no other play in the game.",
        "player_out_name": "On a substitution, the name of the player going out.",
        "event_text": "The play in Hungarian as the site prints it. Rows that say only 2020, 9011 or 0 are typed other.",
    },
    "shots": {
        "shot_no": "Order of the attempt in the game, from 1.",
        "play_no": "play_no of the attempt in hunbasket_pbp.",
        "home_score": "Points of the home club after the attempt.",
        "away_score": "Points of the away club after the attempt.",
        "shot_type": "two (any two-pointer but a dunk), dunk or three.",
        "shot_value": "Points the attempt is worth: 2 or 3.",
        "points": "Points scored on the attempt.",
        "x": "Court position along the length, 0-100 percent of the full court. Home shoots at the left basket.",
        "y": "Court position across the width, 0-100 percent. Null, like x, where the chart gives no clear place, mostly dunks.",
        "chart_player_id": "Player id in the chart; in some games another id of the same player.",
    },
    "player": {
        "team_id": "Club id of the player in the season asked for. Null when the page's header names no club; "
        "hunbasket_player_career can still have it.",
        "team": "Club of the player in the season asked for. Null when the page's header names no club.",
    },
    "player_career": {
        "season": "Season END year of the row (2026 = 2025-26).",
        "part": "Part of the season: regular, second_phase, playoff (relegation round included) or cup.",
        "games": "Number of games played.",
        "starts": "Games in the starting five.",
    },
}

NOTES_TEXT = [
    "Source: the Hungarian federation's league site, ``hunbasket.hu`` (HTML pages and its own shot-chart call).",
    "The addresses shown here carry the END-year season; the reader turns them into the site's own, e.g. "
    "``/merkozes/x2526/hun/hun_123069``.",
    "Schedules, standings and box scores reach back to 2008-09, plays to 2017-18, shot positions to 2021-22. A recent "
    "game can be on the site without its plays or shots; those calls raise ``NoDataError``.",
    "The plays log fouls by the player who drew them, never by the player who committed them. In 2017-18, 2018-19 and "
    "2020-21 a blocked shot appears only as ``blocked``, without a missed-shot row; in every season many games have no "
    "``blocked`` rows although the box score counts blocks.",
    "The site prints wrong periods when its clock runs on past the end of one. The reader sets the real period and checks "
    "it against the period scores; where they still differ ``period`` is null and a warning names the periods.",
    "When the plays name a player by a stand-in id (``SPIh3``) or lack the end mark, the match page is read too and the "
    "player gets the box score's id. In a few games the site has one player under two ordinary ids; the plays then keep "
    "their own id, unless the match page was read for one of those two reasons.",
    "The score on a ``period_end`` row can be behind hunbasket_periods when a late free throw is listed further down.",
]


def _endpoint(short: str) -> Dict[str, Any]:
    path, path_params, query, example, summary = ENDPOINTS[short]
    return {
        "short": short,
        "summary": summary,
        "path": path,
        "parser": f"parse_hunbasket_{short}",
        "returns_schema": f"native/hunbasket/{short}",
        "path_params": [dict(p) for p in path_params],  # no shared objects, so the YAML carries no anchors
        "extra_params": [{**p, **({"choices": list(p["choices"])} if "choices" in p else {})} for p in query],
        "example_args": dict(example),
    }


def main() -> None:
    assert set(P.SPECS) == set(ENDPOINTS), "every parser spec needs an endpoint and the reverse"
    doc = {
        "api": "hunbasket",
        "host": HOST,
        "name_pattern": "hunbasket_{short}",
        "module": "hunbasket",
        "parser_module": "basketball.hunbasket.hunbasket_parsers",
        "getter_module": "sportsdataverse.basketball.hunbasket.hunbasket_runtime",
        "qualifier": "",
        "passthrough_query": False,
        "parser_columns": True,
        "schema_prefix": "hunbasket_",
        "runtime_imports": ["_get"],
        "docstring": {
            "example_import": True,
            "raw_doc": "the page record (``dict``): one list of rows per frame the page feeds, plus ``_request`` "
            "(kind, season, league and the stage, game, club or player asked for)",
            "raises": [
                "sportsdataverse.errors.NoDataError: the site has nothing for the request (an unknown game, club, "
                "player or season, a stage without a table, a game without plays or shots).",
                "sportsdataverse.errors.AssetFetchError: the fetch failed or the answer is not the one asked for (a "
                "page of another game, season or stage, an unfinished game, layout drift).",
            ],
            "notes": NOTES_TEXT,
            "see_also": [
                {
                    "name": "Hunbasket",
                    "url": "https://hunbasket.hu",
                    "note": "the league site whose pages these wrappers read",
                },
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
    write_yaml(ROOT / "tools/codegen/endpoints/hunbasket.yaml", doc)

    schema_dir = ROOT / "tools/codegen/schemas/native/hunbasket"
    rewrite_schema_dir(schema_dir)
    notes: Dict[str, Dict[str, str]] = {}
    unused = {(None, c) for c in COLUMNS} | {(s, c) for s, by in COLUMNS_BY.items() for c in by}
    for short, spec in P.SPECS.items():
        own, block = COLUMNS_BY.get(short, {}), {}
        for name in spec:
            block[name] = own[name] if name in own else COLUMNS[name]  # a KeyError names the missing column
            unused.discard((short if name in own else None, name))
        notes[f"hunbasket_{short}"] = block
        cols = [
            {**c, "description": ""} for c in columns_from_frame(pl.DataFrame(schema=spec), [], leaf_fallback=False)
        ]
        write_yaml(schema_dir / f"{short}.yaml", {"schema": f"hunbasket_{short}", "kind": "dataframe", "columns": cols})
    if unused:
        raise SystemExit(f"hunbasket: descriptions no frame uses: {sorted(map(str, unused))}")
    write_yaml(ROOT / "tools/codegen/notes/hunbasket_descriptions.yaml", notes)
    print(f"hunbasket: {len(ENDPOINTS)} endpoints, {sum(map(len, notes.values()))} descriptions")


if __name__ == "__main__":
    main()
