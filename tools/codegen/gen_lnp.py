"""Write the ``lnp`` endpoint YAML, returns schemas and column descriptions from the parsers and the saved pages.

Offline: reads ``tests/fixtures/lnp`` only. Outputs ``endpoints/lnp.yaml``, ``schemas/native/lnp/*.yaml`` and
``notes/lnp_descriptions.yaml`` (the ``lnp_*`` blocks of ``manual_column_descriptions.yaml``).

Run: ``python tools/codegen/gen_lnp.py``, then ``python tools/codegen/generate.py``.
"""

from __future__ import annotations

import gzip
import json
from typing import Any, Dict, List, Tuple

from gen_soccer_common import ROOT, columns_from_frame, rewrite_schema_dir, write_yaml

from sportsdataverse.basketball.lnp import lnp_parsers as P
from sportsdataverse.basketball.lnp.lnp_runtime import HOST

FIXTURES = ROOT / "tests" / "fixtures" / "lnp"
NOTES = ROOT / "tools/codegen/notes/lnp_descriptions.yaml"

_GAME = ("season", "competition", "game_id")
_GAME_PATH = "/wp/match/{game_id}/{competition}/{season}"
#: short -> (path, path parameters, summary)
ENDPOINTS: Dict[str, Tuple[str, Tuple[str, ...], str]] = {
    "schedule": (
        "/serie/1/archivio-storico/{season}",
        ("season",),
        "A season's schedule and results, every stage: regular season, second phases, playoffs, playouts (2001-02 on).",
    ),
    "standings": (
        "/serie/1/archivio-storico/classifiche/{season}/{competition}",
        ("season", "competition"),
        "The standings of one regular-season or second-phase competition.",
    ),
    "game": (_GAME_PATH, _GAME, "One game's header: date, teams, final score and overtimes (2001-02 on)."),
    "periods": (_GAME_PATH, _GAME, "One game's points by period."),
    "box_players": (_GAME_PATH, _GAME, "One game's player box score (2001-02 on)."),
    "box_teams": (_GAME_PATH, _GAME, "One game's team box score (2001-02 on)."),
    "pbp": (f"{_GAME_PATH}/play-by-play", _GAME, "One game's play-by-play, one row per event (2017-18 on)."),
    "roster": ("/squadra/wp/{team_id}", ("team_id",), "A team's current roster."),
    "player": ("/giocatore/wp/{player_id}", ("player_id",), "A player's profile."),
    "player_seasons": (
        "/giocatore/wp/{player_id}",
        ("player_id",),
        "A player's career totals by competition and club.",
    ),
}

PARAMS: Dict[str, Dict[str, Any]] = {
    "season": {
        "type": "int",
        "description": "Required. Season END year (2026 = 2025-26). The site lists 2002 (2001-02) on; an earlier year "
        "raises NoDataError. ``lnp_runtime`` sends the site's own code (``x2526``), so the example URL shows the year.",
    },
    "competition": {
        "type": "str",
        "description": "Required. The site's competition code, e.g. ``ita2`` or ``ita2_ply``; ``competition`` in "
        "lnp_schedule.",
    },
    "game_id": {
        "type": "str",
        "description": "Required. The site's game id within the season, e.g. ``ita2_4``; ``game_id`` in lnp_schedule. "
        "The game must be finished.",
    },
    "team_id": {"type": "int", "description": "Required. The site's team id, e.g. 13088."},
    "player_id": {"type": "str", "description": "Required. The site's player id, e.g. ``A53578``."},
}
EXAMPLE = {"season": 2026, "competition": "ita2", "game_id": "ita2_4", "team_id": 13088, "player_id": "A53578"}

NOTES_TEXT = [
    "Unofficial and unsupported: these are the pages of the league's own site and the schedule feed they load "
    "(lnpstat.domino.it). robots.txt asks for ``Crawl-delay: 10``, so ``lnp_runtime`` leaves ten seconds between any "
    "two requests. Payloads are not redistributed as release assets.",
    "Coverage by season (END year): games and box scores from 2002; play-by-play from 2018. The 2013 play-by-play has "
    "teams, events and score but no players and no clock. The site lists 2004 and 2005 regular seasons without "
    "games. It has no shot positions in any season, only the wording kept in ``shot_zone``.",
    "The play-by-play leaves some events out. Through 2020 a blocked shot has no missed-shot row, only the "
    "``block_received`` row of the shooter's team, so field goal attempts count short by the blocks received. Some "
    "2026 and 2027 games lack ``block_received`` rows. In 2013 the site prints the same word for a block and a shot "
    "blocked, one row for each team: both are ``block_or_received``.",
    "lnp_schedule asks for one file or page a round: about 47 requests (8 minutes) for 2025-26, up to about 80 for a "
    "season before 2016-17. Cups, all-star games and the third level are left out.",
    "A game takes two requests. One box score page feeds lnp_game, lnp_periods, lnp_box_players and lnp_box_teams: "
    "fetch it once with ``return_parsed=False`` and hand it to the four parsers. For a few games lnp_pbp asks for that "
    "page too: overtimes that the period line merges or leaves out, a period line with a blank fourth quarter, or plays "
    "without the row that ends the game. The last also need the schedule, one request a round up to the game's own. "
    "lnp_pbp refuses these games until their day is over (in UTC). So do lnp_game, lnp_periods, lnp_box_players and "
    "lnp_box_teams where the period line has a blank fourth quarter or does not add up to the final score.",
]

_KEYS = {
    "season": "Season END year (2026 = 2025-26).",
    "competition": "The site's competition code within the season, e.g. ita2, ita2_a, ita2_ply; part of a game's key.",
    "game_id": "The site's game id. Ids are numbered anew every season, so a game's key is season, competition and "
    "game_id.",
}
_SIDE = {
    "team_id": "The site's team id, stable across seasons and sponsor names; null when an old page carries none.",
    "team": "Team name of that season, sponsor included.",
    "opponent_id": "The site's team id of the opponent; null when an old page carries none.",
    "opponent": "Name of the opponent.",
    "is_home": "Whether the row's team is the home team; null on rows that belong to neither team.",
}
_BOTH = {
    "game_date": "Local (Italian) calendar date of the game.",
    "tipoff_local": "Scheduled start in Italian local time, without a time zone; null when the site has no time.",
    "home_team_id": "The site's team id of the home team; null when the site gives names only (before 2016-17, clock "
    "rounds).",
    "home_team": "Home team name of that season.",
    "away_team_id": "The site's team id of the away team; null when the site gives names only (before 2016-17, clock "
    "rounds).",
    "away_team": "Away team name of that season.",
    "home_score": "Final points of the home team; null until the game is finished.",
    "away_score": "Final points of the away team; null until the game is finished.",
}
_BOX = {
    "points": "Points scored by the player in the game.",
    "minutes": "Minutes played, rounded by the site to whole minutes; the players' sum on a team row.",
    "fouls": "Personal fouls committed.",
    "fouls_drawn": "Opponents' fouls committed on the player in the game.",
    "two_points_made": "Two-point field goals made.",
    "two_points_attempted": "Two-point field goals attempted.",
    "three_points_made": "Three-point field goals made.",
    "three_points_attempted": "Three-point field goals attempted.",
    "free_throws_made": "Free throws made.",
    "free_throws_attempted": "Free throws attempted.",
    "offensive_rebounds": "Offensive rebounds.",
    "defensive_rebounds": "Defensive rebounds.",
    "rebounds": "Offensive and defensive rebounds together.",
    "blocks": "Opponents' shots blocked by the player in the game.",
    "blocks_received": "Own shots blocked by the opponent.",
    "turnovers": "Turnovers committed.",
    "steals": "Steals credited.",
    "assists": "Assists credited.",
    "valuation": "The league's valuation (index rating).",
    "offensive_efficiency": "The site's OER: points per possession used.",
}
#: Descriptions of a team's row, where _BOX has the player's.
_TEAM_BOX = {
    **_BOX,
    "points": "Points scored by the team in the game.",
    "offensive_efficiency": "The site's OER: points per possession used. Null in four 2001-02 playoff games, where the "
    "site adds one player's line to both teams' totals; the other totals of these games leave it out.",
    "fouls_drawn": "Opponents' fouls committed on the team's players in the game.",
    "blocks": "Opponents' shots blocked by the team in the game.",
}
_PERSON = {
    "player_id": "The site's player id (A and digits), stable across seasons and clubs; null when the page gives none.",
    "player_name": "Player name as the page prints it.",
    "jersey_number": "Shirt number as text (0 and 00 differ); null in old games.",
    "position": "Playing position in Italian.",
    "birth_date": "Player's date of birth, as the league publishes it.",
    "height_cm": "Player's height in centimeters.",
    "weight_kg": "Player's weight in kilograms.",
    "nationality": "Player's nationality as the site writes it.",
}
LOCAL: Dict[str, Dict[str, str]] = {
    "schedule": {
        **_KEYS,
        **_BOTH,
        "stage": "Stage of the season: regular, second_phase, clock_round, play_in, playoff or playout.",
        "round": "Round as the site numbers or names it; all where the archive lists a competition in one table.",
        "round_name": "The site's Italian name of the round; null in regular rounds from 2016-17 on.",
        "group": "Group of a second phase, e.g. GIALLO or SALVEZZA.",
        "is_finished": "Whether the game has been played.",
        "arena": "Arena name; null when the site has none.",
    },
    "standings": {
        **_KEYS,
        "position": "Place in the table.",
        "team_id": "The site's team id; null for a table that only the archive has.",
        "team": _SIDE["team"],
        "points": "Standings points, any penalty included.",
        "games": "Games the team has played in this table.",
        "wins": "Games the team has won in this table.",
        "losses": "Games the team has lost in this table.",
        "win_percentage": "Share of games won, 0 to 100.",
        "points_for": "Points scored over the season.",
        "points_against": "Points allowed over the season.",
        "home_wins": "Home games won.",
        "home_losses": "Home games lost.",
        "away_wins": "Away games won.",
        "away_losses": "Away games lost.",
        "last_five": "Record over the last five games as wins-losses.",
    },
    "game": {
        **_KEYS,
        **_BOTH,
        "overtimes": "Number of overtimes played, from the period line. Where the line is level after four quarters and "
        "prints fewer, or there is no whole line, from the minutes both teams played.",
        "periods_match_final": "Whether the points by period add up to the final score; null without a whole period line.",
    },
    "periods": {
        **_KEYS,
        "period": "Period number: 1 to 4 for quarters, 5 on for overtimes. In a few games the site prints all overtimes "
        "as one row 5, or none of them.",
        "home_score": "Points the home team scored in the period.",
        "away_score": "Points the away team scored in the period.",
    },
    "box_players": {**_KEYS, **_SIDE, **_PERSON, "is_starter": "Whether the player was in the starting five.", **_BOX},
    "box_teams": {**_KEYS, **_SIDE, **_TEAM_BOX},
    "pbp": {
        **_KEYS,
        **_SIDE,
        "event_index": "Position of the event in the game, from 1.",
        "period": "Period number, read from the game clock: 1 to 4 for quarters, 5 on for overtimes.",
        "clock": "Time left in the period as MM:SS; null in 2012-13, when plays carry no time.",
        "seconds_remaining": "Seconds left in the period; null in 2012-13.",
        "seconds_elapsed": "Seconds played in the game so far, the clock the site prints; null in 2012-13.",
        "player_id": "The site's player id; null on team events, in 2012-13, and where the site links a player to a "
        "placeholder instead of an id (player_name is kept).",
        "player_name": "Player name as the plays print it, last name first; null on team events.",
        "event_type": "Kind of event: shot, free_throw, offensive_rebound, defensive_rebound, assist, turnover, steal, "
        "block, block_received (own shot blocked; through 2019-20 that shot has no missed-shot row of its own), "
        "block_or_received (2012-13, when the site does not tell the two apart), foul, technical_foul, "
        "foul_drawn, substitution_in, timeout, period_end, unlabeled (the site prints a blank row) or other. The site records no player going out.",
        "event_text": "The site's Italian text of the event.",
        "shot_value": "Points the shot or free throw is worth; null on other events.",
        "shot_made": "Whether the shot or free throw went in; null on other events.",
        "shot_zone": "Where the site's wording puts a field goal: area, outside_area, three or dunk.",
        "points": "Points the event scored; 0 when none.",
        "home_score": "Home team's running score after the event.",
        "away_score": "Away team's running score after the event.",
        "is_reordered": "Whether the page's rows were out of game order, so they were put back in order by the "
        "clock and the running score was counted again from the plays.",
    },
    "roster": {
        **_PERSON,
        "season": _KEYS["season"],
        "team_id": "The site's team id.",
        "team": "Name of the team as the site writes it.",
    },
    "player": {
        **_PERSON,
        "team_id": "The site's team id of the player's current club.",
        "team": "Name of the player's current club.",
    },
    "player_seasons": {
        **_BOX,
        "player_id": "The site's player id (A and digits), stable across seasons and clubs.",
        "season": _KEYS["season"],
        "competition": "The site's competition code; cups and Serie B are listed too.",
        "competition_name": "The site's Italian name of the competition.",
        "team_id": "The site's team id, stable across seasons and sponsor names.",
        "team": _SIDE["team"],
        "games": "Games played by the player for the club in the competition of this row.",
        "points": "Points scored by the player for the club in the competition of this row.",
        "blocks": "Opponents' shots blocked by the player for the club in the competition of this row.",
        "fouls_drawn": "Opponents' fouls committed on the player in the competition of this row.",
        "minutes": "Minutes played over the season.",
    },
}


def text(name: str) -> str:
    """A saved page or feed file."""
    with gzip.open(FIXTURES / f"{name}.gz", "rt", encoding="utf-8") as fh:
        return fh.read()


def game_raw(season: int, competition: str, game_id: str, *, plays: bool = False) -> Dict[str, Any]:
    """A saved game page, as the runtime returns it."""
    code = P.season_code(season)
    path = f"/wp/match/{game_id}/{competition}/{code}" + ("/play-by-play" if plays else "")
    html = text(f"{'plays' if plays else 'box'}_{code}_{game_id}.html")
    rows = (P._plays_page if plays else P._match_page)(html, path)
    return {"rows": rows, "_request": {"season": season, "competition": competition, "game_id": game_id}}


def fixture(short: str) -> Dict[str, Any]:
    """The raw record of ``lnp_<short>`` built from the saved pages."""
    if short == "schedule":
        rows: List[Dict[str, Any]] = []
        for season, competition, round_ in ((2026, "ita2_ply", None), (2021, "ita2_2ph_giallo", "1")):
            name = f"feed_{P.season_code(season)}_{competition}{f'_{round_}' if round_ else ''}.json"
            rows += P._feed_games(json.loads(text(name)), season, competition, round_)
        return {"rows": rows, "_request": {"season": 2026}}
    if short == "standings":
        rows = P._feed_standings(json.loads(text("feed_standings_x2526_ita2.json")))
        return {"rows": rows, "_request": {"season": 2026, "competition": "ita2"}}
    if short == "roster":
        return {"rows": P._roster_page(text("roster_13088.html"), 13088), "_request": {"team_id": 13088}}
    if short in ("player", "player_seasons"):
        return {"rows": P._player_page(text("player_A53578.html"), "A53578"), "_request": {"player_id": "A53578"}}
    return game_raw(2026, "ita2_ply", "ita2_ply_76", plays=short == "pbp")


def _endpoint(short: str) -> Dict[str, Any]:
    path, names, summary = ENDPOINTS[short]
    return {
        "short": short,
        "summary": summary,
        "path": path,
        "path_params": [{"name": n, "required": True, **PARAMS[n]} for n in names],
        "example_args": {n: EXAMPLE[n] for n in names},
        "parser": f"parse_lnp_{short}",
        "returns_schema": f"native/lnp/{short}",
    }


def main() -> None:
    assert set(ENDPOINTS) == set(P.SCHEMAS) == set(LOCAL)
    doc = {
        "api": "lnp",
        "host": HOST,
        "name_pattern": "lnp_{short}",
        "module": "lnp",
        "parser_module": "basketball.lnp.lnp_parsers",
        "getter_module": "sportsdataverse.basketball.lnp.lnp_runtime",
        "qualifier": "",
        "passthrough_query": False,
        "parser_columns": False,
        "schema_prefix": "lnp_",
        "runtime_imports": ["_get"],
        "docstring": {
            "example_import": True,
            "raw_doc": "the raw record (``dict``): ``{'rows': <the games, table rows, players or page record>, "
            "'_request': {...}}``",
            "raises": [
                "sportsdataverse.errors.NoDataError: the site has nothing for the request (HTTP 404, a season it does "
                "not list, no such game, a game without the box score or plays).",
                "sportsdataverse.errors.AssetFetchError: the fetch failed or the answer is not the one asked for (a "
                "page for another game or season, a game that is not finished, a changed layout, plays or box score "
                "that do not add up to the final score).",
                "ValueError: a season or id of the wrong form.",
                "TypeError: a query in ``params``, or an unsupported keyword argument.",
            ],
            "notes": NOTES_TEXT,
            "see_also": [
                {"name": "LNP", "url": HOST, "note": "the league site these wrappers read"},
                {
                    "name": "hoopR",
                    "url": "https://hoopR.sportsdataverse.org",
                    "note": "SportsDataverse men's basketball (R)",
                },
            ],
        },
        "endpoints": [_endpoint(short) for short in ENDPOINTS],
    }
    write_yaml(ROOT / "tools/codegen/endpoints/lnp.yaml", doc)

    schema_dir = ROOT / "tools/codegen/schemas/native/lnp"
    rewrite_schema_dir(schema_dir)
    notes: Dict[str, Dict[str, str]] = {}
    for short in ENDPOINTS:
        cols = columns_from_frame(getattr(P, f"parse_lnp_{short}")(fixture(short)), [], leaf_fallback=False)
        notes[f"lnp_{short}"] = {c["name"]: LOCAL[short][c["name"]] for c in cols}
        for col in cols:
            col["description"] = ""
        write_yaml(schema_dir / f"{short}.yaml", {"schema": f"lnp_{short}", "kind": "dataframe", "columns": cols})
    write_yaml(NOTES, notes)
    print(f"lnp: {len(ENDPOINTS)} endpoints, {sum(map(len, notes.values()))} descriptions")


if __name__ == "__main__":
    main()
