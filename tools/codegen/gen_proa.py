"""Generate the ``proa`` flat-API endpoint YAML + returns-schemas (BARMER 2. Basketball Bundesliga ProA, Germany).

Idempotent: same fixtures -> byte-identical output. Modeled on ``gen_aba.py``, without a spec to read: the site has none,
so :data:`ENDPOINTS` is the source of truth. Emits:

* ``tools/codegen/endpoints/proa.yaml`` -- 12 wrappers. One game feeds six frames, a team page and a player page two
  each; every frame has its own parser.
* ``tools/codegen/schemas/native/proa/<short>.yaml`` -- one returns-schema per wrapper: the columns of its parser run
  over its committed fixture, with ``description: ''`` (descriptions never live in ``schemas/**``).
* ``tools/codegen/notes/proa_descriptions.yaml`` -- ``{proa_<short>: {column: text}}``, the block for
  ``manual_column_descriptions.yaml``. A missing or filler description stops the run.

Run: ``python tools/codegen/gen_proa.py``
"""

from __future__ import annotations

import json
import re
from typing import Any, Callable, Dict, List, NamedTuple

import polars as pl

from sportsdataverse.basketball.proa import proa_parsers as P
from sportsdataverse.basketball.proa.proa_runtime import LIVE, SITE

if __package__:
    from .gen_soccer_common import ROOT, columns_from_frame, rewrite_schema_dir, write_yaml
else:
    from gen_soccer_common import ROOT, columns_from_frame, rewrite_schema_dir, write_yaml

FIXTURES = ROOT / "tests" / "fixtures" / "proa"
NOTES = ROOT / "tools" / "codegen" / "notes" / "proa_descriptions.yaml"
#: What tests/codegen/test_manual_descriptions.py rejects as filler.
_BANNED = re.compile(r"^(the\s+)?\w+(\s+\w+)?\s+(column|field|value|id|name)\.?$", re.IGNORECASE)
GAME_EXAMPLE = 2005820


def _raw_game() -> Dict[str, Any]:
    def read(name: str) -> str:
        return (FIXTURES / name).read_text(encoding="utf-8")

    raw = {
        "game_id": GAME_EXAMPLE,
        "init": json.loads(read(f"init_{GAME_EXAMPLE}.json")),
        "info": json.loads(read(f"info_{GAME_EXAMPLE}.json")),
        "history": P.packets(read(f"history_{GAME_EXAMPLE}.txt"), GAME_EXAMPLE),
    }
    P.check_game(raw)
    return raw


def _page(kind: str, name: str, **want: int) -> Callable[[], Dict[str, Any]]:
    return lambda: P.record_for(kind, (FIXTURES / name).read_text(encoding="utf-8"), **want)


_GAME_P = {
    "name": "game_id",
    "type": "int",
    "required": True,
    "description": "Required. The site's game id, e.g. 2005820: ``game_id`` in proa_schedule.",
}
_TEAM_P = {
    "name": "team_id",
    "type": "int",
    "required": True,
    "description": "Required. The site's team id, e.g. 421 (GIESSEN 46ers): a team id in proa_schedule or proa_standings.",
}
_PLAYER_P = {
    "name": "player_id",
    "type": "int",
    "required": True,
    "description": "Required. The site's player id, e.g. 57676: ``player_id`` in proa_roster or proa_box_players.",
}
_SEASON_P = {
    "name": "season",
    "query_key": "season",
    "type": "int",
    "required": True,
    "description": "Required. Season END year (2027 = 2026-27). The site's first season is 2014-15 (``season=2015``).",
}


class Entry(NamedTuple):
    """One wrapper."""

    path: str
    parser: Callable[..., Any]
    raw: Callable[[], Dict[str, Any]]
    summary: str
    fields: Dict[str, Any]


def _game(parser: Callable[..., Any], summary: str) -> Entry:
    fields = {"host": LIVE, "path_params": [dict(_GAME_P)], "example_args": {"game_id": GAME_EXAMPLE}}
    return Entry("/init/{game_id}", parser, _raw_game, summary, fields)


def _form(
    path: str,
    parser: Callable[..., Any],
    raw: Callable[[], Dict[str, Any]],
    summary: str,
    *ids: Dict[str, Any],
    **example: int,
) -> Entry:
    fields: Dict[str, Any] = {
        "method": "post",
        "body": "form",
        "extra_params": [dict(_SEASON_P)],
        "example_args": example,
    }
    if ids:
        fields["path_params"] = [dict(p) for p in ids]
    return Entry(path, parser, raw, summary, fields)


_TEAM = _page("team", "team_421_2027.html", season=2027, team_id=421)
_PLAYER = _page("player", "player_57676_2026.html", season=2026, player_id=57676)
ENDPOINTS: Dict[str, Entry] = {
    "game": _game(P.parse_proa_game, "The header of one finished ProA game: teams, final score, date, coaches, venue."),
    "periods": _game(P.parse_proa_periods, "Points per period of one finished ProA game."),
    "box_players": _game(P.parse_proa_box_players, "The player box score of one finished ProA game."),
    "box_teams": _game(P.parse_proa_box_teams, "The team box score of one finished ProA game."),
    "pbp": _game(P.parse_proa_pbp, "The play-by-play of one finished ProA game, with the points of every play."),
    "shots": _game(
        P.parse_proa_shots,
        "Every field-goal attempt of one finished ProA game with its position, except a play the site left without a kind.",
    ),
    "schedule": _form(
        "/spielplan/",
        P.parse_proa_schedule,
        _page("schedule", "schedule_2027.html", season=2027),
        "The games the site lists for one ProA season with ids and scores, playoffs and BBL-Pokal games included. A game "
        "that was awarded or never played can be missing.",
        season=2027,
    ),
    "standings": _form(
        "/tabelle-proa/",
        P.parse_proa_standings,
        _page("standings", "standings_2027.html", season=2027),
        "The ProA standings of one season.",
        season=2027,
    ),
    "roster": _form(
        "/teams/kader/{team_id}/",
        P.parse_proa_roster,
        _TEAM,
        "The players and coaches of one ProA team in one season.",
        _TEAM_P,
        team_id=421,
        season=2027,
    ),
    "team_players": _form(
        "/teams/kader/{team_id}/",
        P.parse_proa_team_players,
        _TEAM,
        "Season totals of one ProA team's players (regular season).",
        _TEAM_P,
        team_id=421,
        season=2027,
    ),
    "player": _form(
        "/teams/kader/spieler/{player_id}/",
        P.parse_proa_player,
        _PLAYER,
        "The profile of one ProA player, with the clubs of the career.",
        _PLAYER_P,
        player_id=57676,
        season=2026,
    ),
    "player_games": _form(
        "/teams/kader/spieler/{player_id}/",
        P.parse_proa_player_games,
        _PLAYER,
        "The game log of one ProA player for one season.",
        _PLAYER_P,
        player_id=57676,
        season=2026,
    ),
}

#: Column -> description, for every wrapper that has the column; :data:`LOCAL_BY` wins.
LOCAL: Dict[str, str] = {
    "game_id": "The site's game id, one number range for ProA, ProB and BBL-Pokal games.",
    "season": "Season END year (2027 = 2026-27).",
    "league": "Competition as the site labels it: ProA, BBL-Pokal, or ProB Nord / ProB Süd for a ProB game id.",
    "side": "Team's side in the game: home or away.",
    "team_id": "The site's team id, the same in every season.",
    "team": "Team name as the site writes it for that season.",
    "player_id": "The site's player id, the same in every season and on every page. Null when the site credits no player.",
    "player_name": "Player's full name.",
    "period": "Period number: 1-4 are quarters, 5 and up overtimes.",
    "clock": "Time left in the period, mm:ss.",
    "seconds_left": "Seconds left in the period, counting down from 600 (300 in overtime).",
    "play_id": "The site's number of the play within the game; numbers of plays it took back are missing, and a "
    "period mark can have the number of a play.",
    "jersey": "Jersey number, as the site lists it.",
    "points": "Points scored in the game.",
    "fg_made": "Field goals made (twos and threes).",
    "fg_att": "Field goals attempted (twos and threes).",
    "fg2_made": "Two-pointers made.",
    "fg2_att": "Two-pointers attempted.",
    "fg2_pct": "Two-point percentage, 0-100, as the site rounds it; null without an attempt.",
    "fg3_made": "Three-pointers made.",
    "fg3_att": "Three-pointers attempted.",
    "fg3_pct": "Three-point percentage, 0-100, as the site rounds it; null without an attempt.",
    "ft_made": "Free throws made.",
    "ft_att": "Free throws attempted.",
    "ft_pct": "Free-throw percentage, 0-100, as the site rounds it; null without an attempt.",
    "reb_def": "Defensive rebounds.",
    "reb_off": "Offensive rebounds.",
    "reb_tot": "Total rebounds.",
    "assists": "Assists credited.",
    "steals": "Steals credited.",
    "turnovers": "Turnovers, offensive fouls included.",
    "blocks": "Opponents' shots blocked.",
    "fouls": "Fouls committed.",
    "minutes": "Playing time, mm:ss.",
    "efficiency": "The site's efficiency rating (its EFF column).",
    "plus_minus": "Point difference while on court (the site's +/- column).",
    "date": "Date of the game in Germany.",
    "time": "Tip-off, German local time, HH:MM.",
    "home_team_id": "The site's id of the home team.",
    "home_team": "Name of the home team.",
    "home_score": "Points of the home team, overtime included.",
    "away_team_id": "The site's id of the away team.",
    "away_team": "Name of the away team.",
    "away_score": "Points of the away team, overtime included.",
    "first_name": "Given name or names.",
    "last_name": "Family name, without the site's asterisk.",
    "position": "Position as the site writes it (PG, SG, SF, PF, C); a coach's role for staff.",
    "birth_date": "Birth date of the person.",
    "height_cm": "Height in centimeters.",
    "nationality": "Nationality as a German country name.",
    "nationality_code": "Two-letter country code of the nationality's flag.",
}
LOCAL_BY: Dict[str, Dict[str, str]] = {
    "game": {
        "round": "Competition round as the site labels it, in German (Hauptrunde = regular season).",
        "round_no": "Matchday within the round.",
        "home_abbr": "Three-letter code of the home team.",
        "away_abbr": "Three-letter code of the away team.",
        "periods": "Periods played: 4, plus one for each overtime.",
        "home_coach_id": "The site's person id of the home head coach.",
        "home_coach": "Home head coach's name.",
        "away_coach_id": "The site's person id of the away head coach.",
        "away_coach": "Away head coach's name.",
        "venue_id": "The site's id of the arena; null before 2025-26.",
        "venue": "Arena name; null before 2025-26.",
        "city": "City of the arena; null before 2025-26.",
        "capacity": "Seats and standing places of the arena; null before 2025-26.",
        "officials": "Names of the game's officials, separated by semicolons; null before 2025-26.",
    },
    "periods": {
        "home_points": "Points of the home team in the period (not cumulative).",
        "away_points": "Points of the away team in the period (not cumulative).",
    },
    "box_players": {
        "starter": "Whether the player was in the first five; null where the site lists no full five for the team.",
        "seconds": "Playing time in seconds; 0 for a player who did not play.",
        "reb_def": "Defensive rebounds; null in 2014-15 and 2015-16.",
        "reb_off": "Offensive rebounds; null in 2014-15 and 2015-16.",
    },
    "box_teams": {
        "reb_def": "Defensive rebounds, team rebounds included.",
        "reb_off": "Offensive rebounds, team rebounds included.",
        "reb_tot": "Total rebounds, team rebounds included.",
        "assists": "Assists, summed over the team's players (the site sends no team figure).",
        "turnovers": "Turnovers, offensive fouls and team turnovers included.",
        "fouls": "Fouls committed, technical fouls of the coach and bench included.",
    },
    "pbp": {
        "seq": "Order of the row within the game, from 1, as the site sends the plays.",
        "home_score": "Home team's running score after the play, as the site gives it.",
        "away_score": "Away team's running score after the play, as the site gives it.",
        "side": "home or away; null on a period mark and on a play of no team.",
        "event": "Typed event, e.g. two_made, free_throw_missed, rebound_defensive, turnover, substitution, period_end. Null on a play that the site left without a kind.",
        "qualifier": "Detail of the event: shot type, free-throw number, turnover or foul kind, or team.",
        "points": "Points the play scored: 1, 2 or 3 for a made shot, else 0.",
        "related_player_id": "Second player: the passer on a made field goal or free throw, the player coming in on a substitution, at times a teammate on a jump ball won.",
        "related_player_name": "Name of the second player.",
        "free_throws_awarded": "Free throws the foul gave the other team; null on other events.",
        "info1": "The site's first detail code of the play, raw (named in qualifier where the meaning is known).",
        "info2": "The site's second detail code of the play, raw.",
        "info3": "The site's third detail code of the play, raw; the running team-foul count on a foul.",
    },
    "shots": {
        "side": "Team's side in the game: home or away; null on a missed shot that the site gives no valid team.",
        "shot_value": "Points the shot is worth: 2 or 3.",
        "shot_type": "jump_shot, layup, dunk, alley_oop or tip_in; null when the site names none.",
        "made": "Whether the shot went in.",
        "blocked": "Whether the missed shot was blocked.",
        "assist_player_id": "The site's id of the passer on a made shot; null when unassisted.",
        "assist_player_name": "Name of the passer on a made shot.",
        "x": "Position along the baseline, in the units of the drawing the shot was entered on.",
        "y": "Distance from the baseline, in the units of the drawing the shot was entered on.",
        "canvas_width": "Width of that drawing, 280 or 470, worked out per game from where the threes lie; 15 m of floor.",
    },
    "schedule": {
        "game_id": "The site's game id for the game wrappers; null for a game without a result.",
        "stage": "regular, playoffs or cup (a BBL-Pokal game listed with the ProA season).",
        "round": "Round or matchday heading as the site writes it, in German.",
        "group": "Group of the game where the site has groups (the 2020-21 season), else null.",
        "date": "Date of the game in Germany; null when none is set.",
        "home_score": "Points of the home team; null without a result.",
        "away_score": "Points of the away team; null without a result.",
    },
    "standings": {
        "table": "Heading of the table, in German (Hauptrunde = regular season).",
        "rank": "Place in the table.",
        "marked": "Whether the site puts an asterisk after the team's name (a note on its table points).",
        "games": "Games played, the site's own figure; it can differ from wins plus losses (30 for every team in 2020-21).",
        "wins": "Number of games won.",
        "losses": "Number of games lost.",
        "table_points": "Table points; null where the table has no such column.",
        "points_for": "Points scored in all games.",
        "points_against": "Points allowed in all games.",
        "point_diff": "Points scored minus points allowed.",
        "home_record": "Home record, wins-losses.",
        "away_record": "Away record, wins-losses.",
        "last_10": "Record in the last ten games, wins-losses.",
        "streak": "Current streak: positive for wins, negative for losses.",
    },
    "roster": {
        "role": "player or staff (a coach).",
        "player_id": "The site's person id; coaches have ids of the same kind.",
        "marked": "Whether the site puts an asterisk after the name.",
        "last_club": "The person's previous club as the site gives it.",
    },
    "team_players": {
        "player_id": "The site's player id; null where the totals do not link the player.",
        "player_name": "Player's full name; null where the site leaves it out.",
        "round": "Round the totals cover, in German (Hauptrunde = regular season).",
        "games": "Number of games played.",
        "minutes": "Playing time over the season, mm:ss.",
        "points": "Points scored over the season.",
        "reb_def": "Defensive rebounds; null where the site has no split (2014-15).",
        "reb_off": "Offensive rebounds; null where the site has no split (2014-15).",
    },
    "player": {
        "at_club_since": "First day at the current club.",
        "career": "Clubs of the career with their dates and country codes, newest first, separated by semicolons.",
    },
    "player_games": {
        "round_code": "HR regular season, PO playoffs, null for a BBL-Pokal game.",
        "round_no": "Matchday within the round.",
        "side": "home or away, the player's team.",
        "opponent_abbr": "Three-letter code of the opponent.",
    },
}

NOTES_TEXT = [
    "The site's schedules, box scores, plays and shots go back to 2014-15.",
    "A game wrapper reads one game with six requests, at least 2 seconds apart on each host. To get several frames of "
    "one game, call one wrapper with ``return_parsed=False`` and give the raw game to the other ``parse_proa_*`` "
    "functions.",
    "``proa_roster`` and ``proa_team_players`` read the same page, and so do ``proa_player`` and ``proa_player_games``.",
    "The game wrappers also take a ProB game id; the ProB schedule and standings are not covered.",
]


def _describe(short: str, col: str) -> str:
    return LOCAL_BY.get(short, {}).get(col) or LOCAL.get(col, "")


def _endpoint(short: str, entry: Entry) -> Dict[str, Any]:
    return {
        "short": short,
        "summary": entry.summary,
        "path": entry.path,
        "parser": entry.parser.__name__,
        "returns_schema": f"native/proa/{short}",
        **entry.fields,
    }


def main() -> None:
    assert set(P.SPECS) == set(ENDPOINTS), "every parser spec needs an endpoint and the reverse"
    doc = {
        "api": "proa",
        "host": SITE,
        "name_pattern": "proa_{short}",
        "module": "proa",
        "parser_module": "basketball.proa.proa_parsers",
        "getter_module": "sportsdataverse.basketball.proa.proa_runtime",
        "qualifier": "",
        "passthrough_query": False,
        "parser_columns": True,
        # manual_column_descriptions.yaml keys: bare shorts (game, pbp, shots) name other families
        "schema_prefix": "proa_",
        "runtime_imports": ["_get"],
        "docstring": {
            "example_import": True,
            "raw_doc": "the raw record (``dict``): for a game ``{'game_id', 'init', 'info', 'history'}``, the site's "
            "two JSON answers and its list of event arrays; for a page its rows as text and numbers",
            "raises": [
                "sportsdataverse.errors.NoDataError: the site has nothing for the request (an unknown id, a season it "
                "does not offer, a game without live data, a team without a roster that season).",
                "sportsdataverse.errors.AssetFetchError: the fetch failed or the answer is not the one asked for "
                "(another game, season, team or player, an unfinished game, a history cut short, layout drift).",
            ],
            "notes": NOTES_TEXT,
            "see_also": [
                {
                    "name": "BARMER 2. Basketball Bundesliga",
                    "url": SITE,
                    "note": "the league site these wrappers read",
                },
                {
                    "name": "hoopR",
                    "url": "https://hoopR.sportsdataverse.org",
                    "note": "SportsDataverse men's basketball (R)",
                },
            ],
        },
        "endpoints": [_endpoint(short, entry) for short, entry in ENDPOINTS.items()],
    }
    write_yaml(ROOT / "tools/codegen/endpoints/proa.yaml", doc)

    schema_dir = ROOT / "tools/codegen/schemas/native/proa"
    rewrite_schema_dir(schema_dir)
    notes: Dict[str, Dict[str, str]] = {}
    bad: List[str] = []
    for short, entry in ENDPOINTS.items():
        frame = entry.parser(entry.raw())
        assert isinstance(frame, pl.DataFrame) and frame.height, short
        cols = columns_from_frame(frame, [], leaf_fallback=False)
        for col in cols:
            text = _describe(short, col["name"])
            if len(text) < 15 or _BANNED.match(text):
                bad.append(f"proa_{short}.{col['name']}: {text!r}")
            notes.setdefault(f"proa_{short}", {})[col["name"]] = text
            col["description"] = ""
        write_yaml(schema_dir / f"{short}.yaml", {"schema": f"proa_{short}", "kind": "dataframe", "columns": cols})
    if bad:
        raise SystemExit(f"proa: empty or filler descriptions (add them to LOCAL / LOCAL_BY): {bad}")
    write_yaml(NOTES, notes)
    print(f"proa: {len(ENDPOINTS)} endpoints, {sum(map(len, notes.values()))} descriptions -> {NOTES.name}")


if __name__ == "__main__":
    main()
