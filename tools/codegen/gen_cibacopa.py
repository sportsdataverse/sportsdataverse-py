"""Write the ``cibacopa`` endpoint YAML, returns schemas and column descriptions from the parsers and fixtures.

Offline: reads ``tests/fixtures/cibacopa`` only. Outputs ``endpoints/cibacopa.yaml``, ``schemas/native/cibacopa/*.yaml``
and ``notes/cibacopa_descriptions.yaml`` (the ``cibacopa_*`` blocks of ``manual_column_descriptions.yaml``).

Run: ``python tools/codegen/gen_cibacopa.py``, then ``python tools/codegen/generate.py``.
"""

from __future__ import annotations

import gzip
import json
from typing import Any, Dict

from gen_soccer_common import ROOT, columns_from_frame, rewrite_schema_dir, write_yaml

from sportsdataverse.basketball.cibacopa import cibacopa_parsers as P
from sportsdataverse.basketball.cibacopa.cibacopa_runtime import HOST

FIXTURES = ROOT / "tests" / "fixtures" / "cibacopa"
NOTES = ROOT / "tools" / "codegen" / "notes" / "cibacopa_descriptions.yaml"

#: short -> summary; the route, the fixture and the parser carry the same name.
ENDPOINTS: Dict[str, str] = {
    "games": "Every game the site lists, with its Genius Sports match id (2026 season on).",
    "teams": "The league's teams, academy teams included.",
    "standings": "The current standings.",
    "players": "Every player the site lists, with club, size, nationality and per-game averages.",
}

NOTES_TEXT = [
    "Unofficial and unsupported: these are the JSON routes the league's own site, cibacopa.mx, calls. "
    "``cibacopa_runtime`` spaces requests at least 1 s apart. Payloads are not redistributed as release assets.",
    "The site lists games from the 2026 season on (first game 2026-02-14).",
    "``game_id`` is the Genius Sports match id: pass it as ``match_id`` to genius_player_box, genius_team_box, "
    "genius_pbp and genius_shots for the box score, plays and shots.",
    "The site asks for all games at once and cuts the list to 100 without a limit; ``cibacopa_runtime`` sends one and "
    "refuses a list that reaches it.",
]

#: Descriptions by column, for every table; :data:`LOCAL_BY` overrides one table's.
LOCAL: Dict[str, str] = {
    "game_id": "The Genius Sports match id; pass it as match_id to the genius_* game wrappers.",
    "season": "Calendar year the game is played in (the league plays February to June).",
    "season_id": "The site's season id; the academy teams' games have one of their own.",
    "phase_id": "The site's id of the phase within the season.",
    "game_date": "Local calendar date of the game.",
    "tipoff_local": "Scheduled start in local time, without a time zone (see timezone).",
    "timezone": "IANA time zone the site stores with the start time, e.g. America/Tijuana.",
    "status": "Game status, e.g. completed.",
    "home_team_id": "The site's text key of the home team, e.g. astros-de-jalisco.",
    "away_team_id": "The site's text key of the away team.",
    "home_score": "Final points of the home team.",
    "away_score": "Final points of the away team.",
    "venue": "City and arena name in one text, e.g. JALISCO: Arena Astros.",
    "tv_channel": "Channels that show the game.",
    "video_url": "URL of the game's video, when the site has one.",
    "livestats_url": "URL of the game's Genius Sports live page.",
    "team_id": "The site's text key of the team; joins home_team_id and away_team_id of cibacopa_games.",
    "team": "Team name with its city.",
    "team_code": "Three-letter team code.",
    "primary_color": "Team color as a hex code.",
    "secondary_color": "Second team color as a hex code.",
    "logo_url": "URL of the team's logo.",
    "group": "Name of the standings table, e.g. Regular Season.",
    "position": "Place in the table.",
    "games": "Games the team has played in this table.",
    "wins": "Games the team has won in this table.",
    "losses": "Games the team has lost in this table.",
    "win_percentage": "Share of games won, from 0 to 1.",
    "streak": "Current run of results: positive for wins, negative for losses.",
    "points_for": "Points scored over the season.",
    "points_against": "Points allowed over the season.",
    "player_id": "The site's player id.",
    "player_name": "Player's full name.",
    "height_cm": "Player's height in centimeters; null when the site has 0.",
    "weight_kg": "Player's weight in kilograms; null when the site has 0.",
    "nationality": "Player's nationality in English capitals, e.g. UNITED STATES.",
    "points_per_game": "Points per game.",
    "rebounds_per_game": "Rebounds per game.",
    "assists_per_game": "Assists per game.",
    "is_active": "Whether the site marks the player as active.",
}


def fixture(name: str) -> Dict[str, Any]:
    """A committed body, as the runtime returns it."""
    with gzip.open(FIXTURES / f"{name}.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def main() -> None:
    assert set(ENDPOINTS) == set(P.SCHEMAS)
    doc = {
        "api": "cibacopa",
        "host": HOST,
        "name_pattern": "cibacopa_{short}",
        "module": "cibacopa",
        "parser_module": "basketball.cibacopa.cibacopa_parsers",
        "getter_module": "sportsdataverse.basketball.cibacopa.cibacopa_runtime",
        "qualifier": "",
        "passthrough_query": False,
        "parser_columns": False,
        "schema_prefix": "cibacopa_",
        "runtime_imports": ["_get"],
        "docstring": {
            "example_import": True,
            "raw_doc": "the raw record (``dict``): ``{'rows': <the list the route answers, or the standings object>}``",
            "raises": [
                "sportsdataverse.errors.NoDataError: the site has nothing for the request (HTTP 404, an empty list).",
                "sportsdataverse.errors.AssetFetchError: the fetch failed or the answer is not the one asked for (an "
                "unreadable body, a cut-off game list).",
                "TypeError: a query in ``params``, or an unsupported keyword argument.",
            ],
            "notes": NOTES_TEXT,
            "see_also": [
                {"name": "CIBACOPA", "url": HOST, "note": "the league site these wrappers read"},
                {
                    "name": "hoopR",
                    "url": "https://hoopR.sportsdataverse.org",
                    "note": "SportsDataverse men's basketball (R)",
                },
            ],
        },
        "endpoints": [
            {
                "short": short,
                "summary": summary,
                "path": f"/api/public/{short}",
                "parser": f"parse_cibacopa_{short}",
                "returns_schema": f"native/cibacopa/{short}",
            }
            for short, summary in ENDPOINTS.items()
        ],
    }
    write_yaml(ROOT / "tools/codegen/endpoints/cibacopa.yaml", doc)

    schema_dir = ROOT / "tools/codegen/schemas/native/cibacopa"
    rewrite_schema_dir(schema_dir)
    notes: Dict[str, Dict[str, str]] = {}
    for short in ENDPOINTS:
        cols = columns_from_frame(getattr(P, f"parse_cibacopa_{short}")(fixture(short)), [], leaf_fallback=False)
        notes[f"cibacopa_{short}"] = {c["name"]: LOCAL[c["name"]] for c in cols}
        for col in cols:
            col["description"] = ""
        write_yaml(schema_dir / f"{short}.yaml", {"schema": f"cibacopa_{short}", "kind": "dataframe", "columns": cols})
    write_yaml(NOTES, notes)
    print(f"cibacopa: {len(ENDPOINTS)} endpoints, {sum(map(len, notes.values()))} descriptions -> {NOTES.name}")


if __name__ == "__main__":
    main()
