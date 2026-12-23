"""Descriptions for the columns the G League stats tables (``nbagl_stats``) share.

No R package documents the G League, and hoopR's NBA text did not fit these columns, so every sentence
here was written against the committed G League captures
(``tests/fixtures/nbagl_stats/endpoints/<slug>.json``). A column whose meaning depends on the table is
resolved from the endpoint's own arguments (``per_mode*``) and from the values in its capture: a team
name with or without the city, a season id or a season label.

Covers the box-score vocabulary and the identity columns only. A column with no rule is counted and left
blank, never guessed.

Usage, from the repo root::

    uv run python tools/codegen/gen_nbagl_stats_descriptions.py

writes ``_nbagl_stats_descs.yaml``: merge it into
``manual_column_descriptions.yaml``, then delete it. Keys are ``<schema>/nbagl``, so the NBA and WNBA
tables of the same endpoint are untouched.
"""

from __future__ import annotations

import json
import pathlib
import re
import sys
from collections import Counter, defaultdict

_ROOT = pathlib.Path(__file__).resolve().parents[2]  # the repo root, whatever the CWD
sys.path.insert(0, str(_ROOT))

LEAGUE = "nbagl"
BUCKET = "native/nbagl_stats"

#: Counting stats: the noun, before the unit the endpoint reports it in.
COUNTING = {
    "pts": "Points scored",
    "fgm": "Field goals made",
    "fga": "Field goals attempted",
    "ftm": "Free throws made",
    "fta": "Free throws attempted",
    "oreb": "Offensive rebounds",
    "dreb": "Defensive rebounds",
    "reb": "Total rebounds",
    "ast": "Assists",
    "stl": "Steals",
    "blk": "Blocked shots",
    "tov": "Turnovers",
    "pf": "Personal fouls committed",
    "min": "Minutes played",
    "plus_minus": "Points scored minus points allowed over the minutes the row covers",
}

SHARES = {
    "fg_pct": "Share of field goals made, 0 to 1.",
    "fg3_pct": "Share of three-point field goals made, 0 to 1.",
    "ft_pct": "Share of free throws made, 0 to 1.",
    "w_pct": "Share of the row's games won, 0 to 1.",
}

IDENTITY = {
    "gp": "Games played over the span the row covers.",
    "gs": "Games started over the span the row covers.",
    "w": "Games won, out of the games the row covers.",
    "l": "Games lost, out of the games the row covers.",
    "game_id": "NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20.",
    "team_id": "NBA Stats id of the team.",
    "home_team_id": "NBA Stats id of the home team.",
    "away_team_id": "NBA Stats id of the away team.",
    "player_id": "NBA Stats id of the player.",
    "person_id": "NBA Stats id of the player.",
    "player_name": "Player's full name.",
    "player": "Player's full name.",
    "first_name": "Player's first name.",
    "last_name": "Player's last name.",
    "nickname": "First name the player goes by, such as AJ.",
    "league_id": "League id; 20 is the G League.",
    "team_city": "City or region in the team's name, such as College Park.",
    "team_abbreviation": "Team's three-letter abbreviation, such as OSC.",
    "comment": "Why the player did not play, such as DNP - Coach's Decision; blank for a player who did.",
    "season_year": "Season as start year and two-digit end year, such as 2024-25.",
}

#: Tables whose counting stats are per-game averages with no argument to change that.
PER_GAME = {
    "commonplayerinfo",
    "fantasywidget",
    "playerfantasyprofilebargraph",
    "playerestimatedmetrics",
    "playerindex",
}
#: Leaderboards that rank players on one stat, over whatever span the call's scope arguments name.
LEADER_TILES = {"homepagev2", "leaderstiles"}
#: Tables with one row per player or team and game.
ONE_GAME = {"hustlestatsboxscore", "infographicfanduelplayer", "leaguegamelog", "playergamelog", "teamgamelog"}
SHOT_ZONES = {"shotchartdetail", "shotchartleaguewide", "shotchartlineupdetail"}

#: ``(schema, section or None for every section, column)`` -> text, read before the shared rules.
LOCAL = {
    # A team game log carries the season record as it stood after each game, not that game's result.
    ("teamgamelog", None, "w"): "Team's wins in the season so far, this game included.",
    ("teamgamelog", None, "l"): "Team's losses in the season so far, this game included.",
    ("teamgamelog", None, "w_pct"): "Team's winning share in the season so far, this game included, 0 to 1.",
    ("franchiseleaders", None, "pts"): "Points scored for the franchise by its career scoring leader.",
    ("franchiseleaders", None, "ast"): "Assists for the franchise by its career assists leader.",
    ("franchiseleaders", None, "reb"): "Rebounds for the franchise by its career rebounds leader.",
    ("franchiseleaders", None, "blk"): "Blocked shots for the franchise by its career blocks leader.",
    ("franchiseleaders", None, "stl"): "Steals for the franchise by its career steals leader.",
    ("teamdetails", None, "nickname"): "Team's name without the city, such as Lakers.",
    ("cumestatsteam", None, "nickname"): "Team's name without the city; blank on the row whose `city` is OPPONENTS.",
    ("cumestatsteam", "TotalTeamStats", "gs"): "Games started, summed over the team's players (five a game).",
}


def _frames(schema: str) -> dict:
    """The endpoint's committed capture, parsed to ``{section: frame}`` (``""`` for a single table)."""
    from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_result_sets

    path = _ROOT / "tests" / "fixtures" / "nbagl_stats" / "endpoints" / f"{schema}.json"
    out = parse_nba_stats_result_sets(json.loads(path.read_text(encoding="utf-8")))
    return out if isinstance(out, dict) else {"": out}


def _values(frames: dict, section: str, col: str) -> list[str]:
    fr = frames.get(section)
    if fr is None or col not in fr.columns:
        return []
    return [str(v) for v in fr[col].drop_nulls().to_list() if str(v).strip()]


def describe(schema: str, section: str, col: str, frames: dict, per_mode: str | None) -> str | None:
    """One column's sentence, or ``None`` when no rule covers it.

    Args:
        schema: endpoint slug, such as ``playergamelog``.
        section: result-set name, ``""`` for a single-table endpoint.
        col: column name as the parser emits it.
        frames: the endpoint's parsed capture, ``{section: frame}``.
        per_mode: the endpoint's per-mode argument name, if it has one.

    Returns:
        The description, or ``None``.
    """
    local = LOCAL.get((schema, section, col)) or LOCAL.get((schema, None, col))
    if local:
        return local
    values = _values(frames, section, col)
    if "Rankings" in section and col in ("gp", "gs"):
        return f"{IDENTITY[col][:-1]}, as text; NR where the source gives no count."
    role = {"Officials": "Official", "Coaches": "Coach"}.get(section)
    if role and col == "person_id":
        return f"NBA Stats id of the {role.lower()}."
    if role and col in ("first_name", "last_name"):
        return f"{role}'s {col.removesuffix('_name')} name."
    if col == "team_id" and section.startswith("CareerTotals") and values and set(values) == {"0"}:
        return "Always 0: a career row is not tied to one team."
    if col == "minutes" or (col == "min" and schema.startswith("boxscore")):
        team = " by the team's players together" if section.lower().find("team") >= 0 else ""
        # A set the capture left empty follows the endpoint's other sets.
        seen = values or [v for k in frames for v in _values(frames, k, col)]
        if seen and all(re.fullmatch(r"\d+:\d\d", v) for v in seen):
            return f"Minutes played{team}, as MM:SS text."
        if per_mode:
            return f"Minutes played{team}, in the unit `{per_mode}` selects."
        return f"Minutes played{team} in the game."
    if col in COUNTING:
        noun = COUNTING[col]
        if schema in SHOT_ZONES:
            return f"{noun} from the shot zone, league-wide."
        if schema in PER_GAME:
            return f"{noun} per game."
        if schema in LEADER_TILES:
            return f"{noun}, the stat the players are ranked on."
        if per_mode:
            return f"{noun}, in the unit `{per_mode}` selects."
        if col == "plus_minus":
            return f"{noun}."
        if schema in ONE_GAME or schema.startswith("boxscore"):
            return f"{noun} in the game."
        return f"{noun} over the games requested." if schema == "cumestatsteam" else f"{noun}."
    if col == "fg_pct" and schema in SHOT_ZONES:
        return "Share of field goals from the shot zone made league-wide, 0 to 1."
    if col in SHARES:
        return SHARES[col]
    if col == "team_name":
        if not values:
            fr = frames.get(section)
            if fr is not None and "team_city" in fr.columns:
                return "Team's name, given apart from the city in `team_city`."
            return "Name of the team the row belongs to."
        if any(" " in v for v in values):
            return "Team's full name, city included, such as College Park Skyhawks."
        return "Team's name without the city, such as Skyhawks."
    if col == "season_id":
        # A set the capture left empty follows the endpoint's other sets.
        seen = values or [v for k in frames for v in _values(frames, k, col)]
        if seen and all(len(v) == 5 and v.isdigit() for v in seen):
            return "Season id: one digit for the season type, then the start year; 22024 is the 2024-25 regular season."
        return IDENTITY["season_year"] if seen else None
    return IDENTITY.get(col)


def compose(rows: list[dict]) -> tuple[dict[str, dict[str, str]], Counter]:
    """``({"<schema>/nbagl": {column or "<section>.<column>": text}}, columns no rule covers)``."""
    import yaml

    doc = yaml.safe_load((_ROOT / "tools/codegen/endpoints/nbagl_stats.yaml").read_text(encoding="utf-8"))
    per_mode = {
        e["short"]: next((p["name"] for p in e.get("extra_params") or [] if p["name"].startswith("per_mode")), None)
        for e in doc["endpoints"]
    }
    cells: dict[str, dict[str, dict[str, str]]] = defaultdict(lambda: defaultdict(dict))
    skipped: Counter = Counter()
    parsed = {s: _frames(s) for s in sorted({r["schema"] for r in rows})}
    for r in rows:
        s, sec, col = r["schema"], r["section"], r["col"]
        text = describe(s, sec, col, parsed[s], per_mode.get(s))
        if text:
            cells[s][col][sec] = text
        else:
            skipped[col] += 1
    blank = {(r["schema"], r["col"]) for r in rows if r["col"] in skipped}
    out: dict[str, dict[str, str]] = {}
    for s, cols in cells.items():
        entry = {}
        for col, by_section in cols.items():
            # The commonest text goes under the bare name, a set that differs under ``<section>.<column>``. A
            # column some set leaves blank gets section keys only, so the blank stays visible.
            common = None if (s, col) in blank else Counter(by_section.values()).most_common(1)[0][0]
            if common:
                entry[col] = common
            entry.update({f"{sec}.{col}": t for sec, t in by_section.items() if t != common})
        out[f"{s}/{LEAGUE}"] = dict(sorted(entry.items()))
    return dict(sorted(out.items())), skipped


def main() -> None:
    import yaml

    from tools.codegen import extract_residual_columns as x

    rows = [r for r in x.deferred_columns() if r["bucket"] == BUCKET]
    out, skipped = compose(rows)
    print(f"blank cells {len(rows)}; described {len(rows) - sum(skipped.values())}; left {sum(skipped.values())}")
    with open("_nbagl_stats_descs.yaml", "w", encoding="utf-8") as fh:
        yaml.safe_dump(out, fh, sort_keys=False, allow_unicode=True, width=120)
    print("wrote _nbagl_stats_descs.yaml")


if __name__ == "__main__":
    main()
