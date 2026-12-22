"""Offline tests for the ESPN rugby, rugby league, volleyball, water polo, field hockey and Australian football
families.

They reuse the cross-league parsers; what is checked here is what these payloads do differently: nested player
statistics (rugby), box-score labels without keys (Australian football) and each family's endpoint allowlist. The
payloads are real captures (``fixtures/espn/minor_team_sports.md`` names each URL and what was trimmed).
"""

from __future__ import annotations

import importlib
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse import _common_espn_parsers as cp
from tools.codegen import spec

FIXTURES = Path(__file__).parent / "fixtures" / "espn"
ENDPOINTS = Path(__file__).parent.parent / "tools" / "codegen" / "endpoints"


def _load(name: str) -> dict:
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))


#: capture directory -> (match id, home, home score, away, away score, venue)
FINALS = {
    "rugby/180659": (602514, "Ireland", "43", "Scotland", "21", "Aviva Stadium"),
    "rugby_league/3": (604844, "Panthers", "14", "Knights", "22", "Accor Stadium"),
    "australian_football/afl": (1133711, "Fremantle", "89", "Brisbane Lions", "96", "MCG"),
    "volleyball/womens-college-volleyball": (
        401933362,
        "Pittsburgh Panthers",
        "3",
        "Louisville Cardinals",
        "1",
        "Alamodome",
    ),
    "water_polo/mens-college-water-polo": (401932700, "UCLA Bruins", "17", "California Golden Bears", "11", None),
    "field_hockey/womens-college-field-hockey": (
        401920142,
        "Northwestern Wildcats",
        "3",
        "Maryland Terrapins",
        "1",
        None,
    ),
}

#: capture directory -> (player rows, team rows, statistics whose player values add up to the team's)
BOX_SCORES = {
    "rugby/180659": (46, 70, ["tries", "conversion_goals", "penalty_goals", "passes", "runs", "tackles", "offload"]),
    "rugby_league/3": (44, 52, ["tries", "conversion_goals", "penalty_goals", "passes", "runs", "offload"]),
    "australian_football/afl": (52, 56, ["kicks", "handballs", "disposals", "marks", "tackles", "goals", "hitouts"]),
}


@pytest.mark.parametrize("capture", FINALS)
def test_scoreboard_final(capture):
    row = cp.parse_scoreboard(_load(f"{capture}/site-v2/scoreboard")).row(0, named=True)
    got = tuple(
        row[c]
        for c in ("game_id", "home_display_name", "home_score", "away_display_name", "away_score", "venue_full_name")
    )
    assert got == FINALS[capture]
    assert row["status_type_completed"] is True
    assert row["home_winner"] is (int(row["home_score"]) > int(row["away_score"]))


@pytest.mark.parametrize("capture", BOX_SCORES)
def test_player_box_adds_up_to_the_team_box(capture):
    n_players, n_team, stats = BOX_SCORES[capture]
    payload = _load(f"{capture}/site-v2/summary")
    players = cp.parse_summary_boxscore_player(payload)
    team = cp.parse_summary_boxscore_team(payload)
    assert (players.height, team.height) == (n_players, n_team)
    assert players.schema["athlete_id"] == players.schema["team_id"] == pl.Int64
    assert players.select("athlete_id").is_unique().all()
    totals = team.select(
        "team_id", pl.col("stat_name").map_elements(cp.underscore, return_dtype=pl.String), "stat_display_value"
    )
    for stat in stats:
        # the AFL prints "--" for a named player who did not take the field
        assert set(players[stat].cast(pl.String).unique()) - {"--"}
        summed = players.group_by("team_id").agg(pl.col(stat).cast(pl.Float64, strict=False).sum()).sort("team_id")
        wanted = totals.filter(pl.col("stat_name") == stat).sort("team_id")
        assert wanted.height == 2, stat
        assert summed[stat].to_list() == wanted["stat_display_value"].cast(pl.Float64).to_list(), stat


def test_australian_football_player_columns_come_from_the_labels():
    payload = _load("australian_football/afl/site-v2/summary")
    # ESPN sends labels here and no keys; without a fallback the player rows would have no statistics
    assert not any(b.get("keys") for t in payload["boxscore"]["players"] for b in t["statistics"])
    df = cp.parse_summary_boxscore_player(payload)
    row = df.filter(pl.col("athlete_display_name") == "Shai Bolton").row(0, named=True)
    assert (row["disposals"], row["kicks"], row["handballs"], row["disposal_efficiency"]) == ("26", "17", "9", "57.7")


def test_rugby_player_statistics_are_numbers():
    df = cp.parse_summary_boxscore_player(_load("rugby/180659/site-v2/summary"))
    row = df.filter(pl.col("athlete_display_name") == "Jack Crowley").row(0, named=True)
    assert (row["athlete_position"], row["points"], row["conversion_goals"], row["metres"]) == ("FH", 13.0, 5.0, 23.0)


@pytest.mark.parametrize(
    "prefix, has, lacks",
    [
        ("rugby", {"scoreboard", "summary", "standings"}, set()),
        ("rugby_league", {"scoreboard", "summary", "standings"}, set()),
        ("australian_football", {"scoreboard", "summary", "standings"}, set()),
        ("volleyball", {"scoreboard", "summary", "standings"}, set()),
        # ESPN's standings for these two are empty
        ("water_polo", {"scoreboard", "summary"}, {"standings"}),
        ("field_hockey", {"scoreboard", "summary"}, {"standings"}),
    ],
)
def test_family_exposes_only_allowlisted_wrappers(prefix, has, lacks):
    mod = importlib.import_module(f"sportsdataverse.{prefix}")
    row = next(lg for lg in spec.load_leagues(ENDPOINTS / "leagues.yaml").leagues if lg.prefix == prefix)
    names = {n for n in dir(mod) if n.startswith(f"espn_{prefix}_")}
    assert len(names) == len(row.endpoints)
    assert {f"espn_{prefix}_{s}" for s in has} <= names
    assert not names & {f"espn_{prefix}_{s}" for s in lacks}
