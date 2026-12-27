"""A substitution never leaves the player who went off in the lineup, however the feed spells the one coming on.

Fixtures (``tests/fixtures/nba_sub_names``, README there; none synthetic): the raw ``playbyplayv3``,
``boxscoretraditionalv3``, ``boxscoretraditionalv3_period`` and ``gamerotation`` payloads of ten games, most of whose
``SUB: X FOR Y`` rows name a player the box score spells another way. The rotation, which lists
every stint by player id, is the oracle where the league published one.
"""

from __future__ import annotations

import gzip
import json
import logging
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.nba import nba_lineups
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_lineups import (
    boxscore_home_away,
    parse_rotation_resultsets,
    players_on_court_from_pbp,
    players_on_court_from_quarter_boxscores,
    players_on_court_from_rotation,
)

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "nba_sub_names"
#: game_id -> rows whose ten players match the rotation: (rows, before the fix with the pbp producer, after it).
ROTATION = {
    "0021600966": (517, 440, 513),  # "Nene" (box "Nene Hilario")
    "0021800869": (515, 431, 507),  # "Kanter" (box "Freedom")
    "0022000829": (458, 377, 445),  # "Ca. Martin" / "Co. Martin": twins on one team
    "0022300598": (603, 510, 584),  # "Je. Green" / "Ja. Green"
    "1021900126": (423, 361, 420),  # "Parker" and "Ndour" (box "Parker-Tyus", "Ndour-Fall")
}
#: A 2014 WNBA game: Faulkner starts the second quarter, never touches the ball and is known only from her substitution.
SILENT_STARTER = "1041400203"
#: game_id -> (the id its plays give a player, the box score's id for the player, their minutes in the box score).
TWO_IDS = {
    "1029800113": (100069, 100374, "35:00"),  # Penny Moore, whom the plays also call "McCray, Nikki ("
    "0029601099": (775, 511, "17:18"),  # Melvin Booker, whose plays have no name
    "0029600021": (471, 1489, "27:17"),  # Lionel Simmons, the same
}
SIDES = {side: [f"{side}_player_{i}" for i in range(1, 6)] for side in ("home", "away")}


def _raw(game_id: str, endpoint: str) -> dict[str, Any]:
    return json.loads(gzip.decompress((FIX / game_id / f"{endpoint}.json.gz").read_bytes()))


def _pbp(game_id: str) -> pl.DataFrame:
    return enhanced_pbp_from_payload(_raw(game_id, "playbyplayv3"), league_id=game_id[:2])


def _lineups(game_id: str, pbp: pl.DataFrame, source: str) -> pl.DataFrame:
    box = _raw(game_id, "boxscoretraditionalv3")
    home, away = boxscore_home_away(box)
    if source == "pbp":
        return players_on_court_from_pbp(pbp, box, home_team_id=home, away_team_id=away)
    periods = {int(k): v for k, v in _raw(game_id, "boxscoretraditionalv3_period").items()}
    return players_on_court_from_quarter_boxscores(pbp, periods, box, home_team_id=home, away_team_id=away)


def _still_on(game_id: str, pbp: pl.DataFrame, lineups: pl.DataFrame) -> list[str]:
    """The substitutions whose outgoing player is on the floor in the first row after their clock tick."""
    home, _ = boxscore_home_away(_raw(game_id, "boxscoretraditionalv3"))
    rows = pbp.sort("order_index").to_dicts()
    on = lineups.sort("order_index").to_dicts()
    tick = [(r["period"], r["seconds_remaining"]) for r in rows]
    out = []
    for i, r in enumerate(rows):
        after = next((j for j in range(i, len(rows)) if tick[j] != tick[i]), None)
        if not r["is_substitution"] or after is None or tick[after][0] != tick[i][0]:
            continue
        cols = SIDES["home" if r["team_id"] == home else "away"]
        if r["person_id"] in [on[after][c] for c in cols]:
            out.append(r["description"])
    return out


def _duplicated(lineups: pl.DataFrame) -> int:
    """Rows on which one side shows a player twice."""
    return sum(
        len(known) != len(set(known))
        for row in lineups.iter_rows(named=True)
        for known in [[row[c] for c in cols if row[c] is not None] for cols in SIDES.values()]
    )


@pytest.mark.parametrize("source", ["pbp", "quarter_box"])
@pytest.mark.parametrize("game_id", list(ROTATION))
def test_lineups_follow_the_rotation(game_id: str, source: str) -> None:
    """A lower count than the one observed means a substitution was read wrong; never lower the numbers."""
    pbp = _pbp(game_id)
    lineups = _lineups(game_id, pbp, source).sort("order_index")
    home, away = boxscore_home_away(_raw(game_id, "boxscoretraditionalv3"))
    oracle = players_on_court_from_rotation(
        pbp, parse_rotation_resultsets(_raw(game_id, "gamerotation")), home_team_id=home, away_team_id=away
    ).sort("order_index")
    agree = sum(
        all({a[c] for c in cols} == {b[c] for c in cols} for cols in SIDES.values())
        for a, b in zip(lineups.to_dicts(), oracle.to_dicts(), strict=True)
    )
    rows, before, after = ROTATION[game_id]
    assert before < after <= agree
    assert lineups.height == rows
    assert _still_on(game_id, pbp, lineups) == []
    assert _duplicated(lineups) == 0


@pytest.mark.parametrize("seated", [True, False], ids=["minutes", "gap-fill"])
@pytest.mark.parametrize("source", ["pbp", "quarter_box"])
def test_a_silent_starter_is_never_replaced_by_a_player_already_on(
    source: str, seated: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The unknown fifth starter is found from her box score minutes or her exit; nobody is seated twice instead."""
    if not seated:  # the gap fill on its own, as in a game whose box score has no minutes
        monkeypatch.setattr(nba_lineups, "_seat_by_minutes", lambda *args: None)
    pbp = _pbp(SILENT_STARTER)
    lineups = _lineups(SILENT_STARTER, pbp, source)
    assert _duplicated(lineups) == 0
    assert _still_on(SILENT_STARTER, pbp, lineups) == []


@pytest.mark.parametrize("source", ["pbp", "quarter_box"])
def test_an_unnamed_player_is_found_from_the_next_play(
    source: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """With no name resolved at all, the outgoing player still leaves and the slot fills from the feed or stays null."""
    monkeypatch.setattr(nba_lineups, "_sub_name_map", lambda *args, **kwargs: {})
    game_id = "0022300598"
    pbp = _pbp(game_id)
    with caplog.at_level(logging.WARNING, logger="sportsdataverse.nba.nba_lineups"):
        lineups = _lineups(game_id, pbp, source)
    assert any("no player named" in r.getMessage() for r in caplog.records)
    assert _duplicated(lineups) == 0
    assert _still_on(game_id, pbp, lineups) == []


@pytest.mark.parametrize("game_id", list(TWO_IDS))
def test_a_player_with_two_ids_holds_one_spot(game_id: str) -> None:
    """The plays carry the box score's id, so the player never fills two of the side's five spots.

    Observed for Penny Moore: 49.15 minutes on the floor in a 40-minute game under both ids (103 of 504 rows held
    both), and 35.02 under one, against 35:00 in the box score.
    """
    play_id, box_id, minutes = TWO_IDS[game_id]
    pbp = _pbp(game_id)
    box = _raw(game_id, "boxscoretraditionalv3")["boxScoreTraditional"]
    raw_ids = {a["personId"] for a in _raw(game_id, "playbyplayv3")["game"]["actions"]}
    listed = {p["personId"]: p for side in ("homeTeam", "awayTeam") for p in box[side]["players"]}
    assert play_id in raw_ids and box_id not in raw_ids and play_id not in listed
    assert play_id not in pbp["person_id"].to_list()

    lineups = _lineups(game_id, pbp, "pbp").sort("order_index").to_dicts()
    on = [{row[c] for cols in SIDES.values() for c in cols} for row in lineups]
    assert all(len(ids) == 10 and ids <= set(listed) for ids in on)
    seconds = 0.0
    rows = pbp.sort("order_index").to_dicts()
    for row, following, ids in zip(rows, rows[1:], on[1:], strict=False):
        if row["period"] == following["period"] and box_id in ids:
            seconds += row["seconds_remaining"] - following["seconds_remaining"]
    assert listed[box_id]["statistics"]["minutes"] == minutes
    played = int(minutes[:2]) * 60 + int(minutes[3:])
    assert abs(seconds - played) <= 5, seconds


def test_a_replay_ruling_keeps_its_number() -> None:
    """Replay rows have no team and a ``person_id`` that is no player: 775 here, which is Booker only in 1996-97."""
    raw = [a for a in _raw("0021900696", "playbyplayv3")["game"]["actions"] if a["personId"] == 775]
    assert [a["teamId"] for a in raw] == [0]
    ids = _pbp("0021900696")["person_id"].to_list()
    assert ids.count(775) == 1 and 511 not in ids
