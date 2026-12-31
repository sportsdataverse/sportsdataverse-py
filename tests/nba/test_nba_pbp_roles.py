"""The assister, blocker and stealer columns of ``playbyplayv3``, against each game's box score and the live feed.

The games are every committed capture that holds both the whole ``playbyplayv3`` and its ``boxscoretraditionalv3``:
the NBA, the WNBA and the G League, from 1996-97 to 2026-27.
"""

from __future__ import annotations

import gzip
import json
from collections import Counter
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.nba.nba_enhanced_pbp import _PLAY_ID_FIXES
from sportsdataverse.nba.nba_pbp_roles import ROLE_COLUMNS, play_roles
from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_result_sets

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
PLAYS = {path.parent.name: path for path in FIXTURES.glob("**/playbyplayv3.json*") if (path.parent.name != "endpoints")}
ROLES = {"assist": "assists", "block": "blocks", "steal": "steals"}
COLUMNS = [f"{role}_{what}" for role in ROLES for what in ("person_id", "player_name")]


def _read(path: Path) -> dict[str, Any]:
    text = gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_bytes()
    payload: dict[str, Any] = json.loads(text)
    return payload.get("payload", payload)


def _box(path: Path) -> Path | None:
    return next(iter(path.parent.glob("boxscoretraditionalv3.json*")), None)


WITH_BOX = sorted(game for game, path in PLAYS.items() if _box(path))
#: Assists whose id stays null: two teammates write their names the same way (three Robinsons and two Smiths).
UNSETTLED = {"0021401102": 3, "2052100022": 4}


@pytest.mark.parametrize("game", WITH_BOX)
def test_every_assist_block_and_steal_is_its_box_score_player(game: str) -> None:
    plays = parse_nba_stats_result_sets(_read(PLAYS[game]))
    box = parse_nba_stats_result_sets(_read(_box(PLAYS[game])))["PlayerStats"]
    for role, stat in ROLES.items():
        ids, names = plays[f"{role}_person_id"], plays[f"{role}_player_name"]
        want = Counter({r["person_id"]: r[stat] for r in box.iter_rows(named=True) if r[stat]})
        # the feed files a few players' plays under a second id of theirs: known since the enhanced play-by-play
        got = Counter(_PLAY_ID_FIXES.get(i, i) for i in ids.drop_nulls())
        assert names.count() == want.total(), role
        missing = UNSETTLED.get(game, 0) if role == "assist" else 0
        assert not got - want, role
        assert (want - got).total() == missing, role


def test_the_games_measured() -> None:
    """The totals the docs quote: 38 games, 1,753 assists (1,746 with an id), 420 blocks, 674 steals."""
    frames = [parse_nba_stats_result_sets(_read(PLAYS[game])).select(COLUMNS) for game in WITH_BOX]
    counts = pl.concat(frames).count().row(0)
    assert (len(frames), *counts) == (38, 1746, 1753, 420, 420, 674, 674)


@pytest.mark.parametrize("game", ["0022100001", "0022200001", "0022300001"])
def test_the_roles_are_the_live_feeds(game: str) -> None:
    """Every action where the live feed names an assister, blocker or stealer has the same person, and no other has one."""
    plays = parse_nba_stats_result_sets(_read(PLAYS[game]))
    live = json.loads((PLAYS[game].parent / "cdn_playbyplay.json").read_text(encoding="utf-8"))["game"]["actions"]
    for role in ROLES:
        want = {a["actionNumber"]: a[f"{role}PersonId"] for a in live if a.get(f"{role}PersonId")}
        got = plays.filter(pl.col(f"{role}_person_id").is_not_null()).select("action_number", f"{role}_person_id")
        assert len(want) > 5
        assert dict(got.rows()) == want


def test_the_columns_are_added_after_the_feeds_and_change_none() -> None:
    payload = _read(PLAYS["0022200001"])
    plays = parse_nba_stats_result_sets(payload)
    assert plays.columns[-6:] == COLUMNS
    assert plays.height == len(payload["game"]["actions"])
    assert plays["person_id"].to_list() == [a["personId"] for a in payload["game"]["actions"]]
    assert plays.schema["assist_person_id"] == pl.Int64 and plays.schema["assist_player_name"] == pl.String
    pandas = parse_nba_stats_result_sets(payload, return_as_pandas=True)
    assert str(pandas["block_person_id"].dtype) == "Int64"


def test_a_game_without_a_role_keeps_the_columns_types() -> None:
    payload = _read(PLAYS["0022200001"])
    opening = {"game": {**payload["game"], "actions": payload["game"]["actions"][:2]}}
    plays = parse_nba_stats_result_sets(opening)
    assert plays.select(COLUMNS).null_count().row(0) == (2,) * 6
    assert [plays.schema[c] for c in COLUMNS] == [pl.Int64, pl.String] * 3


def test_a_name_of_the_day_finds_the_player() -> None:
    """0021800143: the feed calls 202683 "Freedom" today, and his 2018 rows and assists "Kanter"."""
    plays = parse_nba_stats_result_sets(_read(PLAYS["0021800143"]))
    kanter = plays.filter(pl.col("assist_player_name") == "Kanter")
    assert kanter["assist_person_id"].to_list() == [202683] * 7
    assert plays.filter(pl.col("person_id") == 202683)["player_name"].unique().to_list() == ["Freedom"]


def test_a_block_of_a_heave_is_the_one_player_of_that_name() -> None:
    """0022500032 (2025-26): the heave is the team's and the block row has no person; the box score has it as Castle's."""
    rows = [
        (770, "Free Throw", 1610612759, 1642264, "Castle", "Castle Free Throw 1 of 1 (8 PTS)"),
        (772, "Heave", 0, 0, "", "ROCKETS Heave"),
        (772, "", 0, 0, "", "Castle BLOCK (1 BLK)"),
    ]
    keys = ("actionNumber", "actionType", "teamId", "personId", "playerName", "description")
    actions = [dict(zip(keys, row, strict=True)) for row in rows]
    assert play_roles(actions)["blockPersonId"].to_list() == [None, 1642264, None]


def test_a_doubtful_row_of_a_real_game_gives_no_id() -> None:
    """0022200001 with one of its own rows changed or repeated: the count of rows holds and no id is guessed."""
    actions = _read(PLAYS["0022200001"])["game"]["actions"]
    before = play_roles(actions)
    shot = before["blockPersonId"].is_not_null().arg_true()[0]
    number = actions[shot]["actionNumber"]
    credit = next(i for i, a in enumerate(actions) if a["actionNumber"] == number and " BLOCK (" in a["description"])

    def with_row(i: int, **changes: Any) -> pl.DataFrame:
        return play_roles([*actions[:i], {**actions[i], **changes}, *actions[i + 1 :]])

    # the block credited to the team, under the team's id
    team = with_row(credit, personId=actions[credit]["teamId"], playerName="")
    assert team["blockPersonId"][shot] is None and team["blockPlayerName"][shot] == before["blockPlayerName"][shot]
    # one number on two block rows, then on two missed shots, points to no single play
    for twice in (credit, shot):
        roles = play_roles([*actions, actions[twice]])
        assert roles.height == len(actions) + 1
        assert roles["blockPersonId"][shot] is None and roles["blockPlayerName"][shot] is None


def test_an_assist_needs_the_players_own_name() -> None:
    """0021800143: "Kanter" is found by rows such as "Kanter REBOUND"; a longer surname or the shooter is not him."""
    actions = _read(PLAYS["0021800143"])["game"]["actions"]
    longer = [
        {**a, "description": a["description"].replace("Kanter ", "Kanter Davis ", 1)} if a["personId"] == 202683 else a
        for a in actions
    ]
    kanter = play_roles(longer).filter(pl.col("assistPlayerName") == "Kanter")
    assert kanter["assistPersonId"].to_list() == [None] * 7
    made = next(a for a in actions if a["actionType"] == "Made Shot" and " AST)" in a["description"])
    own = {**made, "description": f"{made['playerName']} 2' Layup (2 PTS) ({made['playerName']} 1 AST)"}
    assert play_roles([own])["assistPersonId"].to_list() == [None]


def test_a_field_the_feed_sends_is_kept() -> None:
    payload = _read(PLAYS["0022200001"])
    game = payload["game"]
    sent = {"game": {**game, "actions": [{**game["actions"][0], "blockPersonId": 7}, *game["actions"][1:]]}}
    plays = parse_nba_stats_result_sets(sent)
    assert plays.height == len(game["actions"])
    assert plays["block_person_id"].drop_nulls().to_list() == [7]
    assert plays["steal_person_id"].equals(parse_nba_stats_result_sets(payload)["steal_person_id"])


def test_a_malformed_action_gives_no_role() -> None:
    actions: list[dict[str, Any]] = [{}, {"actionNumber": {}, "actionType": 3, "description": ["x"], "personId": "?"}]
    roles = play_roles(actions)
    assert roles.columns == list(ROLE_COLUMNS)
    assert roles.null_count().row(0) == (2,) * 6
    assert play_roles([]).schema == pl.Schema(ROLE_COLUMNS)


def test_two_teammates_of_one_name_are_two_whatever_rows_they_have() -> None:
    """2052100022 has two Smiths on one team: with only the fouls and turnovers of one left, no id is guessed."""
    actions = _read(PLAYS["2052100022"])["game"]["actions"]
    events = ("REBOUND ", "BLOCK ", "STEAL ", "Free Throw ")
    kept = [
        a
        for a in actions
        if a["personId"] != 1630765
        or not (a["description"].startswith("MISS ") or a["shotDistance"] or any(e in a["description"] for e in events))
    ]
    assert 0 < sum(a["personId"] == 1630765 for a in kept) < sum(a["personId"] == 1630765 for a in actions)
    smith = play_roles(kept).filter(pl.col("assistPlayerName") == "Smith")
    assert smith.height == 4 and smith["assistPersonId"].null_count() == 4


@pytest.mark.parametrize(
    "person", ["9" * 5000, "9" * 19, 2**63, -(2**63) - 1], ids=["5000 digits", "19 digits", "over", "under"]
)
def test_a_number_no_column_holds_gives_no_id(person: int | str) -> None:
    """One bad cell in a real game costs that cell, not the frame."""
    actions = _read(PLAYS["0022200001"])["game"]["actions"]
    before = play_roles(actions)
    after = play_roles([{**actions[0], "personId": person}, *actions[1:]])
    assert after.equals(before)


def test_a_game_without_a_play_has_the_role_columns() -> None:
    game = _read(PLAYS["0022200001"])["game"]
    plays = parse_nba_stats_result_sets({"game": {**game, "actions": []}})
    assert plays.height == 0 and "game_id" in plays.columns
    assert {c: plays.schema.get(c) for c in COLUMNS} == dict(zip(COLUMNS, [pl.Int64, pl.String] * 3, strict=True))
    # with nothing at all the frame has no column, so the wrapper gives its whole documented table
    assert parse_nba_stats_result_sets({"game": {"actions": []}}).columns == []
