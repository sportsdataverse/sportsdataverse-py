"""The shared play descriptors on real stats.nba.com playbyplayv3 payloads.

Counts are taken from the raw ``description`` / ``actionType`` text, independent of the adapter's patterns.
"""

from __future__ import annotations

import gzip
import json
import re
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_v3_descriptors import V3_DESCRIPTOR_SCHEMA, add_v3_descriptors

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nba_engine"
GAMES = ("0022200001", "0022400718", "0022500584")


def _raw(game: str) -> dict[str, Any]:
    d = FIXTURES / game
    plain = d / "playbyplayv3.json"
    text = plain.read_text() if plain.exists() else gzip.decompress((d / "playbyplayv3.json.gz").read_bytes()).decode()
    return json.loads(text)


def _parse(game: str) -> tuple[list[dict[str, Any]], pl.DataFrame]:
    raw = _raw(game)
    return raw["game"]["actions"], enhanced_pbp_from_payload(raw)


def _n(actions: list[dict[str, Any]], pattern: str) -> int:
    return sum(bool(re.search(pattern, a.get("description") or "")) for a in actions)


@pytest.mark.parametrize("game", GAMES)
def test_columns_and_dtypes(game: str) -> None:
    _, df = _parse(game)
    tail = df.select(list(V3_DESCRIPTOR_SCHEMA))
    assert df.columns[-len(V3_DESCRIPTOR_SCHEMA) :] == list(V3_DESCRIPTOR_SCHEMA)
    assert dict(tail.schema) == V3_DESCRIPTOR_SCHEMA
    # v3 types every row, so the event flags are never null
    for c in ("is_steal", "is_block", "is_blocked", "is_live_ball_turnover", "is_offensive_rebound", "is_team_play"):
        assert df[c].null_count() == 0, c


@pytest.mark.parametrize("game", GAMES)
def test_counts_match_the_payload(game: str) -> None:
    actions, df = _parse(game)
    # a steal / block is its own row with an empty actionType, right after the turnover / missed shot it credits
    steals = _n(actions, r"STEAL \(\d+ STL\)")
    blocks = _n(actions, r"BLOCK \(\d+ BLK\)")
    assert df["is_steal"].sum() == df["is_live_ball_turnover"].sum() == steals > 0
    assert df["is_block"].sum() == df["is_blocked"].sum() == blocks > 0
    assert df["assist_player_name"].is_not_null().sum() == _n(actions, r"\(\D+ \d+ AST\)")
    fouls = df.filter(pl.col("action_type") == "Foul")
    assert fouls.height and fouls["foul_class"].null_count() == 0
    # (P#.T#) on a foul counts fouls (on a turnover it counts turnovers and is not read); an offensive
    # foul is "(P#)" alone, since it never counts toward the team's penalty
    foul_text = [a.get("description") or "" for a in actions if a.get("actionType") == "Foul"]
    assert df["player_fouls"].is_not_null().sum() == sum(
        bool(re.search(r"\(P\d+(?:\.(?:T\d+|PN))?\)", t)) for t in foul_text
    )
    assert df["team_fouls_period"].is_not_null().sum() == sum(bool(re.search(r"\(P\d+\.T\d+\)", t)) for t in foul_text)
    tov = df.filter(pl.col("action_type") == "Turnover")
    assert tov["turnover_type_std"].null_count() == 0 and not (tov["turnover_type_std"] == "unspecified").any()
    # n-of-m on every free throw but the technical / flagrant singles
    numbered = sum(
        bool(re.search(r"\d of \d", a.get("subType") or "")) for a in actions if a.get("actionType") == "Free Throw"
    )
    assert df["ft_number"].is_not_null().sum() == numbered
    assert df["timeout_type"].is_not_null().sum() == df["is_timeout"].sum()
    # a team rebound ("Knicks Rebound") has no "(Off:n Def:m)" counter and team_id 0
    team_boards = sum(a.get("actionType") == "Rebound" and "Off:" not in (a.get("description") or "") for a in actions)
    assert df.filter(pl.col("is_rebound") & pl.col("is_team_play")).height == team_boards > 0


@pytest.mark.parametrize("game", GAMES)
def test_offensive_rebounds_agree_with_the_counters(game: str) -> None:
    # the payload's own per-player "(Off:n Def:m)" counter rises on an offensive board; the flag reads the
    # last miss's team instead, so the two are independent
    actions, df = _parse(game)
    last: dict[int, int] = {}
    off: list[int] = []
    player_boards: list[int] = []
    for a in actions:
        m = re.search(r"Off:(\d+)", a.get("description") or "")
        if a.get("actionType") != "Rebound" or not a.get("personId") or not m:
            continue
        player_boards.append(a["actionNumber"])
        if int(m.group(1)) > last.get(a["personId"], 0):
            off.append(a["actionNumber"])
        last[a["personId"]] = int(m.group(1))
    rows = df.filter(pl.col("action_number").is_in(player_boards))
    assert rows.height == len(player_boards) and off
    assert rows.filter(pl.col("is_offensive_rebound"))["action_number"].sort().to_list() == sorted(off)


def test_legacy_turnover_types() -> None:
    # Projected from sportsdataverse-data releases nba_stats_pbp (2001/04/05) and
    # wnba_stats_pbp (2004/17) on 2026-12-27. Each league's first action per
    # action_type/sub_type, keeping the original game IDs, action numbers and input flags.
    rows = pl.read_csv(FIXTURES / "legacy_turnovers.csv", schema_overrides={"game_id": pl.String})
    out = add_v3_descriptors(rows)
    turnovers = out.filter(pl.col("is_turnover"))
    labels = turnovers.select("sub_type", "turnover_type_std").unique()
    assert set(labels.rows()) == {
        ("Double Personal Turnover", "double_personal"),
        ("Opposite Basket Turnover", "opposite_basket"),
        ("Post Up Turnover", "post_up"),
        ("Punched Ball Turnover", "punched_ball"),
        ("Stolen Pass Turnover", "stolen_pass"),
        ("Swinging Elbows Turnover", "swinging_elbows"),
        ("Bad Pass", "bad_pass"),
        ("Foul", "offensive_foul"),
        ("Illegal Screen Turnover", "illegal_screen"),
        ("", "unspecified"),
    }
    assert out.filter(pl.col("is_foul"))["turnover_type_std"].to_list() == [None, None]


def test_input_kept_and_second_call_replaces() -> None:
    _, df = _parse("0022500584")
    base = df.drop(list(V3_DESCRIPTOR_SCHEMA))
    assert add_v3_descriptors(base).equals(df)
    assert add_v3_descriptors(df).equals(df)
    empty = add_v3_descriptors(base.clear())
    assert empty.height == 0 and dict(empty.select(list(V3_DESCRIPTOR_SCHEMA)).schema) == V3_DESCRIPTOR_SCHEMA


def test_games_never_link_across_a_boundary() -> None:
    # the last turnover of one game followed by the first steal of another: no live-ball link
    _, a = _parse("0022500584")
    _, b = _parse("0022400718")
    tov = a.filter(pl.col("action_type") == "Turnover").tail(1).drop(list(V3_DESCRIPTOR_SCHEMA))
    steal = b.filter(pl.col("is_steal")).head(1).drop(list(V3_DESCRIPTOR_SCHEMA))
    steal = steal.with_columns(
        pl.lit(tov["order_index"][0] + 1, dtype=steal.schema["order_index"]).alias("order_index")
    )
    same_game = steal.with_columns(pl.lit(tov["game_id"][0]).alias("game_id"))
    assert add_v3_descriptors(pl.concat([tov, same_game]))["is_live_ball_turnover"][0]
    assert not add_v3_descriptors(pl.concat([tov, steal]))["is_live_ball_turnover"][0]


def test_missing_columns_raise() -> None:
    _, df = _parse("0022500584")
    with pytest.raises(ValueError, match="action_type"):
        add_v3_descriptors(df.drop("action_type"))


def test_a_steal_named_on_the_turnover_row_is_not_a_steal_row() -> None:
    # v2-style text names both sides on one row ("X Bad Pass Turnover ... Y STEAL (1 STL)"): only the
    # empty-actionType row of its own is the steal, so the turnover row stays a turnover
    _, df = _parse("0022500584")
    rows = df.drop(list(V3_DESCRIPTOR_SCHEMA)).with_row_index("r")
    tov = df.with_row_index("r").filter(pl.col("is_live_ball_turnover")).row(0, named=True)
    steal_text = df.row(tov["r"] + 1, named=True)["description"]
    merged = rows.with_columns(
        pl.when(pl.col("r") == tov["r"])
        .then(pl.col("description") + " " + pl.lit(steal_text))
        .otherwise(pl.col("description"))
        .alias("description")
    ).drop("r")
    out = add_v3_descriptors(merged)
    assert not out["is_steal"][tov["r"]] and out["is_steal"].sum() == df["is_steal"].sum()


@pytest.mark.parametrize("game", GAMES)
def test_values_match_the_payload(game: str) -> None:
    actions, df = _parse(game)
    by_n = {r["action_number"]: r for r in df.iter_rows(named=True)}
    for a in actions:
        r, text, st = by_n[a["actionNumber"]], a.get("description") or "", a.get("subType") or ""
        if a["actionType"] == "Timeout":
            m = re.search(r"\((?:Full|Reg\.) ?(\d+) Short (\d+)\)", text)
            assert r["timeout_type"] == {
                "Regular": "full",
                "Short": "short",
                "Official": "official",
                "Coach Challenge": "challenge",
            }.get(st), text
            assert (r["timeouts_remaining_full"], r["timeouts_remaining_short"]) == (
                (int(m.group(1)), int(m.group(2))) if m else (None, None)
            )
        if a["actionType"] == "Foul":
            m = re.search(r"\(([A-Z]\.[^()]+)\)$", text)
            assert r["official_name"] == (m.group(1) if m else None), text
            assert r["in_penalty"] == ((".PN)" in text) if re.search(r"\(P\d+\.", text) else None), text
        if a["actionType"] == "Jump Ball":
            assert r["jump_ball_recoverer_name"] == (text.split("Tip to ", 1)[1] if "Tip to " in text else None)
        if a["actionType"] == "Instant Replay":
            # an "Altercation Ruling" reviews a scuffle and has no outcome
            words = (("Overturn", "overturned"), ("Stand", "stands"), ("Support", "supported"))
            assert r["challenge_outcome"] == next((v for w, v in words if w in st), None), st


@pytest.mark.parametrize("game", GAMES)
def test_deadball_rebounds_follow_a_nonfinal_miss(game: str) -> None:
    # the board after "MISS X Free Throw 1 of 2" is dead-ball; the one after the trip's last miss is live
    actions, df = _parse(game)
    expected: list[int] = []
    last_nonfinal = False
    for a in actions:
        text, st = a.get("description") or "", a.get("subType") or ""
        if a["actionType"] == "Missed Shot":
            last_nonfinal = False
        elif a["actionType"] == "Free Throw" and text.startswith("MISS "):
            m = re.search(r"(\d) of (\d)", st)
            last_nonfinal = bool(m) and int(m.group(1)) < int(m.group(2))
        elif a["actionType"] == "Rebound" and last_nonfinal:
            expected.append(a["actionNumber"])
    got = df.filter(pl.col("is_deadball_rebound"))["action_number"].sort().to_list()
    assert got == sorted(expected) and expected


def test_a_missed_technical_is_a_trip_of_one() -> None:
    # a non-final miss and its dead-ball board, then a missed technical (no "n of m") and its board: the
    # second board is live, not handed the first miss's dead-ball state
    _, df = _parse("0022500584")
    base = df.drop(list(V3_DESCRIPTOR_SCHEMA)).with_row_index("r")
    miss = base.filter(pl.col("description").str.starts_with("MISS ") & pl.col("sub_type").str.contains("1 of 2")).head(
        1
    )
    board = base.filter(pl.col("r") == miss["r"][0] + 1)
    tech = miss.with_columns(
        pl.lit("Free Throw Technical").alias("sub_type"),
        pl.col("description").str.replace(r"Free Throw 1 of 2", "Free Throw Technical"),
    )
    rows = pl.concat([miss, board, tech, board]).drop("r")
    rows = rows.with_columns(pl.int_range(pl.len(), dtype=rows.schema["order_index"]).alias("order_index"))
    assert add_v3_descriptors(rows)["is_deadball_rebound"].to_list() == [False, True, False, False]


def test_a_foul_without_an_official_and_a_row_without_a_team() -> None:
    # a counter is not an official ("... P.FOUL (P1.T2)" names none), and a rebound carrying neither a
    # team nor a person is not a team play
    _, df = _parse("0022500584")
    base = df.drop(list(V3_DESCRIPTOR_SCHEMA))
    foul = base.filter((pl.col("action_type") == "Foul") & pl.col("description").str.contains(r"\(P\d+\.T\d+\)")).head(
        1
    )
    foul = foul.with_columns(pl.col("description").str.replace(r" \([A-Z]\.[^()]+\)$", ""))
    board = base.filter(pl.col("is_rebound") & (pl.col("team_id") == 0)).head(1)
    nobody = board.with_columns(pl.lit(0, dtype=board.schema["person_id"]).alias("person_id"))
    no_team = board.with_columns(pl.lit(None, dtype=board.schema["team_id"]).alias("team_id"))
    out = add_v3_descriptors(pl.concat([foul, board, nobody, no_team]))
    assert out["official_name"][0] is None and out["player_fouls"][0] is not None
    assert out["is_team_play"].to_list() == [False, True, False, False]  # never null


ALL_V3 = sorted(p.parent for p in (FIXTURES.parent).glob("*_engine/*/playbyplayv3.json*"))


@pytest.mark.parametrize("game_dir", ALL_V3, ids=lambda p: f"{p.parent.name}/{p.name}")
def test_every_league_is_labelled(game_dir: Path) -> None:
    # NBA (incl. the legacy dialect), WNBA and G League: a label is missing only where the text names none
    plain = game_dir / "playbyplayv3.json"
    raw = plain.read_bytes() if plain.exists() else gzip.decompress((game_dir / "playbyplayv3.json.gz").read_bytes())
    df = enhanced_pbp_from_payload(json.loads(raw))
    assert df.filter(pl.col("is_foul") & pl.col("foul_class").is_null()).height == 0
    unlabelled = df.filter((pl.col("action_type") == "Violation") & pl.col("violation_type").is_null())
    assert set(unlabelled["sub_type"]) <= {"", "Violation"}  # these name no violation
    unclassed = df.filter(pl.col("is_timeout") & pl.col("timeout_type").is_null())
    assert set(unclassed["sub_type"]) <= {"Reset"}  # the WNBA's, unclassed on ESPN too
    unnumbered = df.filter(pl.col("is_free_throw") & pl.col("ft_number").is_null())
    # G League "Free Throw 2PT" is 1 of 1; a technical or a bare (older) "Free Throw Clear Path" names no "n of m"
    assert set(unnumbered["sub_type"]) <= {"Free Throw Technical", "Free Throw Clear Path", ""}
    unspecified = df.filter(pl.col("is_turnover") & (pl.col("turnover_type_std") == "unspecified"))
    assert set(unspecified["sub_type"]) <= {""}
    no_ruling = df.filter((pl.col("action_type") == "Instant Replay") & pl.col("challenge_outcome").is_null())
    assert set(no_ruling["sub_type"]) <= {"Altercation Ruling", "Replay Center"}


def test_the_widened_shared_spellings() -> None:
    # v3 spells three classes its own way; the shared tables (ESPN too) read both spellings alike
    from sportsdataverse._basketball_pbp_flags import _FOUL_CLASS, _TURNOVER_TYPE, _first_match

    text = pl.Series(
        ["defense 3 second", "defensive 3-seconds", "flagrant type 2", "flagrant foul type 2", "flagrant type 1"]
    )
    assert pl.select(_first_match(pl.lit(text), _FOUL_CLASS)).to_series().to_list() == [
        "defensive_three_seconds",
        "defensive_three_seconds",
        "flagrant_2",
        "flagrant_2",
        "flagrant_1",
    ]
    tov = pl.Series(["discontinue dribble", "discontinued dribble"])
    assert set(pl.select(_first_match(pl.lit(tov), _TURNOVER_TYPE)).to_series()) == {"discontinued_dribble"}
    # and on the real rows: 0011700042's "Defense 3 Second", 0022400718's "Flagrant Type 2"
    for game, sub_type, label in (
        ("0011700042", "Defense 3 Second", "defensive_three_seconds"),
        ("0022400718", "Flagrant Type 2", "flagrant_2"),
    ):
        rows = _parse(game)[1].filter(pl.col("sub_type") == sub_type)
        assert rows.height and set(rows["foul_class"]) == {label}


def test_a_double_lane_violation_is_labelled() -> None:
    # 0029600750 (2nd 11:51) "Edwards Violation:Double Lane"; published WNBA v3 pbp spells it the same (495 rows)
    rows = _parse("0029600750")[1].filter(
        (pl.col("action_type") == "Violation") & (pl.col("sub_type") == "Double Lane")
    )
    assert rows.height == 1 and rows["violation_type"].to_list() == ["double_lane"]


def _v3_rows(plays: list[tuple[str, str, int, int, str, str]]) -> pl.DataFrame:
    """A payload of ``(clock, actionType, teamId, personId, playerName, description)`` plays, parsed."""
    keys = ("clock", "actionType", "teamId", "personId", "playerName", "description")
    template = _raw("0022500584")["game"]["actions"][5]
    actions = [
        {**template, "subType": "", **dict(zip(keys, p, strict=True)), "actionNumber": i, "actionId": i}
        for i, p in enumerate(plays, start=1)
    ]
    return enhanced_pbp_from_payload({"game": {"gameId": "0022500584", "actions": actions}})


def test_a_rebound_listed_before_its_miss_takes_its_side_from_the_counter() -> None:
    # 0022600102 (2026-27), 1st 7:03: Dunn's defensive board of Doncic's miss is listed first, after a Clippers miss
    lac, lal = 1610612746, 1610612747
    df = _v3_rows(
        [
            ("PT07M40.00S", "Missed Shot", lac, 1627739, "Dunn", "MISS Dunn 26' 3PT Jump Shot"),
            ("PT07M38.00S", "Rebound", lac, 1627739, "Dunn", "Dunn REBOUND (Off:0 Def:1)"),
            ("PT07M03.00S", "Missed Shot", lal, 1629029, "Doncic", "MISS Doncic 13' Turnaround Fadeaway Shot"),
            ("PT07M03.00S", "Rebound", lac, 1627739, "Dunn", "Dunn REBOUND (Off:0 Def:2)"),
            # one instant, two boards: both rows print the later count, so the first side comes from the counter's rise
            # and the second from the miss
            ("PT06M36.00S", "Missed Shot", lal, 1628436, "Kornet", "MISS Kornet 2' Layup"),
            ("PT06M36.00S", "Rebound", lal, 1628436, "Kornet", "Kornet REBOUND (Off:2 Def:0)"),
            ("PT06M36.00S", "Missed Shot", lal, 1628436, "Kornet", "MISS Kornet Tip Dunk Shot"),
            ("PT06M35.00S", "Rebound", lal, 1628436, "Kornet", "Kornet REBOUND (Off:2 Def:0)"),
            ("PT06M20.00S", "Rebound", lal, 0, "", "Lakers Rebound"),
            # his offensive count is up from the board before, not from this one, which is listed before its miss
            ("PT05M50.00S", "Missed Shot", lac, 1627739, "Dunn", "MISS Dunn 2' Layup"),
            ("PT05M49.00S", "Rebound", lac, 1627739, "Dunn", "Dunn REBOUND (Off:1 Def:2)"),
            ("PT05M20.00S", "Rebound", lac, 1627739, "Dunn", "Dunn REBOUND (Off:1 Def:3)"),
        ]
    )
    boards = df.filter(pl.col("is_rebound") == True).select("description", "is_offensive_rebound").rows()
    assert boards == [
        ("Dunn REBOUND (Off:0 Def:1)", False),
        ("Dunn REBOUND (Off:0 Def:2)", False),
        ("Kornet REBOUND (Off:2 Def:0)", True),
        ("Kornet REBOUND (Off:2 Def:0)", True),
        ("Lakers Rebound", True),
        ("Dunn REBOUND (Off:1 Def:2)", True),
        ("Dunn REBOUND (Off:1 Def:3)", False),
    ]


def test_a_block_of_a_heave_names_its_blocker() -> None:
    # 0022500032 (2025-26): the heave belongs to the team, and the block row came with no player; the box has Castle's
    sas, hou = 1610612759, 1610612745
    castle = ("PT00M01.00S", "Free Throw", sas, 1642264, "Castle", "Castle Free Throw 1 of 1 (8 PTS)")
    heave = ("PT00M00.10S", "Heave", 0, 0, "", "ROCKETS Heave")
    block = ("PT00M00.10S", "", 0, 0, "", "Castle BLOCK (1 BLK)")
    want = pl.col("is_block") == True
    row = _v3_rows([castle, heave, block]).filter(want).select("person_id", "team_id", "player_name").rows()
    assert row == [(1642264, sas, "Castle")]
    # two players of that name in the game: no way to tell, so the row stays as the feed sent it
    other = ("PT00M02.00S", "Free Throw", hou, 1, "Castle", "Castle Free Throw 1 of 1 (1 PTS)")
    row = _v3_rows([castle, other, heave, block]).filter(want).select("person_id", "team_id", "player_name").rows()
    assert row == [(0, 0, "")]
