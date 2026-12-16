"""One penalty per enforced foul, charged to its own team, as ESPN's NFL box counts them (real captures, offline)."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_situational_stats import create_situational_stats
from sportsdataverse.nfl import NFLPlayProcess
from sportsdataverse.nfl.nfl_pbp import (
    _nfl_enforced_fouls,
    _nfl_fouls_in_text,
    _nfl_parse_penalty_team_side,
    _nfl_penalty_first_down,
)

FIX = Path(__file__).parent / "fixtures"


def _process(game_id: int) -> tuple[pl.DataFrame, dict]:
    path = next(FIX.rglob(f"summary_{game_id}*.json.gz"))
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    game = proc.run_processing_pipeline()
    return proc.plays_frame, game["advBoxScore"]


@pytest.mark.parametrize(
    "game_id, before",
    [
        # plays that decline or offset one foul and enforce another: the count without them
        (401671772, {25: (6, 86), 14: (7, 60)}),
        (401772839, {21: (3, 32)}),
        (401030749, {11: (9, 72), 13: (9, 74)}),
        (401128067, {13: (11, 84)}),
    ],
)
def test_the_boxes_match_espns_penalties(game_id, before):
    plays, box = _process(game_id)
    espn = {r["team_id"]: (r["penalties"], r["penalty_yards"]) for r in box["espn_team"]}
    ours = {r["pos_team"]: (r["penalties"], r["penalty_yards"]) for r in box["team"]}
    for team, (n, yards) in before.items():
        assert espn[team] != (n, yards)
        assert ours[team] == espn[team]
    stats = create_situational_stats(plays, plays["homeTeamId"][0], plays["awayTeamId"][0])["teams"]
    assert {int(t): s["penalties_situational"]["accepted"] for t, s in stats.items()} == {
        t: n for t, (n, _) in espn.items()
    }


def test_a_play_with_one_foul_keeps_its_row():
    plays, _ = _process(401671772)
    negated = pl.col("penalty_declined").fill_null(False) | pl.col("penalty_offset").fill_null(False)
    single = plays.filter(pl.col("penalty_flag").fill_null(False) & ~negated)
    fouls = _nfl_enforced_fouls(plays)
    assert single.height > 5 and fouls.height == single.height + 2
    assert fouls.filter(pl.col("id").is_in(single["id"].to_list())).equals(single)


@pytest.mark.parametrize(
    "text, fouls",
    [
        # 251211022: the first foul is Washington's and was declined
        (
            "R.Swinton to ARI 49 for 10 yards (R.Cartwright). Penalty on WAS-M.Sellers, Ineligible Downfield Kick, "
            "declined. PENALTY on ARI-A.Francisco, Illegal Block Above the Waist, 10 yards, enforced at WAS 49.",
            [("ARI", 10)],
        ),
        # two enforced on one play
        (
            "PENALTY on TB-B.Kelly, Defensive Pass Interference, 41 yards, enforced at GB 40 - No Play. PENALTY on TB, "
            "Unsportsmanlike Conduct, 10 yards, enforced between downs.",
            [("TB", 41), ("TB", 10)],
        ),
        # a clause broken over lines, one yard, and yards given only in the foul's name (4011280544057)
        (
            "PENALTY on CAR-R.Manning, Holding,\r\n1 yard, enforced at CAR 1.\r\nPenalty on CAR-B, declined.",
            [("CAR", 1)],
        ),
        (
            "PENALTY on SEA-A, Face Mask (11 Yards), enforced at SEA 22. Penalty on SEA-B, Offside, declined.",
            [("SEA", 11)],
        ),
        ("PENALTY on NO-A.Prentice, Offensive Holding, offsetting, enforced at NO 24 - No Play.", []),
    ],
)
def test_the_fouls_a_text_enforces(text, fouls):
    assert _nfl_fouls_in_text(text) == fouls


def _play(text: str, **columns) -> pl.DataFrame:
    row = {
        "text": text,
        "penalty_flag": True,
        "penalty_declined": True,
        "penalty_offset": False,
        "penalized_team": 30,
        "penalty_team_id": 30,
        "yds_penalty": "10",
        "penalty_yards_signed": 10,
        "EPA_penalty": -0.8,
        "penalty_1st_conv": True,
        "end.down": 2,
        "def_pos_team": 34,
        "homeTeamId": 34,
        "awayTeamId": 30,
        "homeTeamAbbrev": "HOU",
        "awayTeamAbbrev": "JAX",
    }
    return pl.DataFrame([row | columns])


def test_two_fouls_split_the_play_between_their_teams():
    """The play's EPA stays on the first foul, its first down on the defense's, and "JAC" / "HST" are read."""
    text = "PENALTY on JAC-A, Holding, 10 yards, enforced at HST 40. PENALTY on HST-B, Roughing, 15 yards, enforced at HST 30."
    rows = _nfl_enforced_fouls(_play(text, penalty_declined=False))
    cols = [
        "penalized_team",
        "penalty_team_id",
        "yds_penalty",
        "penalty_yards_signed",
        "EPA_penalty",
        "penalty_1st_conv",
    ]
    assert rows.select(cols).rows() == [(30, 30, "10", 10, -0.8, None), (34, 34, "15", 15, None, True)]


def test_a_play_that_enforces_nothing_gives_no_row():
    assert _nfl_enforced_fouls(_play("Penalty on JAC-A, Holding, declined.")).height == 0


@pytest.mark.parametrize(
    "after, rows",
    [
        ("B.Favre pass incomplete.", []),  # 251113011: the 25-yard interference told before the reversal never stood
        ("PENALTY on JAC-A, Holding, 10 yards, enforced at HST 40.", [(30, 10)]),
        ("PENALTY on JAC-A, Holding, 5 yards, enforced at HST 40.", [(30, 5)]),
        ("PENALTY on HST-B, Offside, 5 yards, enforced at HST 40.", [(34, 5)]),
        # 401547417: retold as declined
        ("J.Love pass incomplete. Penalty on JAC-A, Holding, declined.", []),
    ],
)
def test_a_lone_foul_counts_only_if_it_survives_the_reversal(after, rows):
    text = f"PENALTY on JAC-A, Holding, 10 yards, enforced at HST 40.\r\nThe play was REVERSED. {after}"
    fouls = _nfl_enforced_fouls(_play(text, penalty_declined=False))
    assert fouls.select("penalized_team", "penalty_yards_signed").rows() == rows


def test_two_fouls_by_the_defense_give_one_first_down():
    text = (
        "PENALTY on HST-B, Interference, 20 yards, enforced at HST 40. PENALTY on HST-C, Roughing, 10 yards, enforced."
    )
    rows = _nfl_enforced_fouls(_play(text, penalty_declined=False, def_pos_team=34.0))
    assert rows.select("penalized_team", "penalty_1st_conv").rows() == [(34, True), (34, None)]


@pytest.mark.parametrize("ids", [{"def_pos_team": None}, {"homeTeamId": "34.0"}, {"homeTeamId": ""}])
def test_odd_ids_do_not_raise(ids):
    text = "PENALTY on HST-B, Interference, 20 yards, enforced at HST 40. Penalty on HST-C, Roughing, declined."
    assert _nfl_enforced_fouls(_play(text, **ids)).height == 1


def test_situational_windows_add_up_and_a_trimmed_frame_gives_none():
    plays, _ = _process(401671772)
    home, away = plays["homeTeamId"][0], plays["awayTeamId"][0]

    def accepted(window=None) -> dict:
        stats = create_situational_stats(plays, home, away, window_expr=window)["teams"]
        return {team: s["penalties_situational"]["accepted"] for team, s in stats.items()}

    quarters = [accepted(pl.col("period") == q) for q in sorted(plays["period"].unique().to_list())]
    assert {team: sum(q[team] for q in quarters) for team in accepted()} == accepted()
    assert create_situational_stats(plays, home, away, window_expr=pl.col("period") == 99) is None
    for column in ("homeTeamAbbrev", "homeTeamId", "def_pos_team"):
        assert create_situational_stats(plays.drop(column), home, away) is None


def test_a_play_without_text_keeps_its_row():
    play = _play("x", penalty_declined=False).with_columns(text=pl.lit(None, pl.Utf8))
    assert _nfl_enforced_fouls(play).equals(play)


@pytest.mark.parametrize(
    "after, first_down",
    [
        ("B.Favre pass incomplete.", False),
        (None, True),
        ("PENALTY on JAC-A, Holding, 25 yards, enforced at HST 40 - No Play.", False),
    ],
)
def test_a_reversed_foul_gives_no_first_down(after, first_down):
    """251113011: the box must not credit a first down to a foul it no longer counts."""
    foul = "PENALTY on HST-B, Defensive Pass Interference, 25 yards, enforced at HST 40 - No Play."
    text = f"{foul} The play was REVERSED. {after or foul}"
    play = _play(text, penalty_declined=False, penalized_team=34).with_columns(
        pl.lit(25).alias("statYardage"),
        pl.lit(10).alias("start.distance"),
        pl.lit(1).alias("start.down"),
        pl.lit("Penalty").alias("type.text"),
        *(pl.lit(False).alias(c) for c in ("kickoff_play", "punt", "touchdown", "change_of_pos_team")),
        penalty_no_play=pl.lit(True),
    )
    assert play.select(_nfl_penalty_first_down()).item() is first_down


@pytest.mark.parametrize("end_down, stands", [(1, True), (4, False), (None, False)])
def test_a_text_cut_off_at_256_characters_goes_by_the_next_down(end_down, stands):
    """3210280093564 (2012): the retelling stops before it reaches the foul; ESPN and nflverse count it."""
    told = "PENALTY on HST-B, Defensive Offside, 5 yards, enforced at HST 49 - No Play. The play was REVERSED. "
    text = told.rjust(200, "x") + "B.Gabbert pass deep right to J.Blackmon".ljust(56, "x")
    play = _play(text, penalty_declined=False).with_columns(pl.lit(end_down, pl.Int64).alias("end.down"))
    assert len(text) == 256 and _nfl_enforced_fouls(play).height == stands
    assert _nfl_enforced_fouls(play.with_columns(text=pl.col("text") + "x")).height == 0


@pytest.mark.parametrize(
    "text, home, away, side",
    [
        ("5 yard penalty on Miami.", "DEN", "MIA", "away"),
        ("15 yard penalty on Denver.", "DEN", "MIA", "home"),
        ("10 yard penalty on Giants.", "NYJ", "NYG", "away"),
        ("10 yard penalty on San Diego.", "SD", "OAK", "home"),
        ("10 yard penalty on St. Louis.", "SEA", "STL", "away"),
        ("5 yard penalty on Jax.", "JAX", "IND", "home"),
    ],
)
def test_the_2002_to_2004_texts_name_the_team(text, home, away, side):
    assert _nfl_parse_penalty_team_side({"text": text, "homeTeamAbbrev": home, "awayTeamAbbrev": away}) == side


@pytest.mark.parametrize(
    "named",
    (
        "ARI Arizona,ATL Atlanta,BAL Baltimore,BUF Buffalo,CAR Carolina,CHI Chicago,CIN Cincinnati,CLE Cleveland,"
        "DAL Dallas,DEN Denver,DET Detroit,NYG Giants,GB Green Bay,HOU Houston,IND Indy,NYJ Jets,MIA Miami,"
        "MIN Minnesota,OAK Oakland,PHI Philly,PIT Pittsburgh,SD San Diego,SEA Seattle,TB Tampa Bay,TEN Tennessee,"
        "WSH Washington"
    ).split(","),
)
def test_every_team_name_of_those_texts_is_its_own_team(named):
    abbr, name = named.split(" ", 1)
    row = {"text": f"5 yard penalty on {name}.", "homeTeamAbbrev": "KC", "awayTeamAbbrev": abbr}
    assert _nfl_parse_penalty_team_side(row) == "away"


def test_a_2002_game_charges_each_foul_to_the_team_its_text_names():
    """221013007, MIA @ DEN: "5 yard penalty on Miami." went to Denver."""
    plays, box = _process(221013007)
    named = plays.filter(pl.col("penalty_flag").fill_null(False)).select(
        "penalized_team",
        team=pl.col("text").str.extract(r"penalty on (\w+)"),
        yards=pl.col("text").str.extract(r"(\d+) yard penalty").cast(pl.Int64),
    )
    assert named.height > 5
    assert set(named.select("penalized_team", "team").rows()) == {(15, "Miami"), (7, "Denver")}
    ours = {(r["pos_team"], r["penalties"], r["penalty_yards"]) for r in box["team"]}
    assert ours == set(named.group_by("penalized_team").agg(pl.len(), pl.col("yards").sum()).rows())
