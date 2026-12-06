"""SDV extension columns on the Shield (model_pbp) build: real play text, the build path, and the 2002 grammar."""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl

from sportsdataverse.nfl.shield_pbp.build import build_pbp
from sportsdataverse.nfl.shield_pbp.extras import _OUTPUTS, add_sdv_extras

FIX = Path(__file__).resolve().parents[2] / "fixtures" / "nfl_shield"


@cache
def _game(name: str) -> pl.DataFrame:
    return build_pbp(json.loads(gzip.decompress((FIX / f"{name}.json.gz").read_bytes())))


def _frame(*desc: str | None, **cols) -> pl.DataFrame:
    return add_sdv_extras(pl.DataFrame({"game_id": ["g"] * len(desc), "desc": list(desc), **cols}))


def test_the_build_appends_the_extras_last_and_a_recompute_changes_nothing():
    df = _game("2024_01_BAL_KC")
    assert df.columns[-len(_OUTPUTS) :] == list(_OUTPUTS)
    assert add_sdv_extras(df).equals(df)
    flags = ("penalty_declined", "replay_assist", "injury_mention", "eligible_report", "direct_snap", "rz_play")
    assert all(df.schema[c] == pl.Int8 for c in flags)
    declined = df.filter(pl.col("penalty_declined") == 1)
    assert declined.select("penalty_declined_type", "penalty_declined_team", "penalty_declined_player").rows() == [
        ("Illegal Formation", "BAL", "P.Mekari"),
        ("Defensive Offside", "KC", "C.Jones"),
        ("Illegal Formation", "BAL", "R.Bateman"),
    ]
    # a holder is a punter, whom the game's punt rows name with an id
    crew = df.filter(pl.col("holder_player_name").is_not_null()).select("holder_player_name", "holder_player_id")
    assert set(crew.unique().rows()) == {("M.Araiza", "00-0037284"), ("J.Stout", "00-0038094")}


def test_nflverse_backfill_text_puts_the_jersey_number_before_the_crew_name():
    # the 1999-2002 thin games nfl-data backfills from nflverse write "Center-77-E.Albright, Holder-4-B.Barker"
    out = _frame("J.Feely 31 yard field goal is GOOD, Center-77-E.Albright, Holder-4-B.Barker.")
    assert out.select("holder_player_name", "long_snapper_player_name").row(0) == ("B.Barker", "E.Albright")


def test_older_grammar_jersey_numbers_spaced_initials_and_unnamed_fouls():
    out = _frame(
        "T.Smith run for 4 yards. Penalty on GB-94-K.Gbaja-Biamila, Defensive 12 On-field, declined.",
        "P.Kicker 40 yard field goal is GOOD, Center-A. Treu, Holder-S. Lechler.",
        "A.Back run for 2 yards. Penalty on CLE, declined.",
    )
    assert out["penalty_declined_player"].to_list()[0] == "K.Gbaja-Biamila"
    assert out.select("holder_player_name", "long_snapper_player_name").row(1) == ("S.Lechler", "A.Treu")
    assert out.select("penalty_declined", "penalty_declined_team", "penalty_declined_type").row(2) == (1, "CLE", None)


def test_a_no_plays_crew_stays_null():
    text = (
        "(Field Goal formation) PENALTY on KC, Delay of Game, 5 yards - No Play. Center-J.Winchester, Holder-M.Araiza."
    )
    out = _frame(text, text, text, play_type=["no_play", "field_goal", None])
    assert out["holder_player_name"].to_list() == [None, "M.Araiza", "M.Araiza"]


def test_an_accepted_foul_before_a_declined_one():
    out = _frame(
        "PENALTY on LA-R.Yeast, Unnecessary Roughness, 15 yards, enforced at LA 34. Penalty on LA-A.Witherspoon, "
        "Defensive Pass Interference, declined."
    )
    row = out.select("penalty_declined", "penalty_declined_type", "penalty_declined_player").row(0)
    assert row == (1, "Defensive Pass Interference", "A.Witherspoon")


def test_declined_fouls_their_teams_and_not_a_declined_runoff():
    out = _frame(
        "J.McCown pass incomplete short right to J.Kerley. Penalty on NYJ-B.Winters, Face Mask (15 Yards), declined.",
        "S.Jones reported in as eligible.  D.Booker left end for 54 yards. Penalty on LAR-T.Patrick, Offensive Holding, declined.",
        "A.Back run for 3 yards. Penalty on JAC, Delay of Game, declined.",
        "PENALTY on BAL-J.Lane, False Start, 5 yards, enforced at BAL 39 - No Play.  10-second runoff declined.",
        None,
    )
    assert out["penalty_declined"].to_list() == [1, 1, 1, 0, None]
    assert out["penalty_declined_type"].to_list() == ["Face Mask", "Offensive Holding", "Delay of Game", None, None]
    assert out["penalty_declined_team"].to_list() == ["NYJ", "LA", "JAX", None, None]
    assert out["penalty_declined_player"].to_list() == ["B.Winters", "T.Patrick", None, None, None]


def test_text_families():
    out = _frame(
        "T.Shough pass incomplete short left to D.Vele.  The incomplete pass was assisted by replay.",
        "D.Swift left guard to NE 26 for 5 yards (C.Elliss; K.Byard). NE-K.Byard was injured during the play.",
        "J.Price right end to LV 49 for 1 yard. ** Injury Update: LV-T.Hemingway has returned to the game.",
        "(12:50) (Shotgun) Direct snap to O.Hampton.  O.Hampton left end to BAL 47 for 5 yards (M.Humphrey).",
        "B.Aubrey 52 yard field goal is No Good, Wide Right, Center-T.Sieg, Holder-B.Anger.",
        "J.Elliott extra point is No Good, Hit Right Upright, Center-R.Lovato, Holder-B.Anger.",
        "(Kick formation) PENALTY on TB-C.Mauch, False Start, 5 yards, enforced at CIN 15 - No Play.",
        "(Onside Kick formation) PENALTY on BUF, Delay of Game, 5 yards, enforced at BUF 35 - No Play.",
        "(14:55) (Punt formation) J.Fox pass short left to T.Martin to DET 41 for 11 yards (J.Marshall).",
        "(14:51) (Run formation) T.Richardson up the middle to IND 20 for 2 yards (K.Jackson).",
    )
    assert out["replay_assist_kind"].to_list()[:2] == ["incomplete pass", None]
    assert out["injury_mention"].to_list()[:4] == [0, 1, 1, 0]
    assert out["direct_snap"].to_list()[3] == 1
    assert out["fg_miss_direction"].to_list()[4:6] == ["wide_right", "right_upright"]
    assert out["long_snapper_player_name"].to_list()[4] == "T.Sieg"
    assert out["st_formation"].to_list()[6:] == ["kick", "onside_kick", "punt", None]


def test_situational_flags_use_cfb_thresholds_and_null_inputs_stay_null():
    out = _frame(
        *["x"] * 4,
        yardline_100=[20, 21, 40, None],
        half_seconds_remaining=[120, 121, 0, None],
        game_seconds_remaining=[1560, 2040, 2041, None],
    )
    assert out.select("rz_play", "scoring_opp", "under_2", "middle_8").rows() == [
        (1, 1, 1, 1),
        (0, 1, 0, 1),
        (0, 1, 1, 0),
        (None, None, None, None),
    ]
