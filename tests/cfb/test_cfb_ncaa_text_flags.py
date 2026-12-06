"""The play-text flags on the stats.ncaa.org football pbp (``cfb_ncaa_text_flags``), on real LiveStats text."""

from __future__ import annotations

from pathlib import Path

import polars as pl

from sportsdataverse.cfb.cfb_ncaa_pbp import parse_cfb_ncaa_pbp
from sportsdataverse.cfb.cfb_ncaa_text_flags import _OUTPUTS, add_ncaa_text_flags

GAME = Path(__file__).resolve().parents[1] / "fixtures" / "cfb_ncaa" / "cfb_ncaa_pbp_5362535.html"


def _flags(*text: str) -> pl.DataFrame:
    return add_ncaa_text_flags(pl.DataFrame({"play_text": list(text)}))


def test_the_parser_appends_the_flags():
    df = parse_cfb_ncaa_pbp(GAME.read_text(encoding="utf-8"), contest_id=5362535)
    assert df.columns[-len(_OUTPUTS) :] == list(_OUTPUTS)
    # a catch behind the line: "MC12" to "caught at MC09" on the offense's own side
    behind = df.filter(pl.col("play_text").str.contains("caught at MC09, for 4 yards"))
    assert behind["air_yards"].to_list() == [-3]
    assert df["air_yards"].is_not_null().sum() > 40


def test_defenders_kick_events_and_fouls():
    out = _flags(
        "Shotgun Bennett,Kaiden pass incomplete short right to Stewart,Nathan thrown to SCSU45 broken up by "
        "Rosemond Jr.,Garry.",
        "Shotgun Martinez,Andrew pass incomplete short right to Oaxaca,Yamil thrown to SRS20 QB hurried by Neal,TJ "
        "and Filamar,Withchiel.",
        "Berry,Harlem rush middle for 12 yards gain to the LSU46 fumbled by Berry,Harlem at LSU36 forced by "
        "Estes,D.J. recovered by LSU Anderson,Aaron at LSU46, End Of Play.",
        "Jehu,Heath punt 38 yards to the TTU25 muffed by Jones,Tremel at TTU25 recovered by UTC Nelson,Jaden at TTU24.",
        "Bacchetta,Alex punt 20 yards to the UH47 blocked by Parker,Myles.",
        "Love,John onside kickoff 13 yards to the VT48, End Of Play.",
        "Cassidy,Jack kickoff 65 yards to the UNA00, Touchback.",
    )
    assert out["pass_breakup_player_name"].to_list()[0] == "Rosemond Jr.,Garry"  # the sentence's period dropped
    assert out["qb_hurry_player_name"].to_list()[1] == "Neal,TJ"
    assert out["fumble_forced_player_name"].to_list()[2] == "Estes,D.J."  # initials keep theirs
    assert out.select("muffed", "muffed_player_name").row(3) == (1, "Jones,Tremel")
    assert out.select("kick_blocked", "kick_block_player_name").row(4) == (1, "Parker,Myles")
    assert out.select("kickoff_onside", "touchback").rows()[5:] == [(1, 0), (0, 1)]


def test_penalties_review_timeouts_and_the_original_play_is_not_read():
    out = _flags(
        "Hughes,Tyler pass incomplete thrown to OSU00 PENALTY HOU Ineligible Downfield on Pass declined.",
        "Smith pass incomplete thrown to COL20 PENALTY COL Roughing The Passer offsetting HOU Intentional Grounding "
        "offsetting. NO PLAY.",
        "Timeout Ole Miss, clock 01:47.",
        "Timeout Other, clock 12:56.",
        "Jackson,Brad pass incomplete, Spike.",
        "Smith rush to the ILS33 (Brown,Lashavion), PENALTY ILS Targeting (Brown,Lashavion) 15 yards from ILS33 to ILS18.",
        'Jones rush to the CLE01. The previous play is under automatic review - "Incomplete pass". PLAY OVERTURNED. '
        "(Original Play: (05:07) No Huddle-Shotgun #18 G.Nussmeier pass incomplete deep right broken up by #6 A.B)",
    )
    assert out.select("penalty_declined", "penalty_offset").rows()[:2] == [(1, 0), (0, 1)]
    assert out["timeout_team"].to_list()[2:4] == ["Ole Miss", None]  # "Timeout Other" is an official one
    assert out["qb_spike"].to_list()[4] == 1 and out["targeting"].to_list()[5] == 1
    assert out.select("replay_or_challenge", "replay_or_challenge_result", "pass_breakup").row(6) == (1, "reversed", 0)


def test_air_yards_reads_a_spot_in_the_texts_own_code():
    # Mercyhurst's text writes "HURST" where the down-and-distance header writes "MU": a clean 8-yard run from the
    # MU20 that ends "to the HURST28" teaches the alias, then a catch "at HURST26" resolves through it
    rows = [
        {
            "offense": "Mercyhurst",
            "yard_line_side": "MU",
            "yard_line_number": 20,
            "play_type": "rush",
            "yards_gained": 8,
            "end_yard_line": "HURST28",
            "penalty_flag": False,
            "is_fumble": False,
            "play_text": "Smith,A rush middle for 8 yards gain to the HURST28.",
        },
        {
            "offense": "Mercyhurst",
            "yard_line_side": "MU",
            "yard_line_number": 28,
            "play_type": "pass",
            "yards_gained": 8,
            "end_yard_line": "HURST36",
            "penalty_flag": False,
            "is_fumble": False,
            "play_text": "Smith,A pass complete short to Jones,B caught at HURST31, for 8 yards to the HURST36.",
        },
    ]
    out = add_ncaa_text_flags(
        pl.DataFrame(rows), rows=rows, codes=["MU", "UNH"], own={"Mercyhurst": "MU", "New Haven": "UNH"}
    )
    assert out["air_yards"].to_list() == [None, 3]


def test_a_spot_written_in_the_wrong_teams_code_is_not_a_backwards_throw():
    # Richmond at the DEL33, "caught at RIC23" for 10 yards to the DEL23: the spot is the DEL23, not 44 yards back
    rows = [
        {
            "offense": "Richmond",
            "yard_line_side": "DEL",
            "yard_line_number": 33,
            "play_type": "pass",
            "yards_gained": 10,
            "end_yard_line": "DEL23",
            "penalty_flag": False,
            "is_fumble": False,
            "play_text": "Coleman,Camden pass complete short left to Griffin,Ja'Vion caught at RIC23, for 10 yards.",
        }
    ]
    out = add_ncaa_text_flags(
        pl.DataFrame(rows), rows=rows, codes=["RIC", "DEL"], own={"Richmond": "RIC", "Delaware": "DEL"}
    )
    assert out["air_yards"].to_list() == [None]


def test_a_reviewed_targeting_call_is_not_a_foul_and_a_ranked_team_times_out():
    out = _flags(
        'Smith rush to the CLE01, End Of Play. The previous play is under automatic review - "Targeting". '
        "PLAY OVERTURNED.",
        "Timeout #1 Indiana, clock 03:12.",
        "PENALTY FSTargeting (Davis,Jayden) 4 yards from FS07 to FS03, 1ST DOWN. NO PLAY.",  # the vendor's missing space
    )
    assert out["targeting"].to_list() == [0, 0, 1]
    assert out["timeout_team"].to_list()[1] == "Indiana"


def test_the_older_grammar_reads_hurries_and_onside_kicks_and_leaves_the_rest_unknown():
    # 2014-style text: no "End Of Play", "broken up by" or "(H: ...)" anywhere in the game
    out = _flags(
        "MCCOY, Brandon pass incomplete to SMITH, Jo, QB hurry by Davis Tull.",
        "JONES, Al on-side kick 11 yards to the UTC46.",
        "MCCOY, Brandon pass incomplete.",
        "JONES, Al punt 20 yards to the UTC40 blocked by Cody Brooks).",
        "MCCOY, Brandon sacked for loss of 5 yards, fumbled, forced by Fede, QB hurry by SHEMBO.",
        "SMITH, Jo rush for 3 yards, fumbled, forced by Mbu, PENALTY UTC Holding declined.",
    )
    assert out["kick_block_player_name"].to_list()[3] == "Cody Brooks"
    assert out["fumble_forced_player_name"].to_list()[4:] == ["Fede", "Mbu"]
    assert out["qb_hurry"].to_list() == [1, 0, 0, 0, 1, 0]
    assert out["kickoff_onside"].to_list() == [0, 1, 0, 0, 0, 0]
    for col in ("pass_breakup", "qb_spike", "replay_or_challenge"):
        assert out[col].null_count() == out.height, col


def test_a_catch_at_a_goal_line_is_in_the_end_zone_attacked():
    rows = [
        {
            "offense": "North Alabama",
            "yard_line_side": "UWG",
            "yard_line_number": 4,
            "play_type": "pass",
            "yards_gained": 4,
            "end_yard_line": "UWG00",
            "penalty_flag": False,
            "is_fumble": False,
            # real 2025 text spells the end zone in the offense's own code; yard 0 is still the goal line attacked
            "play_text": "Smith,A pass complete to Jones,B caught at UNA00, for 4 yards to the UWG00 TOUCHDOWN.",
        }
    ]
    out = add_ncaa_text_flags(
        pl.DataFrame(rows), rows=rows, codes=["UWG", "UNA"], own={"West Georgia": "UWG", "North Alabama": "UNA"}
    )
    assert out["air_yards"].to_list() == [4]
