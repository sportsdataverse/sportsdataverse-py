"""The play-text flags on the stats.ncaa.org football pbp (``cfb_ncaa_text_flags``), on real LiveStats text."""

from __future__ import annotations

from pathlib import Path

import polars as pl

from sportsdataverse.cfb.cfb_ncaa_pbp import _named_actors, parse_cfb_ncaa_pbp
from sportsdataverse.cfb.cfb_ncaa_text_flags import _OUTPUTS, add_ncaa_text_flags

GAME = Path(__file__).resolve().parents[1] / "fixtures" / "cfb_ncaa" / "cfb_ncaa_pbp_5362535.html"


def _flags(*text: str) -> pl.DataFrame:
    return add_ncaa_text_flags(pl.DataFrame({"play_text": list(text)}))


def _row(offense: str, side: str, num: int, gained: int, text: str) -> dict:
    return {
        "offense": offense,
        "yard_line_side": side,
        "yard_line_number": num,
        "play_type": "pass",
        "yards_gained": gained,
        "end_yard_line": None,
        "penalty_flag": False,
        "is_fumble": False,
        "play_text": text,
    }


def _air(rows: list[dict], codes: list[str], own: dict[str, str]) -> list:
    return add_ncaa_text_flags(pl.DataFrame(rows), rows=rows, codes=codes, own=own)["air_yards"].to_list()


def test_the_parser_appends_the_flags():
    df = parse_cfb_ncaa_pbp(GAME.read_text(encoding="utf-8"), contest_id=5362535)
    assert df.columns[-len(_OUTPUTS) :] == list(_OUTPUTS)
    # the parser's own name columns stay the only ones: no second, disagreeing copy
    assert not {"pass_breakup_player_name", "qb_hurry_player_name", "holder_player_name"} & set(df.columns)
    # a catch behind the line: "MC12" to "caught at MC09" on the offense's own side
    behind = df.filter(pl.col("play_text").str.contains("caught at MC09, for 4 yards"))
    assert behind["air_yards"].to_list() == [-3]
    assert df["air_yards"].is_not_null().sum() > 40


def test_kick_events_fouls_and_their_players():
    out = _flags(
        "Shotgun Bennett,Kaiden pass incomplete short right to Stewart,Nathan thrown to SCSU45 broken up by "
        "Rosemond Jr.,Garry.",
        "Shotgun Martinez,Andrew pass incomplete short right to Oaxaca,Yamil thrown to SRS20 QB hurried by Neal,TJ "
        "and Filamar,Withchiel.",
        "Jehu,Heath punt 38 yards to the TTU25 muffed by Rosemond Jr.,Garry.",
        "Bacchetta,Alex punt 20 yards to the UH47 blocked by Parker,Myles.",
        "Love,John onside kickoff 13 yards to the VT48, End Of Play.",
        "Cassidy,Jack kickoff 65 yards to the UNA00, Touchback.",
        "Smith,A punt 30 yards to the UH40 muffed by Foster, Jr.,Dan at UH40.",  # a suffix before the first name
        "Smith,A field goal attempt from 40 yards blocked by Ross, J.",  # an initial keeps its period
    )
    assert out.select("pass_breakup", "qb_hurry").rows()[:2] == [(1, 0), (0, 1)]
    assert out.select("muffed", "muffed_player_name").row(2) == (1, "Rosemond Jr.,Garry")  # the sentence's period
    assert out.select("kick_blocked", "kick_block_player_name").row(3) == (1, "Parker,Myles")
    assert out.select("kickoff_onside", "touchback").rows()[4:6] == [(1, 0), (0, 1)]
    assert out["muffed_player_name"].to_list()[6] == "Foster Jr.,Dan"
    assert out["kick_block_player_name"].to_list()[7] == "Ross, J."


def test_penalties_review_timeouts_and_the_original_play_is_not_read():
    out = _flags(
        "Hughes,Tyler pass incomplete thrown to OSU00 PENALTY HOU Ineligible Downfield on Pass declined, End Of Play.",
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


def test_a_reviewed_or_challenged_targeting_call_is_not_a_foul_and_a_ranked_team_times_out():
    out = _flags(
        'Smith rush to the CLE01, End Of Play. The previous play is under automatic review - "Targeting". '
        "PLAY OVERTURNED.",
        'SFU is challenging the ruling on the field - "Targeting". PLAY STANDS.',
        "PENALTY FSTargeting (Davis,Jayden) 4 yards from FS07 to FS03, 1ST DOWN. NO PLAY.",  # the vendor's missing space
        "Timeout #1 Indiana, clock 03:12.",
        "Timeout 16 Murray St., clock 03:12.",
    )
    assert out["targeting"].to_list() == [0, 0, 1, 0, 0]
    assert out["timeout_team"].to_list()[3:] == ["Indiana", "Murray St."]


def test_the_older_grammar_reads_hurries_and_onside_kicks_and_leaves_the_rest_unknown():
    # 2014-style text: no "End Of Play", "broken up by" or "(H: ...)" anywhere in the game
    out = _flags(
        "MCCOY, Brandon pass incomplete to SMITH, Jo, QB hurry by Davis Tull.",
        "JONES, Al on-side kick 11 yards to the UTC46.",
        "MCCOY, Brandon pass incomplete.",
        "JONES, Al punt 20 yards to the UTC40 blocked by Cody Brooks).",
        "JONES, Al punt 20 yards to the UTC40 blocked by Fede, QB hurry by SHEMBO.",
        "JONES, Al punt 20 yards to the UTC40 muffed by Mbu, PENALTY UTC Holding declined.",
    )
    assert out["qb_hurry"].to_list() == [1, 0, 0, 0, 1, 0]
    assert out["kickoff_onside"].to_list() == [0, 1, 0, 0, 0, 0]
    assert out["kick_block_player_name"].to_list()[3:5] == ["Cody Brooks", "Fede"]
    assert out["muffed_player_name"].to_list()[5] == "Mbu"
    for col in ("pass_breakup", "qb_spike", "replay_or_challenge"):
        assert out[col].null_count() == out.height, col
    # the parser's own hurrier column reads the older wording too, so the cfbfastR frame gets it
    assert _named_actors("MCCOY, Brandon pass incomplete, QB hurry by Davis Tull.")["hurrier_1"] == "Davis Tull"


def test_the_newer_grammar_test_runs_per_game_in_a_season_frame():
    frame = pl.DataFrame(
        {
            "contest_id": ["old", "old", "new", "new"],
            "play_text": ["SMITH, Jo pass incomplete.", "JONES, Al punt 40 yards.", "Smith,A rush, End Of Play.", "x"],
        }
    )
    assert add_ncaa_text_flags(frame)["pass_breakup"].to_list() == [None, None, 0, 0]


def test_air_yards_reads_a_spot_in_the_texts_own_code():
    # Mercyhurst's text writes "HURST" where the down-and-distance header writes "MU": a clean 8-yard run from the
    # MU20 that ends "to the HURST28" teaches the alias, then a catch "at HURST31" resolves through it
    rows = [
        {
            **_row("Mercyhurst", "MU", 20, 8, "Smith,A rush middle for 8 yards gain to the HURST28."),
            "play_type": "rush",
            "end_yard_line": "HURST28",
        },
        {
            **_row("Mercyhurst", "MU", 28, 8, "Smith,A pass complete short to Jones,B caught at HURST31, for 8 yards."),
            "end_yard_line": "HURST36",
        },
    ]
    assert _air(rows, ["MU", "UNH"], {"Mercyhurst": "MU", "New Haven": "UNH"}) == [None, 3]


def test_a_goal_line_spot_is_the_goal_line_nearer_the_line_of_scrimmage():
    own = {"North Alabama": "UNA", "West Georgia": "UWG", "Nebraska": "NEB"}
    rows = [
        # UNA at the UWG4 catches "at UNA00" (its own code): the end zone it attacks, 4 yards
        _row("North Alabama", "UWG", 4, 4, "Smith,A pass complete to Jones,B caught at UNA00, for 4 yards."),
        # NEB at its own 1 catches "at NEB00": its own goal line, a yard behind the line, not 99 yards downfield
        _row("Nebraska", "NEB", 1, 7, "Smith,A pass complete to Jones,B caught at NEB00, for 7 yards to the NEB08."),
    ]
    assert _air(rows[:1], ["UNA", "UWG"], own) == [4]
    assert _air(rows[1:], ["NEB", "UWG"], own) == [-1]


def test_a_spot_written_in_the_wrong_teams_code_is_dropped_both_ways():
    own = {"Richmond": "RIC", "Delaware": "DEL"}
    rows = [
        # Richmond at the DEL33, "caught at RIC23" for 10 yards to the DEL23: not a throw 44 yards backwards
        _row("Richmond", "DEL", 33, 10, "Coleman,Camden pass complete to Griffin,Ja'Vion caught at RIC23, for 10."),
        # from its own 20, "caught at DEL43" for 3 yards: 37 air yards would be a 34-yard loss after a clean catch
        _row("Richmond", "RIC", 20, 3, "Coleman,Camden pass complete to Griffin,Ja'Vion caught at DEL43, for 3."),
        # the same spot read right stays: from the DEL33, a catch at the DEL23 for 10 is 10 air yards
        _row("Richmond", "DEL", 33, 10, "Coleman,Camden pass complete to Griffin,Ja'Vion caught at DEL23, for 10."),
    ]
    assert _air(rows, ["RIC", "DEL"], own) == [None, None, 10]
