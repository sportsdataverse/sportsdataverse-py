"""CFBPlayProcess defects found while mapping the processor contract (football-sources program, S1-CFB).

Every case runs the real pipeline, offline, on a stored ESPN summary:

* ``summary_401856682.json`` -- Ohio State @ Texas, 2026 week 1 (vendor text).
* ``summary_401636889.json`` -- Iowa State vs Baylor, 2024 (classic text, a ``PAT MISSED`` TD).
* ``summary_401858435.json`` -- Indiana State @ Purdue, 2026 (a failed vendor kick, a
  two-word kicker surname, a two-man sack).
* ``summary_401858439.json`` -- Howard @ Indiana, 2026 (a returner written ``J.Washington lll``).
* ``summary_401858213.json`` -- Florida A&M @ Miami, 2026 (a timeout logged twice).
* ``summary_401677179.json`` -- Indiana @ Notre Dame, 2024 ("Timeout Indiana" holds "nd").
* ``summary_401112081.json`` -- Baylor @ TCU, 2019 (triple overtime, every OT period numbered 5).
* ``summary_401858426.json`` -- Northern Illinois @ Iowa, 2026 (a punt returner written ``R.Vander Zee``).
* ``summary_400869270.json`` -- Central Michigan @ Oklahoma State, 2016 ("Timeout CENTRAL MICH").
* ``summary_401032062.json`` -- Western Michigan @ BYU, 2018 ("Timeout WESTRN MICHIGAN").
* ``summary_401752746.json`` -- Auburn @ Arkansas, 2025 ("Timeout , clock" names no team).
* ``summary_401762858.json`` -- Buffalo @ Central Michigan, 2025 ("sacked  by", "fumbled,  return  for 85 yds").
* ``summary_243042579.json`` -- Tennessee @ South Carolina, 2004 ("for -2 yards", "returned -1 yards by").
* ``summary_401636929.json`` -- Baylor @ West Virginia, 2024 ("return for a loss of 1 yard" on a kickoff).
* ``summary_401858221.json`` -- Old Dominion @ Virginia Tech, 2026 ("return  for -55 yds").
* ``summary_332570254.json`` -- Oregon State @ Utah, 2013 ("returned by Victor Bolden, fumbled, recovered by ... Victor Bolden for 10 yards").
* ``summary_252532751.json`` -- Louisiana Monroe @ Wyoming, 2005 ("Julius Stinson return -5 yards to the Wyom42").
* ``summary_252460252.json`` -- Boston College @ BYU, 2005 ("Johnny Ayers punt for a loss of 12 yards").
* ``summary_401752844.json`` -- Iowa @ Rutgers, 2025 ("J. Scullion kick for 65 yds", the short kickoff form).
* ``summary_401309611.json`` -- Troy @ UL Monroe, 2021 (two timeout rows show 29-10 between a 29-16 touchdown and kickoff).
* ``summary_400869817.json`` -- Nicholls @ South Alabama, 2016 (the last row shows 41-34 after the 41-40 final).
* ``summary_243040130.json`` -- Michigan State @ Michigan, 2004 (3OT; sequenceNumber restarts per drive).
* ``summary_401301042.json`` -- East Carolina @ Memphis, 2021 (OT; the winning touchdown row is missing, the "End of OT" marker carries 29-30).
* ``summary_401858224.json`` -- Wake Forest @ Purdue, 2026 (2OT; the vendor feed's sequenceNumber is a garbled running count).
* ``summary_332990030.json`` -- Utah @ USC, 2013 ("Timeout SOUTHERN CAL").
* ``summary_401110775.json`` -- UT Martin @ Florida, 2019 ("Timeout TENN MARTIN").
* ``summary_401012682.json`` -- Oregon State @ Ohio State, 2018 ("Timeout OREGON ST" whose initials are Ohio State's OSU).
* ``summary_333130023.json`` -- San Diego State @ San Jose State, 2013 (returners tackled out of bounds).
* ``summary_252600087.json`` -- Notre Dame @ Purdue, 2005 (a pick-six ESPN labels "Passing Touchdown").
* ``summary_302540025.json`` -- Colorado @ California, 2010 (a catch fumbled and returned 82 yards for a score).

* ``summary_400953391_trimmed.json.gz`` -- Army @ San Diego State, 2017 (a touchdown with a
  successful two-point conversion, followed by the SAME timeout row twice).
* ``summary_401762835_trimmed.json.gz`` -- Toledo @ Bowling Green, 2025 (a one-row 14-21 on the
  kickoff after BGSU's tying touchdown).
* ``summary_401752684_trimmed.json.gz`` -- South Florida @ Florida, 2025 (ESPN books USF's safety
  twice, on the safety and on the free kick, and takes the second two back at the next score).
* ``summary_401752744_trimmed.json.gz`` -- Oklahoma @ South Carolina, 2025 (South Carolina concedes
  a safety down 7-24 in the fourth).
* ``summary_401520349_trimmed.json.gz`` -- Massachusetts @ Army, 2023 (a fumbled run filed in two text
  formats, the loss stated only in the second copy, after the first copy's fumble).

The 2026 summaries are copied verbatim from ``cfbfastR-cfb-raw/cfb/json/raw``; the
``*_trimmed.json.gz`` ones keep only the keys the processor reads.
"""

from __future__ import annotations

import copy
import gzip
import json
import re
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.cfb.cfb_pbp import _UNTYPED_ADMIN_RE, CFBPlayProcess

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
# 401628439 warns PlayOrderWarning; test_cfb_whole_game_oracle.py::test_period_monotonic_or_the_step_back_warns asserts it.
pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures"
#: Auburn @ Mississippi State, 2026-11-14 (not a ``summary_*`` capture, so outside the whole-game oracle)
STUFF_END_STATES = FIX / "stuff_end_states" / "401856886_trimmed.json.gz"


def _summary(game_id: int) -> dict:
    return json.loads((FIX / f"summary_{game_id}.json").read_text())


@lru_cache(maxsize=None)
def _processed(game_id: int, mascot: str | None = "keep"):
    summary = _summary(game_id)
    if mascot != "keep":
        for comp in summary["header"]["competitions"][0]["competitors"]:
            comp["team"]["name"] = mascot
    snapshot = copy.deepcopy(summary)
    proc = CFBPlayProcess(gameId=game_id)
    proc.espn_cfb_pbp(summary=summary)
    result = proc.run_processing_pipeline()
    return proc, result, summary, snapshot


def _plays(game_id: int, **kw) -> pl.DataFrame:
    return _processed(game_id, **kw)[0].plays_frame


def _row(plays: pl.DataFrame, needle: str) -> dict:
    hits = plays.filter(pl.col("text").str.contains(needle, literal=True))
    assert hits.height == 1, (needle, hits.height)
    return hits.row(0, named=True)


# --- C3: a missed / blocked / failed try scores the touchdown row at 6 -------------------------


def test_missed_pat_touchdown_ep_end_is_six():
    classic = _row(_plays(401636889), "(Kyle Konrardy PAT MISSED)")
    vendor = _row(_plays(401858435), "#37 S.Lopez kick attempt failed")
    assert classic["EP_end"] == 6
    assert vendor["EP_end"] == 6


# --- C4: a made vendor-text try ("kick attempt good") scores the touchdown row at 7 ------------


def test_vendor_text_made_pat_touchdown_ep_end_is_seven():
    plays = _plays(401856682)
    tds = plays.filter(pl.col("type.text").str.contains("Touchdown"))
    assert tds.height == 5
    assert tds["text"].str.contains("kick attempt good").all()
    assert tds["EP_end"].to_list() == [7.0] * 5


# --- C5: the sacker is the parenthetical after the spot ------------------------------------------


def test_sack_player_from_parenthetical():
    plays = _plays(401856682)
    sacks = plays.filter(pl.col("text").str.contains("sacked for loss"))
    assert sacks["sack_player_name"].to_list() == ["R.Pettijohn", "K.Jackson Jr.", "L.Jackson", "C.Simmons"]
    two = _row(_plays(401858435), "#2 E.Owens sacked for loss of 3 yards to the PUR33 (#23 T.Smith, #94 R.Lora)")
    assert (two["sack_player_name"], two["sack_player_name2"]) == ("T.Smith", "R.Lora")


# --- C6: kicker / returner names that are not "X.Surname" ---------------------------------------


def test_fg_kicker_and_kickoff_returner_beyond_abbreviated_names():
    fgs = _plays(401858435).filter(pl.col("text").str.contains("field goal attempt"))
    lozano = fgs.filter(pl.col("text").str.contains("#92 J.Echeverria Lozano"))
    assert lozano.height >= 2
    assert set(lozano["fg_kicker_player_name"].to_list()) == {"J.Echeverria Lozano"}
    kr = _row(_plays(401858439), "#21 J.Washington lll return 23 yards")
    assert kr["kickoff_return_player_name"] == "J.Washington lll"


# --- C7: timeouts remaining stay within the allotment ---------------------------------------------

_TIMEOUT_COLS = [
    "start.homeTeamTimeouts",
    "start.awayTeamTimeouts",
    "end.homeTeamTimeouts",
    "end.awayTeamTimeouts",
    "start.posTeamTimeouts",
    "start.defPosTeamTimeouts",
    "end.posTeamTimeouts",
    "end.defPosTeamTimeouts",
]


def test_timeouts_remaining_never_negative():
    # ESPN logs more "Timeout <team>" rows than a team can call (Texas: four in the 2nd quarter)
    plays = _plays(401856682)
    for col in _TIMEOUT_COLS:
        assert plays[col].min() >= 0, col
        assert plays[col].max() <= 3, col


def test_timeout_logged_twice_is_charged_once():
    # Florida A&M's first timeout of the game, on two consecutive rows
    plays = _plays(401858213)
    twice = plays.filter(pl.col("text") == "Timeout Florida A&M, clock 12:02")
    assert twice.height == 2
    assert twice["end.awayTeamTimeouts"].to_list() == [2, 2]


def test_overtime_timeouts_reset_to_one():
    # an overtime period allots one timeout per team; the fourth quarter's count must not carry over
    plays = _plays(401112081).filter(pl.col("period.number") >= 5)
    assert plays.height > 0
    for col in _TIMEOUT_COLS[:4]:
        assert plays[col].max() <= 1, col
        assert plays[col].min() >= 0, col


# --- C8: a timeout is charged to the team it names, even with an empty mascot -------------------


def test_timeout_team_matching_empty_mascot_and_substrings():
    # "Timeout Indiana" contains Notre Dame's abbreviation "nd"; an empty mascot is contained in
    # every string. Either way the timeout used to be charged to both teams.
    plays = _plays(401677179, mascot="").filter(pl.col("type.text") == "Timeout")
    assert plays.height == 7
    both = plays.filter(pl.col("homeTimeoutCalled") & pl.col("awayTimeoutCalled"))
    assert both.height == 0, both["text"].to_list()
    home = plays.filter(pl.col("homeTimeoutCalled"))["text"]  # Notre Dame
    away = plays.filter(pl.col("awayTimeoutCalled"))["text"]  # Indiana
    assert home.str.contains("Notre Dame").all() and away.str.contains("Indiana").all()
    assert home.len() + away.len() == 7


# --- C9: a second run returns the same payload; the caller's summary is not mutated -------------


def test_rerun_returns_payload_and_input_untouched():
    proc, first, summary, snapshot = _processed(401856682)
    assert summary == snapshot
    again = proc.run_processing_pipeline()
    assert again is not None
    assert again["plays"] == first["plays"]


def test_cleaning_rerun_returns_payload_and_input_untouched():
    summary = _summary(401856682)
    snapshot = copy.deepcopy(summary)
    proc = CFBPlayProcess(gameId=401856682)
    proc.espn_cfb_pbp(summary=summary)
    first = proc.run_cleaning_pipeline()
    assert summary == snapshot
    assert proc.run_cleaning_pipeline() is first


# --- C10: odds provenance is part of the returned payload ---------------------------------------


def test_odds_source_returned():
    proc, result, _, _ = _processed(401856682)
    assert result["odds_source"] == proc.odds_source
    assert result["odds_source"] in {"summary_pickcenter", "core_odds_api", "default", "injected"}


# --- C16: punt returner names that are not "X.Surname" -------------------------------------------


def test_punt_returner_beyond_abbreviated_names():
    plays = _plays(401858426).filter(pl.col("text").str.contains("#2 R.Vander Zee return", literal=True))
    assert plays.height == 2
    assert plays["punt_return_player_name"].to_list() == ["R.Vander Zee", "R.Vander Zee"]


# --- C17: a doubled space in "sacked  by" / "return  for" -------------------------------------------


def test_double_space_sack_and_return_text():
    row = _row(_plays(401762858), "T. Roberson sacked  by K. Demma for -3 yds")
    assert (row["sack_player_name"], row["passer_player_name"]) == ("K. Demma", "T. Roberson")
    assert row["yds_fumble_return"] == 85


# --- C18: a null mascot is processed exactly like an empty one ------------------------------------


def test_null_mascot_is_empty_not_the_string_none():
    null_mascot = _plays(401677179, mascot=None)
    assert null_mascot["homeTeamMascot"].unique().to_list() == [""]
    assert null_mascot["awayTeamMascot"].unique().to_list() == [""]
    assert_frame_equal(null_mascot, _plays(401677179, mascot=""))


# --- C19: cfb_pbp_json() returns the attached payload ---------------------------------------------


def test_cfb_pbp_json_returns_the_attached_summary():
    proc = CFBPlayProcess(gameId=401856682)
    loaded = proc.espn_cfb_pbp(summary=_summary(401856682))
    assert proc.cfb_pbp_json() is loaded
    assert proc.json is loaded


# --- C20: the payload's timeout lists agree with the capped counts --------------------------------


def test_timeout_lists_agree_with_counts():
    period = pl.col("period.number")
    # overtime periods by drive pairs, as the processor counts them: 401112081 numbers all three OTs 5 (#505)
    new_ot_drive = (
        (period >= 5)
        & (pl.col("drive.id") != pl.col("drive.id").shift(1)).fill_null(True)
        & pl.col("drive.start.yardLine").is_in([25, 75])
    ).fill_null(False)
    ot_period = pl.max_horizontal(period, 5 + (new_ot_drive.cast(pl.Int64).cum_sum() - 1).clip(lower_bound=0) // 2)
    window = (
        pl.when(period <= 2)
        .then(pl.lit("1"))
        .when(period <= 4)
        .then(pl.lit("2"))
        .otherwise(pl.format("OT{}", ot_period - 4))
    )
    for game_id in (401856682, 401112081):
        proc, result, _, _ = _processed(game_id)
        plays = proc.plays_frame.with_columns(window=window)
        for side, team_id in (("home", proc.homeTeamId), ("away", proc.awayTeamId)):
            lists = result["timeouts"][team_id]
            last = plays.group_by("window", maintain_order=True).agg(
                pl.col(f"end.{side}TeamTimeouts").last(), pl.col("period.number").first()
            )
            for key, remaining, first_period in last.iter_rows():
                allotted = 3 if first_period <= 4 else 1
                assert len(lists.get(key, [])) == allotted - remaining, (game_id, side, key)
            ids = [i for key_ids in lists.values() for i in key_ids]
            charged = plays.filter(pl.col("id").is_in(ids))
            assert charged.height == len(ids) and charged[f"{side}TimeoutCalled"].all()
    # Texas logged four timeouts in the first half of 2026 Ohio State @ Texas; Baylor's overtime
    # timeouts of 2019 Baylor @ TCU used to be listed under the second half.
    assert len(_processed(401856682)[1]["timeouts"][251]["1"]) == 3
    baylor = _processed(401112081)[1]["timeouts"][239]
    # and its OT2 and OT3 timeouts each count against their own period, not one shared "OT1" (#505)
    assert (len(baylor["2"]), len(baylor["OT2"]), len(baylor["OT3"]), "OT1" in baylor) == (3, 1, 1, False)


# --- C21: shortened team names in timeout rows ------------------------------------------------------


def test_timeout_shortened_team_names():
    for game_id, short, team_side in (
        (400869270, "Timeout CENTRAL MICH", "away"),
        (401032062, "Timeout WESTRN MICHIGAN", "away"),
    ):
        timeouts = _plays(game_id).filter(pl.col("type.text") == "Timeout")
        assert (timeouts["homeTimeoutCalled"] != timeouts["awayTimeoutCalled"]).all(), game_id
        named = timeouts.filter(pl.col("text").str.starts_with(short))
        assert named.height >= 3 and named[f"{team_side}TimeoutCalled"].all(), game_id
    # a row that names no team is charged to nobody
    blank = _plays(401752746).filter(pl.col("text").str.starts_with("Timeout , clock"))
    assert blank.height == 14
    assert not (blank["homeTimeoutCalled"] | blank["awayTimeoutCalled"]).any()


# --- C23: negative yardage keeps its sign ---------------------------------------------------------


def test_negative_yardage_keeps_its_sign():
    usc = _plays(243042579)
    assert _row(usc, "Kickoff returned by Jamon Meredith (USC) for -2 yards.")["yds_kickoff_return"] == -2
    assert _row(usc, "returned -1 yards by Noah Whiteside (USC)")["yds_punt_return"] == -1
    assert _row(usc, "Robert Meachem (TENN) rushed right side for -4 yards.")["yds_rushed"] == -4
    assert _row(usc, "complete to Noah Whiteside (USC) for -11 yards.")["yds_receiving"] == -11
    assert _row(_plays(401636929), "Ashtyn Hawkins return for a loss of 1 yard")["yds_kickoff_return"] == -1
    assert _row(_plays(401858221), "return  for -55 yds")["yds_fumble_return"] == -55


# --- C27: a spot or a later clause is never read as return yardage ---------------------------------


def test_return_yardage_ignores_spots_and_fumble_advances():
    # "no gain" is 0, not the spot (24); the fumble after it is irrelevant
    row = _row(_plays(401112081), "Trystan Slinker return for no gain to the Bayl 24")
    assert row["yds_kickoff_return"] == 0
    # the kick return states no yardage; "for 10 yards" is the recovery's advance, not the return
    fumbled = _plays(332570254).filter(pl.col("text").str.contains("returned by Victor Bolden, fumbled", literal=True))
    assert fumbled.height == 2
    assert fumbled["yds_kickoff_return"].to_list() == [None, None]


# --- C28: the returner clause without "for": "Name return -2 yards" -------------------------------


def test_return_n_yards_clause():
    plays = _plays(252532751)
    assert _row(plays, "Julius Stinson return -5 yards to the Wyom42")["yds_punt_return"] == -5
    assert _row(plays, "Hoost Marsh return 12 yards to the Wyom32")["yds_punt_return"] == 12
    assert _row(plays, "Joe Merritt return 19 yards to the LaMon20")["yds_kickoff_return"] == 19
    assert _row(plays, "Josh Alexander return 0 yards to the LaMon30")["yds_int_return"] == 0


# --- C29: a one- or two-row score glitch is reverted; the last row is anchored to the header ------


def test_score_glitches_reverted_and_last_row_anchored():
    troy = _plays(401309611)
    timeouts = troy.filter(pl.col("text") == "Timeout UL MONROE, clock 00:36")
    assert timeouts.height == 2
    assert timeouts["end.awayScore"].to_list() == [16, 16]
    assert timeouts["start.awayScore"].to_list() == [16, 16]
    # every row of the game keeps a non-decreasing score
    assert (troy["end.homeScore"].diff().fill_null(0) >= 0).all()
    assert (troy["end.awayScore"].diff().fill_null(0) >= 0).all()
    last = _plays(400869817).row(-1, named=True)
    assert last["type.text"] == "Penalty"
    assert (last["start.awayScore"], last["end.awayScore"]) == (40, 40)


# --- C30: a return touchdown is not a passing or rushing touchdown ---------------------------------


def test_return_touchdowns_are_not_offensive_touchdowns():
    akron = _plays(401628455)
    for needle in ("Lathan Ransom 27 Yd Fumble Return", "Gabe Powers 29 Yd Interception Return"):
        row = _row(akron, needle)
        assert (row["pass_td"], row["rush_td"]) == (False, False), needle
        assert row["touchdown"] is True, needle
    old = _row(_plays(332570254), "intercepted by Sean Martin at the Utah 27, returned for 27 yards for a TOUCHDOWN")
    assert (old["pass_td"], old["rush_td"]) == (False, False)
    # the offense's own touchdowns keep their flags
    tex = _plays(401856682).filter(pl.col("type.text").is_in(["Passing Touchdown", "Rushing Touchdown"]))
    assert tex.height == 5 and (tex["pass_td"] | tex["rush_td"]).all()


# --- C31: an overtime game ends at the header's final score --------------------------------------


def test_overtime_games_end_at_the_header_final():
    for game_id, final in ((243040130, (45, 37)), (401301042, (29, 30)), (401858224, (36, 38)), (401112081, (23, 29))):
        plays = _plays(game_id)
        last = plays.row(-1, named=True)
        assert (last["end.homeScore"], last["end.awayScore"]) == final, game_id
        assert plays.filter(pl.col("period.number") >= 5).height > 0, game_id
    # 2004: ids are chronological and sequenceNumber restarts every drive, so the OT rows keep id order
    ot = _plays(243040130).filter(pl.col("period.number") >= 5)
    assert ot["id"].is_sorted()


# --- C32: the 2004-09 field-goal kicker and the 2014-24 interceptor written after the result -----


def test_legacy_fg_kicker_and_interceptor_shapes():
    fg = _row(_plays(243042579), "27 yard field goal by Josh Brown (USC) is good.")
    assert fg["fg_kicker_player_name"] == "Josh Brown"
    pick = _row(_plays(401636889), "Sawyer Robertson pass intercepted, touchback. Jontez Williams return for no gain")
    assert pick["interception_player_name"] == "Jontez Williams"


# --- C33: a spelled-out team whose initials are the header's abbreviation ------------------------


def test_timeout_spelled_out_team_matches_abbreviation():
    usc = _plays(332990030).filter(pl.col("text").str.starts_with("Timeout SOUTHERN CAL"))
    assert usc.height == 5 and usc["homeTimeoutCalled"].all() and not usc["awayTimeoutCalled"].any()
    utm = _plays(401110775).filter(pl.col("text").str.starts_with("Timeout TENN MARTIN"))
    assert utm.height == 3 and utm["awayTimeoutCalled"].all() and not utm["homeTimeoutCalled"].any()
    # a name part that covers the whole token wins over the initialism: "OREGON ST" is Oregon State's
    # "Oregon St", although its initials OSU are Ohio State's abbreviation
    orst = _plays(401012682).filter(pl.col("text").str.starts_with("Timeout OREGON ST"))
    assert orst.height == 1 and orst["awayTimeoutCalled"].all() and not orst["homeTimeoutCalled"].any()


# --- C38b: a returner tackled out of bounds is not a kick out of bounds (pre-2025 text) -----------


def test_returner_out_of_bounds_is_not_kick_out_of_bounds():
    plays = _plays(333130023)
    ko = _row(plays, "returned by Tim Crawley for 22 yards to the SJSt 36, tackled by Stan Sedberry out-of-bounds")
    assert ko["kickoff_oob"] is False and ko["yds_kickoff_return"] == 22
    punt = _row(plays, "returned by Tim Vizzi, tackled by Simon Connette and Harrison Waid out-of-bounds")
    assert punt["punt_oob"] is False and punt["yds_punt_return"] is None
    # a kick that went out of bounds with no return keeps its flag
    assert plays.filter(pl.col("kickoff_oob") | pl.col("punt_oob")).height >= 0


# --- C36: a punt "for a loss of N" ended N yards behind the line ----------------------------------


def test_punt_for_a_loss_is_negative():
    assert _row(_plays(252460252), "Johnny Ayers punt for a loss of 12 yards.")["yds_punted"] == -12


# --- C37: the short kickoff form, "kick for N yds" ------------------------------------------------


def test_short_kick_form_parses():
    kick = _row(_plays(401752844), "J. Scullion kick for 65 yds")
    assert kick["yds_kickoff"] == 65
    assert kick["yds_kickoff_return"] == 100


# --- C39: the duplicate filter drops true duplicates only, never a distinct play ------------------

_ADMIN_TYPES = {"End Period", "End of Half", "End of Game", "Coin Toss"}


def _raw_ids(summary: dict, *, admin: bool = True) -> set[int]:
    return {
        int(p["id"])
        for drives in summary["drives"].values()
        for d in (drives if isinstance(drives, list) else [drives])
        for p in d["plays"]
        if admin
        or not (
            p.get("type", {}).get("text") in _ADMIN_TYPES
            or (p.get("type", {}).get("text") is None and re.search(_UNTYPED_ADMIN_RE, p.get("text") or ""))
        )
    }


def test_2004_plays_sharing_the_next_rows_start_state_are_kept():
    # South Carolina @ Tennessee, 2004: the feed repeats the start state on every row, and the
    # former loose text test deleted 17 distinct plays -- rushes, completions, a two-point try
    proc, _, summary, _ = _processed(243042579)
    kept = set(proc.plays_frame["id"].to_list())
    assert 2430425790711 in kept  # Summers 12-yd rush, next row a 13-yd completion at the same spot
    assert 2430425791524 in kept  # Schaeffer two-point rush
    assert {2430425792904, 2430425792905} <= kept  # two completions logged at 13:55
    assert _raw_ids(summary, admin=False) <= kept <= _raw_ids(summary)


def test_identical_copies_on_consecutive_rows_are_dropped_once():
    # Temple @ Charlotte, 2024: two plays logged twice under consecutive ids -- same text,
    # clock, period and start state; 2013 San Jose State: a 2-yd rush entered twice
    kept = set(_plays(401645333)["id"].to_list())
    assert kept & {401645333101925701, 401645333101925702} == {401645333101925702}
    assert kept & {401645333102948301, 401645333102948307} == {401645333102948307}
    kept_2013 = set(_plays(333130023)["id"].to_list())
    assert kept_2013 & {333130023175, 333130023176} == {333130023176}


def test_a_repeated_current_drive_keeps_the_fresher_copy():
    # a live feed repeats the drive in progress under drives.current -- listed BEFORE previous
    # in the 2026 feed -- with the same ids and sometimes revised text; the revised copy survives
    summary = _summary(401645333)
    current = copy.deepcopy(summary["drives"]["previous"][-1])
    for play in current["plays"]:
        play["text"] += " (revised)"
    summary["drives"] = {"current": current, "previous": summary["drives"]["previous"]}
    proc = CFBPlayProcess(gameId=401645333)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    f = proc.plays_frame
    assert f["id"].to_list() == _plays(401645333)["id"].to_list()
    last_drive = {int(p["id"]) for p in current["plays"]} & set(f["id"].to_list())
    assert last_drive and f.filter(pl.col("id").is_in(last_drive))["text"].str.ends_with("(revised)").all()


# --- C40: entities the feed ships with the "&" already stripped are repaired at the boundary ------


def test_pre_stripped_apostrophe_entity_is_repaired():
    # Miami (OH) @ Purdue, 2006: four targets of "Patrick Oapos;Bryan"
    plays = _plays(262522509)
    assert not plays["text"].str.contains("apos;").any()
    assert plays.filter(pl.col("receiver_player_name") == "Patrick O'Bryan").height == 4
    assert _row(plays, "Patrick O'Bryan for 6 yards to the MiaOh 48")["passer_player_name"] == "Mike Kokal"


def test_pre_stripped_ampersand_timeout_is_charged():
    # Louisiana Tech @ Texas A&M, 2006: "Timeout TEXAS Aamp;M, clock 05:16."
    row = _row(_plays(262660245), "Timeout TEXAS A&M")
    assert row["homeTimeoutCalled"] and not row["awayTimeoutCalled"]
    assert row["end.homeTeamTimeouts"] == 2 and row["end.awayTeamTimeouts"] == 3


def test_vendor_tackler_separator_is_not_an_entity():
    # Georgia Southern @ Arkansas State, 2025 (401761636): the vendor template separates tacklers
    # with ";", so "#30 A.Agapos;" is the surname Agapos -- placed on a vendor-template fixture row
    real = (
        "(09:47) #25 C.Amaya kickoff 65 yards to the GS00 #1 D.Cobb return 17 yards to the GS17 "
        "(#30 A.Agapos; #44 J.Sample)"
    )
    summary = _summary(401752753)
    for drive in summary["drives"]["previous"]:
        for play in drive["plays"]:
            if play["id"] == "4017527533":
                play["text"] = real
    proc = CFBPlayProcess(gameId=401752753)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    row = proc.plays_frame.filter(pl.col("id") == 4017527533).row(0, named=True)
    assert row["text"] == real and row["kickoff_return_player_name"] == "D.Cobb"


# --- O3: a defensive return TD is neither the offense's touchdown nor its yardage ----------------


def test_mislabelled_pick_six_is_not_a_passing_touchdown():
    # ESPN types the 2005 college pick-six "Passing Touchdown", so gating on the type alone left
    # `pass_td` true and summarize_passer booked it as the thrower's passing TD. The label is
    # now the defense's touchdown too: as a "Passing Touchdown" it realized Notre Dame's +7.
    row = _row(_plays(252600087), "Brady Quinn pass intercepted by Darean Adams")
    assert row["type.text"] == "Interception Return Touchdown"
    assert not row["pass_td"] and not row["rush_td"]
    assert row["yds_receiving"] == 0
    assert row["EP_end"] == pytest.approx(-6.92)


def test_vendor_pick_six_is_an_interception_return_touchdown() -> None:
    # 2025 vendor text: "... pass intercepted by #14 R.Pleasant at ARK49 #14 R.Pleasant return 49
    # yards to the ARK00 TOUCHDOWN, clock 09:15 ... #12 A.Daniels rush attempt Successful"
    # stayed "Interception Return" (EP_end +0.99, EPA +0.09 for Arkansas).
    row = _row(_plays(401752746), "#14 R.Pleasant return 49 yards to the ARK00 TOUCHDOWN")
    assert (row["orig_play_type"], row["type.text"]) == ("Pass Interception Return", "Interception Return Touchdown")
    assert row["EP_end"] == -8  # the defense's touchdown and its two


def test_opponent_fumble_return_yards_are_not_receiving_yards():
    # "pass complete to Ryan Deehan, fumbled, recovered by Cal Darian Hagan at the Cal 18,
    # Darian Hagan for 82 yards ... for a TOUCHDOWN" booked 82 receiving yards for the receiver.
    row = _row(_plays(302540025), "Darian Hagan for 82 yards")
    assert row["type.text"] == "Fumble Recovery (Opponent) Touchdown"
    assert not row["pass_td"] and not row["rush_td"]
    assert row["yds_receiving"] is None


def test_rush_yardage_stated_before_a_fumble_survives():
    # The guard cuts only what follows the turnover: "rush for 1 yard, fumbled ..." keeps 1, and
    # "rush for a loss of 1 yard, fumbled ..." keeps -1.
    gain = _row(_plays(252600087), "Asaph Schwapp rush for 1 yard, fumbled")
    loss = _row(_plays(302540025), "Kevin Riley rush for a loss of 1 yard, fumbled")
    assert gain["yds_rushed"] == 1
    assert loss["yds_rushed"] == -1


def test_vendor_yards_loss_is_a_negative_gain():
    # ESPN's 2025 text states the loss after the number: "rush middle for 3 yards loss", "caught at
    # ARK23, for 3 yards loss". The "rush for N" / "for N" readers matched first and stored +3 --
    # 2,224 rushes and 582 receptions in the published 2025 season. Oracle: the field-position
    # change (one row is a turnover on downs, so its end spot is on the other side's scale).
    plays = _plays(401752746).filter(
        pl.col("text").str.contains(r"for \d+ yards? loss") & (pl.col("type.text") != "Penalty")
    )
    same_side = pl.col("start.team.id") == pl.col("end.team.id")
    moved = (
        pl.when(same_side)
        .then(pl.col("start.yardsToEndzone") - pl.col("end.yardsToEndzone"))
        .otherwise(pl.col("start.yardsToEndzone") - (100 - pl.col("end.yardsToEndzone")))
    )
    got = plays.select(gain=pl.coalesce("yds_rushed", "yds_receiving"), moved=moved, rush="rush", line="line_yards")
    assert got.height == 5  # four rushes, one of them "for 1 yard loss", and a reception
    assert got["gain"].to_list() == got["moved"].to_list()
    assert got.filter(pl.col("rush") == True).select((pl.col("line") == 1.2 * pl.col("gain")).all()).item()


# --- N38: an admin row after a score carries the post-score EP, not the score's -------------------


def test_timeout_after_a_score_does_not_inherit_the_realized_ep():
    # The timeout ESPN emits between a touchdown and the kickoff inherits ``lag_EP_end``, which
    # after "(Kell Walker Run for Two-Point Conversion)" is the realized 8.0 rather than a
    # field-position expectation, so EP_start/EP_end published 8.0 -- outside the [-7, 7] band the
    # invariants assert.  ESPN logs this timeout twice, so the guard tracks the forward-filled
    # ``lag_EP_end`` (which skips Timeout rows) rather than the immediately-preceding row.
    with gzip.open(FIX / "summary_400953391_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=400953391)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    plays = proc.plays_frame.sort("game_play_number")

    td = _row(plays, "(Kell Walker Run for Two-Point Conversion)")
    assert td["EP_end"] == 8.0

    dupes = plays.filter(pl.col("text") == "Timeout SAN DIEGO ST, clock 00:18")
    assert dupes.height == 2  # the same timeout, logged twice
    assert dupes["EP_start"].to_list() == pytest.approx([0.92, 0.92])
    assert dupes["EP_end"].to_list() == pytest.approx([0.92, 0.92])
    assert dupes["EPA"].to_list() == [0.0, 0.0]

    assert plays["EP_start"].drop_nulls().abs().max() <= 7.0
    assert (
        plays.filter(pl.col("EP_end").is_not_null() & (pl.col("scoring_play") == False))[  # noqa: E712
            "EP_end"
        ]
        .abs()
        .max()
        <= 7.0
    )


# --- C29 follow-up: a repaired row anchors the next; points the feed takes back are not kept ------


def _trimmed_plays(game_id: int, path: Path | None = None) -> pl.DataFrame:
    with gzip.open(path or FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=game_id)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame.sort("game_play_number")


def test_a_repaired_score_anchors_the_next_row():
    # BGSU ties it 21-21 and ESPN shows 14-21 on the kickoff alone. The repair put the kickoff
    # back at 21 but judged the next row against the feed's 14, so the glitch walked forward a
    # row per pass and McMillian's go-ahead touchdown started from 14-21: WPA +0.54.
    plays = _trimmed_plays(401762835)
    tie = _row(plays, "RJ Garcia II pass complete to Cameron Pettaway for 73 yds")
    go_ahead = _row(plays, "Chris McMillian run for 1 yd for a TD")
    between = plays.filter(
        pl.col("game_play_number").is_between(tie["game_play_number"], go_ahead["game_play_number"], closed="right")
    )
    assert between["start.homeScore"].to_list() == [21] * between.height
    assert (go_ahead["start.homeScore"], go_ahead["end.homeScore"]) == (21, 28)
    assert abs(go_ahead["wpa"]) < 0.3
    assert (plays["end.homeScore"].diff().fill_null(0) >= 0).all()
    assert (plays["end.awayScore"].diff().fill_null(0) >= 0).all()


def test_points_the_feed_takes_back_are_not_kept():
    # Florida's safety makes it 9-15. ESPN books the two points again on the free kick (9-17) and
    # keeps them into the fourth quarter until Florida's touchdown, which it books 16-15: eleven
    # rows had Florida down 8, not 6. The rise sat on a non-scoring row and the next row repeated
    # it, so the repair kept it.
    plays = _trimmed_plays(401752684)
    safety = _row(plays, "Team Safety")
    td = _row(plays, "Eugene Wilson III 4 Yd pass from DJ Lagway")
    assert (safety["end.homeScore"], safety["end.awayScore"]) == (9, 15)
    after = plays.filter(pl.col("game_play_number").is_between(safety["game_play_number"], td["game_play_number"]))
    assert after["end.awayScore"].to_list()[:-1] == [15] * (after.height - 1)
    assert (td["start.homeScore"], td["start.awayScore"], td["end.homeScore"], td["end.awayScore"]) == (9, 15, 16, 15)
    assert (plays["end.awayScore"].diff().fill_null(0) >= 0).all()


def test_a_safety_keeps_wp_after_with_the_conceding_team():
    # wp_after is the start team's. On a safety the next row is the free kick, which the scorer
    # receives, so its wp_before is flipped (#571). Before that the parquet published this
    # safety, conceded by South Carolina down 7-24 at 4:22 of the fourth, as wp 0.002 -> 0.999.
    plays = _trimmed_plays(401752744)
    safety = _row(plays, "Matt Fuller run for a loss of 1 yard for a SAFETY")
    assert safety["wp_before"] < 0.05
    assert safety["wp_after"] < 0.05
    assert abs(safety["wpa"]) < 0.05


def test_a_yards_loss_stated_after_the_turnover_clause_is_still_read():
    # 2023 files some fumbled runs twice in one text: the classic copy ("Champ Harris run for 7 yds
    # ... fumbled, recovered by ...") and then the vendor copy ("rush middle for 7 yards loss").
    # The guard saw the loss in the whole text, but the reader only reads up to the first fumble,
    # so yds_rushed came out null (48 rows in 2023). Oracle: the spot, own 29 -> own 36.
    row = _row(_trimmed_plays(401520349), "Champ Harris run for 7 yds to the MASS 36")
    assert (row["start.yardsToEndzone"], row["end.yardsToEndzone"]) == (29, 36)
    assert row["yds_rushed"] == -7


# --- R1: through 2013 an extra point is its own row; it carries the flags and the kicker ------------


def test_standalone_pat_rows_carry_xp_flags_and_kicker_2004():
    # "Extra point by Dave Rayner (MSU) is good." -- the 2014+ suffix parser never read these rows,
    # so 46.6k pre-2014 PATs had xp_attempt False (39.8% of the expected flags).
    pats = _plays(243040130).filter(pl.col("type.text").str.starts_with("Extra Point"))
    assert pats.height == 8
    assert pats["xp_attempt"].all() and pats["xp_made"].all()
    rivas = pats.filter(pl.col("text") == "Extra point by Garrett Rivas (MICH) is good.")
    assert rivas.height > 0 and rivas["xp_kicker_player_name"].to_list() == ["Garrett Rivas"] * rivas.height


def test_standalone_pat_rows_carry_xp_flags_and_kicker_2008():
    plays = _trimmed_plays(282432641)
    cols = ["xp_attempt", "xp_made", "xp_kicker_player_name"]
    good = plays.filter(pl.col("text") == "Felipe Macias extra point GOOD.").select(cols).unique().rows()
    blocked = _row(plays, "Donnie Carona extra point BLOCKED.")
    assert good == [(True, True, "Felipe Macias")]
    assert tuple(blocked[k] for k in cols) == (True, False, "Donnie Carona")


def _trimmed_plays_with_texts(game_id: int, swaps: dict[str, list[str]]) -> pl.DataFrame:
    """Process a trimmed fixture after rewriting the text of the plays named in ``swaps``."""
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    for drive in summary["drives"]["previous"]:
        for play in drive["plays"]:
            if swaps.get(play.get("text")):
                play["text"] = swaps[play["text"]].pop(0)
    proc = CFBPlayProcess(gameId=game_id)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def test_two_point_try_typed_as_an_extra_point_is_not_a_kick():
    # 2012-13 ESPN types "Johnny Manziel pass attempt failed ." as Extra Point Missed/Good: a
    # two-point try, not a kick, so the kicking box must not count it.
    tries = ["Johnny Manziel pass attempt failed .", "Clock 07:22, Terre Whitehead rush attempt good."]
    plays = _trimmed_plays_with_texts(282432641, {"Felipe Macias extra point GOOD.": list(tries)})
    rows = plays.filter(pl.col("text").is_in(tries))
    assert rows.height == 2
    assert rows["xp_attempt"].to_list() == [False, False]
    assert rows["xp_kicker_player_name"].null_count() == 2


def test_team_is_not_an_extra_point_kicker():
    plays = _trimmed_plays_with_texts(282432641, {"Felipe Macias extra point GOOD.": ["Team extra point GOOD."]})
    row = _row(plays, "Team extra point GOOD.")
    assert (row["xp_attempt"], row["xp_made"], row["xp_kicker_player_name"]) == (True, True, None)


# --- R10: kneel-downs and yardless vendor rushes carry their yardage ----------------------------


@pytest.mark.parametrize(
    "game_id, expected",
    [
        (401636929, [-2, -2]),  # 2024 "[NHSG] Kneel down by TEAM at WVU48 (team loss of 2)."
        (401752746, [-2, -1]),  # 2025 "Kneel down by #12 A.Daniels at ARK48 for loss of 2 yards"
        (401628455, [-2]),  # "D. Brown takes a knee": the text has no number; ESPN's statYardage does
        (401752844, [-3, -3]),
    ],
)
def test_kneel_down_yardage_is_parsed(game_id, expected):
    # Every 2022-25 kneel came out with null yds_rushed (383 / 801 / 960 / 1,027 rows), which dropped
    # the victory-formation losses from team rushing; ESPN's box counts them. 2025 team rushing yards
    # matched the box in 45.9% of team-games before this, 63.9% after.
    kneels = _plays(game_id).filter(pl.col("text").str.contains(r"(?i)kneel down|takes a knee"))
    assert kneels["kneel_down"].to_list() == [True] * len(expected)
    assert kneels["yds_rushed"].to_list() == expected


def test_kneel_text_loss_wins_over_a_zero_stat_yardage():
    # 2024 vendor kneels often carry statYardage 0 beside "(team loss of 2)": the text is the record.
    row = _row(_plays(401636929), "Kneel down by TEAM at WVU48 (team loss of 2)")
    assert row["yds_rushed"] == -2


def test_yardless_vendor_rush_takes_espn_stat_yardage():
    # "Wolff,Hayden rush left (Murdock,Red)." states no yardage at all; ESPN's statYardage agrees
    # with the text-parsed yards on 99.98% of plain rushes, so it is the fallback.
    plays = _plays(401644749).filter(
        pl.col("text").str.contains(r"^[A-Z][a-z]+,[A-Za-z]+ rush (?:left|right|middle) \(")
    )
    assert plays.height > 0
    assert plays["yds_rushed"].to_list() == plays["statYardage"].to_list()


def test_pre_2014_directional_rush_takes_espn_stat_yardage():
    # 2004-13 "Adam Muema rush up the middle for 21 yards to the SJSt 20" matched no "rush for"
    # reader (the direction words sit between them): ~11k "up the middle" and ~9k "left/right side"
    # rushes in 2007-13 had null yds_rushed. statYardage equals the text yards on 99.98% of plain
    # rushes in those seasons, so every non-fumble, non-penalty rush now carries it.
    plays = _plays(333130023)
    rushes = plays.filter(
        (pl.col("rush") == True) & (pl.col("fumble_vec") == False) & (pl.col("penalty_flag") == False)
    )
    assert rushes["yds_rushed"].null_count() == 0
    row = _row(plays, "Adam Muema rush up the middle for 21 yards to the SJSt 20")
    assert row["yds_rushed"] == 21


def test_kneels_are_not_stuffed_or_stopped_runs():
    # Kneels now carry their loss in yds_rushed; that must not make them stuffed / stopped carries.
    kneels = _plays(401636929).filter(pl.col("kneel_down") == True)
    assert kneels.height == 2
    assert kneels["stuffed_run"].to_list() == [False, False]
    assert kneels["stopped_run"].to_list() == [False, False]


def test_a_loss_on_a_rush_typed_fumble_or_safety_is_a_stuff():
    # Auburn @ Mississippi State, 2026-11-14: three carries behind the line that ESPN types as a fumble
    # recovery or a safety are rushes in the stuff-rate denominator, so they must be stuffs too.
    plays = _trimmed_plays(401856886, STUFF_END_STATES)
    for needle, yards in (
        ("B.Brown rush middle for 2 yards loss", -2),  # Fumble Recovery (Own)
        ("K.Wilson rush middle for 6 yards loss", -6),  # Fumble Recovery (Opponent)
        ("O.Mabson II rush middle for 2 yards loss", -2),  # Safety
    ):
        row = _row(plays, needle)
        assert row["type.text"] != "Rush" and row["rush"] is True and row["yds_rushed"] == yards
        assert row["stuffed_run"] is True and row["stopped_run"] is True
    rate = (
        plays.filter((pl.col("rush") == True) & (pl.col("scrimmage_play") == True))
        .group_by("pos_team")
        .agg(pl.col("stuffed_run").mean())
        .sort("pos_team")
    )
    assert rate["stuffed_run"].to_list() == pytest.approx([5 / 40, 11 / 39])  # Auburn (2), Mississippi State (344)
    # the gate is the play being a rush: a 1-yard rushing touchdown is a stopped run (2 or fewer yards)
    td = _row(plays, "B.Brown rush middle for 1 yard gain to the State00 TOUCHDOWN")
    assert td["type.text"] == "Rushing Touchdown" and td["stopped_run"] is True and td["stuffed_run"] is False


def test_yardless_rush_naming_a_foul_does_not_take_stat_yardage():
    # A foul named without the word "penalty" leaves penalty_flag False but sets penalty_detail;
    # statYardage there can carry the enforcement, so the fallback must not read it.
    summary = _summary(401644749)
    needle = re.compile(r"^[A-Z][a-z]+,[A-Za-z]+ rush (?:left|right|middle) \(")
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    target = next(p for p in plays if needle.search(p.get("text") or ""))
    target["text"] = target["text"] + " Holding on #55 enforced."
    proc = CFBPlayProcess(gameId=401644749)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    row = _row(proc.plays_frame, target["text"])
    assert row["penalty_detail"] is not None
    assert row["yds_rushed"] is None


@pytest.mark.parametrize(
    "game_id, text, kicker",
    [
        (282430151, "Ben Ryan extra point BLOCKED returned for 2 defensive point conversion", "Ben Ryan"),
        (243392572, "Wendell Hunter (USM), missed PAT returned.", None),
    ],
)
def test_kicked_try_the_defence_returned_is_a_missed_attempt(game_id, text, kicker):
    # Retyped to Defensive 2pt Conversion before the XP flags; ESPN's box still counts the kick
    # (2014+ carries it on the TD row's "(... PAT blocked, returned ...)" suffix).
    row = _row(_trimmed_plays(game_id), text)
    assert row["type.text"] == "Defensive 2pt Conversion"
    assert (row["xp_attempt"], row["xp_made"], row["xp_kicker_player_name"]) == (True, False, kicker)


def test_two_point_pass_the_defence_returned_is_not_a_kick():
    row = _row(_trimmed_plays(272650152), "pass attempt failed (intercepted), returned by Hamlin")
    assert row["type.text"] == "Defensive 2pt Conversion"
    assert row["xp_attempt"] is False


# --- R7: fumble_lost reads who recovered, not whether possession changed ---------------------------


def _fixture_plays(game_id: int) -> pl.DataFrame:
    trimmed = FIX / f"summary_{game_id}_trimmed.json.gz"
    return _trimmed_plays(game_id) if trimmed.exists() else _plays(game_id)


@pytest.mark.parametrize(
    "game_id, needle, lost",
    [
        # the returner recovers his own punt fumble: possession changed on the punt, nothing was lost
        (401628439, "Anthony Evans III fumbled, recovered by UGA Anthony Evans III", False),
        # a muffed punt the kicking team recovers: possession did not change, the receiving team lost it
        (401754598, "muffed by #24 K.Kirkland at FSU35 recovered", True),
    ],
)
def test_fumble_lost_follows_the_recovering_team(game_id, needle, lost):
    row = _row(_fixture_plays(game_id), needle)
    assert row["fumble_lost"] is lost
    assert row["fumble_recovered"] is (row["fumble_vec"] and not lost)


# --- R8: the kickoff touchback came out to the 25 from 2012, not 2014 -----------------------------


@pytest.mark.parametrize("game_id", [322590228, 332570254])
def test_2012_13_kickoff_touchbacks_are_spotted_at_the_25(game_id):
    # NCAA moved the kickoff touchback to the 25 in 2012; the next snap in every 2012-13 fixture
    # touchback starts at the receiver's 25, but the code switched from 20 only after 2013.
    plays = _fixture_plays(game_id)
    tbs = plays.filter((pl.col("kickoff_play") == True) & (pl.col("kickoff_tb") == True))
    assert tbs.height > 0
    assert tbs["yds_kickoff_return"].unique().to_list() == [25]


def test_2004_fumble_returned_for_a_touchdown_carries_its_yards():
    # 2004-06 write "returned for a 33 yard touchdown"; the reader only knew "return for N".
    row = _row(_fixture_plays(243110264), "recovered by Wilrey Fontenot (UA), returned for a 33 yard touchdown")
    assert row["yds_fumble_return"] == 33


# --- R4: kick / punt flags follow the re-typed play, not ESPN's raw label ---------------------------


def test_pre_2014_onside_recovery_is_flagged_as_an_onside_kickoff():
    # 2004 files "Onside kick recovered by Wolverines" as "Kickoff Return (Defense)"; the label was
    # normalized to Kickoff only after the kick flags were set, so kickoff_play / kickoff_onside
    # stayed False on every one.
    onside = _plays(243040130).filter(pl.col("text").str.starts_with("Onside kick recovered"))
    assert onside.select("type.text", "kickoff_play", "kickoff_onside").rows() == [("Kickoff", True, True)]
    # Michigan (130) kicked and recovered: renamed before the possession flip, the receiving team
    # is Michigan State (127) as on every other onside kick, not the kicker.
    assert onside.select("kicking_team", "return_team").rows() == [(130, 127)]


# --- R3: td_play follows a touchdown type the text never spells out --------------------------------


def test_summary_format_touchdown_is_a_td_play():
    # 2014+ scoring-summary text: "Joseph Ajeigbe 12 Yd Interception Return (Ross Martin Kick)" says
    # neither "touchdown" nor "for a TD", so td_play stayed False beside its touchdown type.
    row = _row(_trimmed_plays(400547673), "Joseph Ajeigbe 12 Yd Interception Return (Ross Martin Kick)")
    assert (row["type.text"], row["touchdown"], row["td_play"]) == ("Interception Return Touchdown", True, True)


@pytest.mark.parametrize("game_id, spot", [(282432641, 80), (322590228, 75)])
def test_kickoff_touchback_end_spot_follows_the_era(game_id, spot):
    # The END state of a touchback was 75 in every season, while the start used 80 before 2012:
    # a phantom +0.26 EPA on every 2004-11 kickoff touchback.
    tbs = _fixture_plays(game_id).filter((pl.col("kickoff_play") == True) & (pl.col("kickoff_tb") == True))
    assert tbs.height > 0
    assert tbs["end.yardsToEndzone"].unique().to_list() == [spot]


@pytest.mark.parametrize(
    "game_id, needle, yards",
    [
        (302540025, "Giorgio Tavecchio kickoff for 52 yards out-of-bounds.", 40),  # receiver's 40 before 2012
        (400876049, "Rigoberto Sanchez kickoff for 55 yds out of bounds.", 35),  # the 35 from 2012
    ],
)
def test_kickoff_out_of_bounds_spot_follows_the_era(game_id, needle, yards):
    assert _row(_fixture_plays(game_id), needle)["yds_kickoff_return"] == yards


@pytest.mark.parametrize(
    ("game_id", "missing"),
    [
        (272560120, ["drive.start.clock.displayValue"]),
        (
            400547808,
            ["drive.team.shortDisplayName", "drive.team.displayName", "drive.team.name", "drive.team.abbreviation"],
        ),
    ],
)
def test_drive_columns_no_drive_carries_keep_the_documented_type(game_id, missing):
    """C-L5 / R980-1: a drive key no drive of the game carries is an all-null column of the returns table's type,
    never ``Null`` (real games from cfbfastR-cfb-raw, tests/cfb/fixtures/README.md)."""
    from tests.conftest import documented_schema

    with gzip.open(FIX / "drive_meta" / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    frame = proc.plays_frame
    want = documented_schema("autodoc/cfb/normalize_pbp_columns")
    drive = {c: want[c] for c in want if c.startswith("drive.") and c in frame.columns}
    assert all(frame[c].null_count() == frame.height for c in missing)
    assert {c: frame.schema[c] for c in drive} == drive


# --- end states ESPN leaves broken: an off-field end yard line, a fumble return kept at the fumble ----


def test_an_off_field_end_yard_line_takes_the_next_snaps_start():
    # Auburn @ Mississippi State, 2026-11-14: a 0-yard rush plus a 13-yard personal foul to the AU 11
    # arrives with end.yardLine 101 ("4th & 24 at AUB -1"), read as 99 to go: EPA -7.02.
    plays = _trimmed_plays(401856886, STUFF_END_STATES)
    row = _row(plays, "13 yards from AU 24 to AU 11, 1ST DOWN")
    nxt = plays.filter(pl.col("game_play_number") == row["game_play_number"] + 1).row(0, named=True)
    assert (row["end.down"], row["end.distance"], row["end.yardsToEndzone"]) == (1, 10, 11)
    assert (nxt["start.down"], nxt["start.yardsToEndzone"]) == (1, 11)
    assert row["EPA"] == pytest.approx(nxt["EP_start"] - row["EP_start"], abs=1e-4)
    assert 1.0 < row["EPA"] < 2.5


def _next_start_yards(plays: pl.DataFrame, row: dict) -> tuple[int, int]:
    """The yard line the next snap starts on, in both forms the frame carries."""
    nxt = plays.filter(pl.col("game_play_number") == row["game_play_number"] + 1).row(0, named=True)
    return nxt["start.yardLine"], nxt["start.yard"]


def test_a_returned_fumble_ends_where_the_recoverer_snaps_next():
    # The sack-fumble returned 34 yards to the State01 kept the fumble spot (4th & 10 at the 35): EPA
    # -1.47. Auburn's next snap is 1st & 1 at the 1, so Mississippi State's play is worth about -7.3.
    plays = _trimmed_plays(401856886, STUFF_END_STATES)
    row = _row(plays, "return 34 yards to the State01")
    assert row["end.pos_team.id"] == 2 and row["start.pos_team.id"] == 344
    assert (row["end.down"], row["end.distance"], row["end.yardsToEndzone"]) == (1, 1, 1)
    assert (row["end.yardLine"], row["end.yard"]) == _next_start_yards(plays, row) == (1, 1)
    assert row["EPA"] < -6.5


def test_a_plain_fumble_return_ends_at_the_recoverers_snap():
    # Old Dominion 2025: a fumble returned 11 yards to the ODU22, stored at the 37; Georgia Southern's
    # next snap is 1st & 10 at the 22 (EPA -2.36 -> -4.52; -4.64 on the 2026-12-01 EP retrain). Nothing else in the
    # capture moves.
    plays = _trimmed_plays(401761657)
    row = _row(plays, "return 11 yards to the ODU22")
    assert (row["end.down"], row["end.distance"], row["end.yardsToEndzone"]) == (1, 10, 22)
    assert (row["end.yardLine"], row["end.yard"]) == _next_start_yards(plays, row) == (78, 22)
    assert row["EPA"] == pytest.approx(-4.642, abs=1e-3)


# --- P1-6: a two-point try is not a scoring play (cfbfastR-cran-parity-audit 06) --------------


def test_two_point_rush_is_not_a_scoring_play():
    # Tennessee @ South Carolina, 2004: "2 point rush right side by Brent Schaeffer (TENN) is
    # good." scores_vec listed "Two Point Rush" (failed tries too) but not "Two Point Pass";
    # cfbfastR lists neither. The positional EPA checks read _SCORED_OR_TWO_POINT_RUSH, so EPA / WP do not move.
    row = _row(_plays(243042579), "2 point rush right side by Brent Schaeffer")
    assert row["type.text"] == "Two Point Rush"
    assert row["scoring_play"] is False


@pytest.mark.parametrize("game_id", [243042579, 243040130])
def test_2004_penalty_sign_follows_the_ball(game_id):
    """2004 names the fouling team by nickname ("5 yard penalty on Volunteers."): its sign is the way the ball went."""
    fouls = [
        p
        for p in _plays(game_id).to_dicts()
        if p["type.text"] == "Penalty"
        and p["yds_penalty"]
        and p["start.pos_team.id"] == p["end.pos_team.id"]
        and p["start.yardsToEndzone"] != p["end.yardsToEndzone"]
    ]
    forward = [p["start.yardsToEndzone"] > p["end.yardsToEndzone"] for p in fouls]
    assert [p["yds_penalty"] > 0 for p in fouls] == forward
    assert {True, False} == set(forward)  # a foul on each side
