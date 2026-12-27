"""Plays an ESPN file holds twice are dropped once, and real repeats stay.

ESPN files a drive again under new ids, in another quarter or without a clock, and leaves the first
filing in. The judge is ESPN's own team box in the same capture, which the plays never touch.

Fixtures, trimmed from ``cfbfastR-cfb-raw/cfb/json/raw/{game_id}.json`` (see
``test_cfb_pbp_offline._trimmed``). Filed twice:

* ``401636866`` -- TCU-UCF 2024: drives filed again under the next drive id, clocks 2-15 s off.
* ``401762818`` -- New Hampshire-Ball State 2025: the whole game in two text formats.
* ``260020057`` -- Iowa-Florida, January 2006: the third quarter filed in the second as well.
* ``401282184`` -- SE Louisiana-Louisiana Tech 2021: the first half again with every clock at 0:00.
* ``400548335`` -- Vanderbilt-Mississippi State 2014: drives filed again with no start spot.

Real repeats, which the rule must leave alone:

* ``401112265`` -- Boston College-Rutgers 2019: two touchdown drives end on the same three plays.
* ``312600158`` -- Washington-Nebraska 2011: the same 1-yard touchdown twice in nine seconds,
  around a fumbled kickoff.
* ``401760395`` -- Nevada-New Mexico 2025: the same 2-yard run on 1st and 12, before and after a
  pass interference and a hold.
* ``401327913`` -- Fordham-Nebraska 2021: every play of a period at one spot and 0:00.
* ``302890150``, ``322942309`` -- a row that carries the type and gain of the play before it and the
  words of another.
* ``400869703`` -- two touchback drives 25 seconds apart open with the same incompletion.

One copy each, named where it is tested: ``401628416``, ``312742426``, ``323150249``,
``263080052``, ``292550142``, ``401309542``, ``282432426``.
"""

from __future__ import annotations

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.cfb.cfb_pbp as cfb_pbp_mod
from sportsdataverse.cfb._refiled_plays import _same_scores, _wrong_quarter, drop_refiled_plays
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.football.drive_points import with_drive_points

FIX = Path(__file__).parent / "fixtures" / "refiled"
# some of these captures carry no pregame line; a market one keeps DefaultOddsWarning quiet
ODDS = {
    "gameSpread": 2.5,
    "overUnder": 55.5,
    "homeFavorite": True,
    "gameSpreadAvailable": True,
    "overUnderAvailable": True,
}


class _Reached(Exception):
    """The plays as they go into the rule."""


def _summary(game_id: int) -> dict:
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


@lru_cache(maxsize=None)
def _plays_in(game_id: int) -> pl.DataFrame:
    """ESPN's plays as the parser hands them to the rule: its own order, after its other copy rules."""

    def stop(plays_df: pl.DataFrame) -> pl.DataFrame:
        raise _Reached(plays_df)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(cfb_pbp_mod, "_drop_refiled_plays", stop)
        proc = CFBPlayProcess(gameId=game_id, join_participants=False, odds_override=ODDS)
        proc.espn_cfb_pbp(summary=_summary(game_id))
        with pytest.raises(_Reached) as reached:
            proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return reached.value.args[0]


def _attempts(plays_df: pl.DataFrame) -> dict[str, tuple[int, int]]:
    """Rushes (sacks are rushes in college) and passes by team id, from ESPN's play types."""
    kind = pl.col("type.text").str.to_lowercase()
    rush = kind.str.contains("rush|sack")
    passed = kind.str.contains("pass|interception") & ~rush
    counts = (
        plays_df.filter(~pl.col("text").fill_null("").str.contains("(?i)no play"))
        .group_by("start.team.id")
        .agg(rush=rush.sum(), passed=passed.sum())
        .drop_nulls("start.team.id")
    )
    return {str(team): (rushes, passes) for team, rushes, passes in counts.iter_rows()}


def _box(game_id: int) -> dict[str, tuple[int, int]]:
    """ESPN's official rushes and passes by team id."""
    out = {}
    for team in _summary(game_id)["boxscore"]["teams"]:
        stats = {s["name"]: s["displayValue"] for s in team["statistics"]}
        passes = int(stats["completionAttempts"].replace("-", "/").split("/")[1])
        out[str(team["team"]["id"])] = (int(stats["rushingAttempts"]), passes)
    return out


def _error(plays_df: pl.DataFrame, game_id: int) -> int:
    """Attempts off ESPN's box, both teams, rushes and passes."""
    ours = _attempts(plays_df)
    return sum(abs(a - b) for team, box in _box(game_id).items() for a, b in zip(ours[team], box))


# (game, attempts off the box with the copies in, the most that may be left)
FILED_TWICE = [
    (401636866, 94, 5),
    (401762818, 127, 4),
    (260020057, 43, 3),
    (401282184, 61, 7),
    (400548335, 32, 6),
]


@pytest.mark.parametrize(("game_id", "doubled", "left"), FILED_TWICE)
def test_a_game_filed_twice_comes_back_to_the_box_score(game_id, doubled, left):
    plays = _plays_in(game_id)
    assert _error(plays, game_id) >= doubled
    assert _error(drop_refiled_plays(plays), game_id) <= left


@pytest.mark.parametrize("game_id", [401112265, 312600158, 401760395, 401327913, 302890150, 400869703])
def test_real_repeats_stay(game_id):
    plays = _plays_in(game_id)
    repeats = plays.filter(pl.struct("text", "start.down", "start.distance", "start.yardsToEndzone").is_duplicated())
    assert repeats.height >= 2
    assert drop_refiled_plays(plays)["id"].to_list() == plays["id"].to_list()


@lru_cache(maxsize=None)
def _parsed(game_id: int) -> pl.DataFrame:
    """The game's plays as the parser publishes them."""
    proc = CFBPlayProcess(gameId=game_id, join_participants=False, odds_override=ODDS)
    proc.espn_cfb_pbp(summary=_summary(game_id))
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame


def test_the_parser_applies_the_rule():
    """The published plays are the rule's, so the box check above holds for the parser itself."""
    plays = _parsed(401636866)
    assert plays.height < 200  # 291 with the copies in
    official = _box(401636866)
    rush = (pl.col("rush") == True) | (pl.col("sack") == True)
    counts = plays.group_by("start.pos_team.id").agg(rush=rush.sum(), passed=(pl.col("pass_attempt") == True).sum())
    for team, rushes, passes in counts.iter_rows():
        assert abs(rushes - official[str(team)][0]) <= 1
        assert abs(passes - official[str(team)][1]) <= 3


def test_a_touchdown_drive_filed_under_two_drive_ids_scores_once():
    """401636866 ended UCF 35, TCU 34. With a TCU touchdown under two drive ids its drives made 41."""
    plays = with_drive_points(_parsed(401636866)).filter(pl.col("scrimmage_play") == True)
    drives = plays.group_by("drive.id", "pos_team").agg(
        pl.col("drive_pts").max(), result=pl.col("drive.result").first(), periods=pl.col("period").n_unique()
    )
    points = {str(team): pts for team, pts in drives.group_by("pos_team").agg(pl.col("drive_pts").sum()).iter_rows()}
    assert points == {"2628": 34.0, "2116": 35.0}
    # each scoring drive sits under its own label, whichever filing it came from
    scored = drives.filter(pl.col("drive_pts") > 0)
    assert scored.filter(pl.col("drive_pts") == 7)["result"].unique().to_list() == ["TD"]
    assert scored.filter(pl.col("drive_pts") == 3)["result"].unique().to_list() == ["FG"]


def test_a_play_only_the_dropped_filing_has_moves_to_the_drive_kept():
    """401636866: TCU's drive 6 opened with an incompletion to Jack Bech that drive 4 never had."""
    plays = _plays_in(401636866)
    bech = pl.col("text").str.contains("pass incomplete to Jack Bech") & (pl.col("clock.displayValue") == "5:34")
    assert plays.filter(bech)["drive.id"].to_list() == ["4016368666"]
    kept = drop_refiled_plays(plays)
    assert kept.filter(bech)["drive.id"].to_list() == ["4016368664"]
    # with everything ESPN says about that drive
    drive = kept.filter(pl.col("drive.id") == "4016368664")
    assert drive.select(pl.col("^drive\\..*$").n_unique()).row(0) == (1,) * len(drive.select("^drive\\..*$").columns)


def test_the_filing_with_spots_stays():
    """401309899 (Arizona-Washington State 2021): drives filed again with the start spot lost (0)."""
    plays = _plays_in(401309899)
    kept = drop_refiled_plays(plays)
    gone = plays.join(kept, on="id", how="anti").filter(pl.col("start.down") > 0)
    assert gone.height >= 15
    assert gone.filter(pl.col("start.yardsToEndzone") != 0).height <= 2


def test_a_copy_left_in_the_dropped_filing_is_not_moved_next_to_its_twin():
    """401282183 (Georgia Southern-Florida Atlantic 2021): Ford's loss of 2 on 3rd and 1 is one play."""
    ford = pl.col("text").str.contains("Johnny Ford run for a loss of 2 yards") & (pl.col("start.down") == 3)
    plays = _plays_in(401282183)
    assert plays.filter(ford).height == 2
    assert drop_refiled_plays(plays).filter(ford).height == 1


def test_overtime_filed_in_the_fourth_quarter_too_stays_in_overtime():
    """400944842 (Louisiana Monroe-Louisiana 2017): overtime at 15:00 of the fourth quarter and 0:00 of the fifth."""
    plays = _plays_in(400944842)
    run = pl.col("text").str.contains("Trey Ragas run for 3 yds") & (pl.col("start.distance") == 10)
    late = run & (pl.col("drive.id") == "40094484228")
    assert sorted(plays.filter(late)["period.number"]) == [4, 5]
    assert drop_refiled_plays(plays).filter(late)["period.number"].to_list() == [5]
    assert _error(drop_refiled_plays(plays), 400944842) <= 1 < _error(plays, 400944842)
    # even in a game whose other quarters were filed a quarter late
    assert _wrong_quarter({"period": 4}, {"period": 5}, late_filing_wrong=True) == 4


def test_the_gain_that_fits_the_spots_stays():
    """401645342 (UAB-Army 2024): a run from the 75 back to the 79 is filed as 4 and as -4."""
    spots = (pl.col("start.yardsToEndzone") == 75) & (pl.col("end.yardsToEndzone") == 79)
    runs = (pl.col("type.text") == "Rush") & spots
    plays = _plays_in(401645342)
    assert sorted(plays.filter(runs)["statYardage"]) == [-4, 4]
    kept = drop_refiled_plays(plays).filter(runs)
    assert kept["statYardage"].to_list() == [-4]
    assert "loss of 4" in kept["text"][0]


def test_a_made_field_goal_filed_under_two_drives_counts_once():
    """252452117 (Central Michigan-Indiana 2005): the row that follows its drive's snaps stays."""
    kick = pl.col("text").str.contains("Rick Albreski 31 yard field goal GOOD")
    plays = _plays_in(252452117)
    assert plays.filter(kick)["start.yardsToEndzone"].to_list() == [13, 82]
    kept = drop_refiled_plays(plays).filter(kick)
    assert kept.select("drive.id", "start.yardsToEndzone").rows() == [("25245211712", 13)]
    drives = with_drive_points(_parsed(252452117)).filter(pl.col("pos_team").cast(pl.Utf8) == "2117")
    assert drives.group_by("drive.id").agg(pl.col("drive_pts").max())["drive_pts"].sum() == 13  # 16 with both


def test_of_two_field_goals_that_both_follow_the_labeled_drive_stays():
    """282782116 (SMU-UCF 2008): Daly's 36-yarder ends two drive ids; ESPN calls only the first a field goal."""
    kick = pl.col("text").str.contains("Daren Daly 36 yard field goal GOOD")
    plays = _plays_in(282782116)
    assert plays.filter(kick)["drive.id"].to_list() == ["28278211602", "28278211604"]
    assert drop_refiled_plays(plays).filter(kick)["drive.id"].to_list() == ["28278211602"]


def test_two_backs_stopped_at_the_one_around_a_penalty_both_ran():
    """401416598 (Louisiana-Eastern Michigan 2022): a hold in the end zone gives first down back at the 1."""
    runs = pl.col("text").str.contains("(?:Chris Smith|Jacob Kibodi) run for no gain to the EMich 1")
    plays = _plays_in(401416598)
    assert plays.filter(runs).height == 2
    assert drop_refiled_plays(plays).filter(runs).height == 2


def test_a_made_field_goal_filed_for_both_teams_stays_with_the_kicker():
    """272792711 (Akron-Western Michigan 2007): Akron's 51-yarder is also filed, in other words, on Western's drive."""
    kick = pl.col("text").str.contains("51 yard field goal GOOD")
    plays = _plays_in(272792711)
    assert plays.filter(kick)["start.team.id"].to_list() == ["2006", "2711"]
    kept = drop_refiled_plays(plays).filter(kick)
    assert kept.select("start.team.id", "drive.id").rows() == [("2006", "27279271102")]
    # later feeds write "51 Yd Field Goal" (401635612)
    words = plays.with_columns(pl.col("text").str.replace("51 yard field goal GOOD", "51 Yd Field Goal"))
    assert drop_refiled_plays(words).filter(pl.col("text").str.contains("51 Yd Field Goal")).height == 1


def test_two_field_goals_of_one_distance_stay_when_the_score_moved():
    """Two 31-yarders at one blank clock are two kicks if the score between them moved."""
    plays = _plays_in(252452117)
    kick = pl.col("text").str.contains("Rick Albreski 31 yard field goal GOOD")
    second = kick & (pl.col("start.yardsToEndzone") == 82)
    moved = plays.with_columns(homeScore=pl.col("homeScore") + pl.when(second).then(3).otherwise(0))
    assert drop_refiled_plays(moved).filter(kick).height == 2


def test_a_touchdown_filed_with_and_without_its_try_is_one_touchdown():
    """333270278 (New Mexico-Fresno State 2013): Burse's 26-yard touchdown, once with the extra point in its words."""
    runs = pl.col("text").str.contains("Isaiah Burse rush for 26 yards for a TOUCHDOWN")
    plays = _plays_in(333270278)
    assert plays.filter(runs)["clock.displayValue"].to_list() == ["10:19", "10:19"]
    assert drop_refiled_plays(plays).filter(runs).height == 1


def test_a_flagged_play_filed_again_with_its_words_corrected_is_one_play():
    """401752679 (Charleston Southern-Vanderbilt 2025): "intercepted by at CSU12", then "by Cook,Knai"."""
    pick = pl.col("text").str.contains("Berlowitz,Blaze pass intercepted by (?:Cook,Knai )?at CSU12")
    plays = _plays_in(401752679)
    assert plays.filter(pick).height == 2
    assert "by Cook,Knai at CSU12" in drop_refiled_plays(plays).filter(pick)["text"].item()


def test_a_correction_filed_after_the_game_takes_the_first_filings_place_and_score():
    """401761667 (South Alabama-Texas State 2025): a pass at 7-42 is filed again after the last play, at 26-49."""
    catch = pl.col("text").str.contains("J.Hollins pass complete short left to #11 A.Eager caught at TXST")
    plays = _plays_in(401761667)
    first, last = plays.with_row_index("n").filter(catch).select("n", "awayScore", "homeScore").rows()
    assert first[1:] == (7, 42) and last == (plays.height - 1, 26, 49)
    kept = drop_refiled_plays(plays).with_row_index("n").filter(catch)
    assert kept.select("n", "awayScore", "homeScore", "start.yardsToEndzone").rows() == [(first[0], 7, 42, 12)]
    # a filing with no score has none to give
    lost = plays.with_columns(
        pl.when(pl.int_range(pl.len()) == first[0]).then(None).otherwise(pl.col(c)).alias(c)
        for c in ("homeScore", "awayScore")
    )
    assert drop_refiled_plays(lost).filter(catch).select("awayScore", "homeScore").row(0) != (0, 0)


def test_a_correction_with_no_clock_takes_the_first_filings():
    """401934107 (2026): an interception at 10:55 of the second quarter is filed again at 0:00."""
    pick = pl.col("text").str.contains("N.Dahle pass intercepted by #6 P.Kim at WSU35")
    plays = _plays_in(401934107)
    assert plays.filter(pick)["clock.displayValue"].to_list() == ["10:55", "0:00"]
    kept = drop_refiled_plays(plays).filter(pick)
    assert kept.select("clock.displayValue", "clock.minutes", "start.yardsToEndzone").rows() == [("10:55", 10, 75)]


@pytest.mark.parametrize("column", ["period.number", "drive.id", "text"])
def test_one_foul_in_two_places_or_alone_is_not_one_play(column):
    """The same words in another quarter or drive, or with the foul alone in one row, stay two rows."""
    pick = pl.col("text").str.contains("Berlowitz,Blaze pass intercepted by (?:Cook,Knai )?at CSU12")
    second = pick & pl.col("text").str.contains("Cook,Knai")
    other = {
        "period.number": pl.lit(2),
        "drive.id": pl.lit("40175267999"),
        "text": pl.col("text").str.extract("(PENALTY .*)"),
    }[column]
    plays = _plays_in(401752679).with_columns(pl.when(second).then(other).otherwise(pl.col(column)).alias(column))
    foul = pl.col("text").str.contains("Pass Interference \\(Tucker,Canii\\) 10 yards from CSU29 to CSU19")
    assert drop_refiled_plays(plays).filter(foul).height == 2


def test_a_lone_repeat_stays_with_the_drive_around_it():
    """401761632 (Texas State-Marshall 2025): Marshall's touchdown drive is 4; one run of it is also under 6."""
    plays = drop_refiled_plays(_plays_in(401761632))
    end = plays.filter(pl.col("text").str.contains("Antwan Roberts run for 5 yds for a TD"))
    assert end.select("drive.id", "drive.result").rows() == [("4017616324", "TD")]
    run = pl.col("text").str.contains("Carlos Del Rio-Wilson run for 2 yds") & (pl.col("start.yardsToEndzone") == 7)
    assert plays.filter(run & (pl.col("period.number") == 1))["drive.id"].to_list() == ["4017616324"]


def test_one_foul_on_two_downs_is_two_plays():
    """401862838 (Temple-Memphis 2026): Pruitt holds at the TEM35 on 1st down and again on 3rd."""
    hold = pl.col("text").str.contains(r"PENALTY TEM Holding \(#54 J.Pruitt\) 10 yards from TEM35 to TEM25")
    plays = _plays_in(401862838)
    assert plays.filter(hold).height == 2
    assert drop_refiled_plays(plays).filter(hold).height == 2


def test_a_drive_id_is_judged_by_its_own_teams_plays():
    """401287938 (Oklahoma-Baylor 2021): Baylor's touchdown drive is 19 and 21; 21 also ends in a field goal.

    Drive 19 holds Oklahoma plays too. They are not its own and must not count against it.
    """
    plays = with_drive_points(_parsed(401287938)).filter(pl.col("scrimmage_play") == True)
    drives = plays.group_by("drive.id", "pos_team").agg(pl.col("drive_pts").max())
    points = {str(t): p for t, p in drives.group_by("pos_team").agg(pl.col("drive_pts").sum()).iter_rows()}
    assert points == {"239": 27.0, "201": 14.0}


def test_the_score_runs_on_across_an_extra_point():
    """252530142 (New Mexico-Missouri 2005): the third quarter's own filing reads 21-21 from its kickoff."""
    run = pl.col("text").str.contains("Brad Smith rush for 31 yards to the NMex0")
    kept = drop_refiled_plays(_plays_in(252530142)).with_row_index("n")
    at = kept.filter(run)["n"].item()
    assert kept[at].select("awayScore", "homeScore").row(0) == (21, 20)
    assert kept[at - 1].select("awayScore", "homeScore").row(0) == (21, 14)


def test_the_score_stops_running_on_at_the_try():
    """332850349 (Eastern Michigan-Army 2013): the try after Baggett's touchdown has no copy; its 18-29 is right."""
    kept = drop_refiled_plays(_plays_in(332850349))
    tries = kept.filter(
        pl.col("text").str.contains("Daniel Grochowski extra point GOOD") & (pl.col("period.number") == 3)
    )
    assert (18, 29) in tries.select("awayScore", "homeScore").rows()


def test_a_copy_behind_by_the_try_is_lag():
    """401760376 (UNLV-Miami (OH) 2025): copies of the drive after 24-38 still read 24-37."""
    third = pl.col("period.number") == 3
    kept = drop_refiled_plays(_plays_in(401760376)).filter(third & pl.col("drive.id").str.ends_with("16"))
    assert kept.filter(pl.col("type.text") == "Rush").select("awayScore", "homeScore").unique().rows() == [(24, 38)]


def test_the_flagged_play_with_a_spot_stays():
    """401856798 (2026): the row with the start spot is the later filing by id, though first in the feed."""
    run = pl.col("text").str.contains(r"J.Raynor rush (?:right|middle) for . yards? gain \(1\) to the BGSU0")
    plays = _plays_in(401856798)
    assert plays.filter(run)["start.yardsToEndzone"].to_list() == [9, 0]
    assert drop_refiled_plays(plays).filter(run)["start.yardsToEndzone"].to_list() == [9]


# game, then each play and the one at its state that ESPN's player lines count too
BOTH_PLAYED = [
    # first down given back by a flag, and the same back again: 1st and goal at the 8, and at the 6
    (262862116, [(262862116138, 262862116143)]),
    (401114336, [(401114336103974201, 401114336103997001)]),
    # the same, in other words: "incomplete to Joe Adams", then "incomplete"
    (282920096, [(282920096192, 282920096198)]),
    # two incompletions side by side: the next snap is two downs on, or a timeout between shows the next down
    (302750166, [(302750166108, 302750166112)]),
    (333320251, [(333320251052, 333320251054)]),
    # a flag before the first one lengthened the distance, and the down moved on all the same
    (401777326, [(401777326286, 401777326289)]),
    # two overtime possessions open alike, at 0-0 on the clock; the score moved between them
    (401013365, [(401013365105000293, 401013365105000283), (401013365105000297, 401013365105000286)]),
    # two runs at 6:55 and 6:20 of the first quarter and of the second, each inside its own drive
    (400548337, [(400548337101934401, 400548337102934401), (400548337101937901, 400548337102937901)]),
]


@pytest.mark.parametrize(("game_id", "pairs"), BOTH_PLAYED, ids=[str(g) for g, _ in BOTH_PLAYED])
def test_two_plays_alike_both_stay(game_id, pairs):
    """Each was dropped for the other; ESPN's player line counts both."""
    ids = drop_refiled_plays(_plays_in(game_id))["id"].cast(pl.Int64).to_list()
    for pair in pairs:
        assert set(pair) <= set(ids)


def test_a_timeout_between_two_possessions_alike_stays():
    """401013365 (Liberty-Massachusetts 2018): Liberty's overtime timeout went with the plays around it."""
    ids = drop_refiled_plays(_plays_in(401013365))["id"].cast(pl.Int64).to_list()
    assert 401013365105000296 in ids


def test_an_overtime_drive_filed_again_with_a_later_score_is_still_dropped():
    """Blank clocks and another score tell two possessions apart only when few of their snaps are alike."""
    plays = _plays_in(401013365)
    snaps = plays.filter((pl.col("period.number") == 5) & pl.col("type.text").str.contains("Rush|Pass|Sack"))
    drive = snaps["drive.id"].value_counts(sort=True)["drive.id"][0]
    filed = plays.filter((pl.col("drive.id") == drive) & (pl.col("period.number") == 5))
    again = filed.with_columns(
        pl.col("id") + 900_000, pl.col("homeScore") + 7, pl.lit("999999999999").alias("drive.id")
    )
    last = plays["id"].index_of(filed["id"][-1]) + 1
    both = pl.concat([plays[:last], again, plays[last:]])
    assert drop_refiled_plays(both).height == drop_refiled_plays(plays).height


@pytest.mark.parametrize(
    "cut",
    [(295, 298, 299), (285, 287), (284, 285, 287, 288), (294, 295, 298, 299, 300)],
    ids=["second-of-four-snaps", "first-of-four-snaps", "first-only-its-two-alike", "second-only-its-two-alike"],
)
def test_two_short_overtime_possessions_both_stay(cut):
    """401013365 files both overtimes as period 5 at 0:00, and Liberty opens both alike; here one is cut short."""
    plays = _plays_in(401013365).filter(~pl.col("id").cast(pl.Int64).is_in([401013365105000000 + i for i in cut]))
    liberty = plays.filter(pl.col("drive.id").is_in(["40101336537", "40101336538"]))
    assert liberty.height >= 9
    assert set(liberty["id"]) <= set(drop_refiled_plays(plays)["id"])


def test_a_short_overtime_drive_filed_again_takes_its_timeout_along():
    """Liberty's last possession of 401013365, cut to two snaps and a timeout and filed again at a later score."""
    other = pl.col("drive.id").is_in(["40101336537"])
    cut = pl.col("id").cast(pl.Int64).is_in([401013365105000000 + i for i in (294, 295, 298, 299, 300)])
    plays = _plays_in(401013365).filter(~other & ~cut)
    filed = plays.filter(pl.col("drive.id") == "40101336538")
    assert filed["type.text"].str.contains("Timeout").sum() == 1 and filed.height == 3
    again = filed.with_columns(pl.col("id") + 900_000, pl.col("homeScore") + 7, pl.lit("40101336599").alias("drive.id"))
    last = plays["id"].index_of(filed["id"][-1]) + 1
    both = pl.concat([plays[:last], again, plays[last:]])
    assert drop_refiled_plays(both).height == drop_refiled_plays(plays).height


def test_a_drive_filed_in_two_quarters_at_stale_clocks_is_one_drive():
    """292552623 (Tennessee-Martin-Missouri State 2009): a 3rd-quarter drive also stands at 0:00 of the 2nd."""
    drive = pl.col("text").str.contains("Eunique Williams for 9 yards to the MoSt 49|for 8 yards to the MoSt 37")
    assert _plays_in(292552623).filter(drive).height == 4
    assert drop_refiled_plays(_plays_in(292552623)).filter(drive).height == 2


def test_overtime_twins_at_one_score_are_copies():
    """333200259 (Maryland-Virginia Tech 2013): drives 31 and 32 share an interference call and a run at 21-21."""
    kept = drop_refiled_plays(_plays_in(333200259))
    for play in ("interference on Alvin Hill", "Trey Edmunds rush up the middle for 2 yards to the Mary 7"):
        assert kept.filter(pl.col("text").str.contains(play)).height == 1


@pytest.mark.parametrize(
    ("game_id", "play"),
    [
        (312812636, "Demetre Baker rush for 25 yards for a TOUCHDOWN."),
        (312742426, "Tim Jefferson rush for 1 yard for a TOUCHDOWN."),
        (332642247, "DaMarcus James rush for 2 yards for a TOUCHDOWN."),
        (332780202, "Taylor McHargue pass complete to Darik Dillard for 25 yards for a TOUCHDOWN."),
    ],
)
def test_an_overtime_touchdown_is_filed_once(game_id, play):
    """Each stood under two drive ids at one score; 332642247 has it at 15:00 and at 0:00."""
    copies = (pl.col("period.number") == 5) & (pl.col("text") == play)
    assert _plays_in(game_id).filter(copies).height > 1
    assert drop_refiled_plays(_plays_in(game_id)).filter(copies).height == 1


def test_two_overtime_touchdowns_both_stay():
    """Other words at one stale score (282642649, Fresno State-Toledo 2008), or one set of words at two scores."""
    touchdown = pl.col("text").str.contains("Tom Brandstater .*for a TOUCHDOWN") & (pl.col("period.number") == 5)
    assert drop_refiled_plays(_plays_in(282642649)).filter(touchdown)["homeScore"].to_list() == [48, 48]
    later = pl.col("homeScore") + pl.when(pl.col("drive.id") == "31281263621").then(7).otherwise(0)
    kept = drop_refiled_plays(_plays_in(312812636).with_columns(later))
    assert kept.filter(pl.col("text") == "Demetre Baker rush for 25 yards for a TOUCHDOWN.").height == 2


@pytest.mark.parametrize(
    ("first", "second", "copies"),
    [
        (("1", 2, "10:28", 2428.0), ("2", 2, "10:14", 2414.0), 1),
        (("1", 2, "10:28", 2428.0), ("1", 2, "9:28", 2368.0), 1),
        (("1", 2, "10:28", 2428.0), ("2", 2, "9:28", 2368.0), 0),
        (("1", 1, "0:00", 2700.0), ("2", 2, "15:00", 2700.0), 0),
    ],
    ids=["14 seconds apart", "one drive", "a minute apart", "two quarters"],
)
def test_a_touchdown_again_needs_the_clock_and_the_quarter(first, second, copies):
    """ESPN can leave the score unchanged: 272582439 has two Brennan 1-yard touchdowns at 7-28, a quarter apart.

    Pat White ran in from 14 yards twice in a minute (253060277); one unchanged score would make them a copy.
    """
    drives, periods, clocks, times = zip(first, second)
    frame = pl.DataFrame(
        {"i": [0, 1], "drive": drives, "period": periods, "clock": clocks, "time": times}
    ).with_columns(
        pl.lit(7).alias("home"),
        pl.lit(28).alias("away"),
        pl.lit("Rushing Touchdown").alias("type"),
        pl.lit("Pat White rush for 14 yards for a TOUCHDOWN.").alias("text"),
        touchdown=True,
        edge=pl.col("clock").is_in(["0:00", "15:00"]),
    )
    assert len(_same_scores(frame)) == copies


def test_a_field_goal_at_another_clock_is_left_alone():
    """332780202: Salazar's overtime field goal at 0:00 also stands at 15:00 under a Rice defender's name.

    Distance and score alone would keep the wrong one.
    """
    kick = (pl.col("text") == "Carl Salazar 36 yard field goal GOOD.") & (pl.col("period.number") == 5)
    assert drop_refiled_plays(_plays_in(332780202)).filter(kick).height == 1


def test_one_play_at_the_turn_of_a_quarter_is_filed_once():
    """332780258 (Ball State-Virginia 2013): one drive has the third-and-11 at 0:00 and again at 15:00."""
    assert "Keith Wenning pass incomplete to Jordan Williams, broken up by Maurice Canady." in [
        text for _, text in _dropped(332780258)
    ]


def test_two_possessions_over_the_same_spots_both_stay():
    """400933894 (Auburn-Arkansas 2017): two drives start 4, 5 and 2 yards from the 25, over four minutes apart."""
    assert not any("Devwah Whaley" in text or "Cole Kelley" in text for _, text in _dropped(400933894))


def test_a_spot_espn_left_at_zero_is_not_a_spot():
    """401012356 (LSU-Texas A&M 2018): two spikes nine seconds apart, the second filed at the 0."""
    kept = drop_refiled_plays(_plays_in(401012356))
    assert kept.filter(pl.col("text") == "TEAM pass incomplete").height == 2


def test_a_timeout_and_a_try_of_another_overtime_stay():
    """262430066 (Toledo-Iowa State 2006): every row reads 15:00; Toledo called time in two of the overtimes."""
    kept = drop_refiled_plays(_plays_in(262430066)).filter(pl.col("period.number") == 5)
    assert kept.filter(pl.col("text").str.starts_with("Timeout TOLEDO")).height == 2
    assert kept.filter(pl.col("text").str.contains("Two-point conversion attempt, Bret Meyer rush GOOD")).height == 1


def test_the_tries_of_two_overtimes_both_stay():
    """262430066: the tries at 23-30 and 30-30 were dropped for those at 37-37 and 37-30, 15:00 like every row."""
    kept = drop_refiled_plays(_plays_in(262430066)).filter(pl.col("period.number") == 5)
    for kicker in ("Bret Culbertson", "Alex Steigerwald"):
        assert kept.filter(pl.col("text") == f"{kicker} extra point GOOD.").height == 2


def test_a_touchdown_before_overtime_is_filed_once():
    """292970030 (Oregon State-USC 2009): one touchdown on 2nd and goal at the 7 and on 1st and goal at the 3."""
    catch = pl.col("text") == "Sean Canfield pass complete to James Rodgers for 7 yards for a TOUCHDOWN."
    assert drop_refiled_plays(_plays_in(292970030)).filter(catch).height == 1


def test_one_play_at_one_clock_of_two_quarters_is_filed_once():
    """252812084 (Akron-Buffalo 2005): Willy's first-down run at 14:36 of the 3rd quarter, and of the 2nd."""
    run = (pl.col("text") == "Drew Willy rush for 1 yard to the Buff 21.") & (pl.col("clock.displayValue") == "14:36")
    assert drop_refiled_plays(_plays_in(252812084)).filter(run)["period.number"].to_list() == [3]


def test_a_pass_fourteen_seconds_off_and_a_row_without_its_passer_are_copies():
    """401287938 (Oklahoma-Baylor 2021): one pass at 0:52 and 0:38, and another whose copy names no passer."""
    gone = _dropped(401287938)
    assert ("0:52", "Spencer Rattler pass complete to Jadon Haselwood for 1 yd to the Okla 26") in gone
    assert ("6:27", "pass incomplete to Drake Stoops") in gone


def test_a_run_filed_on_both_sides_of_its_own_foul_is_one_run():
    """323150249: Timmons's run, his personal foul, and the run again; the next snap is first down."""
    gone = [text for _, text in _dropped(323150249)]
    assert sum(text.startswith("Terrance Timmons rush for 1 yard to the NoTex 23") for text in gone) == 1


def test_a_drive_that_lost_few_plays_keeps_the_rest():
    """401760376: drive 7 loses two copies to drive 8 and keeps the six plays that lead to them."""
    kept = drop_refiled_plays(_plays_in(401760376))
    opening = kept.filter((pl.col("period.number") == 2) & (pl.col("clock.displayValue") == "14:13"))
    assert opening["drive.id"].str.slice(9).to_list() == ["7"] * 6 + ["8"] * 2


def test_a_run_of_twins_is_a_drive_filed_again_even_when_a_play_is_worded_otherwise():
    """401760376: drive 17 repeats UNLV's drive from its own 13, pass to Keyvone Lee for no gain included."""
    assert "Anthony Colandrea pass complete to Keyvone Lee for no gain to the UNLV 18" in [
        text for _, text in _dropped(401760376)
    ]


def test_offsetting_penalties_give_the_down_back_too():
    """262862116's two goal-line plays again, with the flag between them in ESPN's other words."""
    words = pl.col("text").str.replace_all("(?i)penalty", "Offsetting Penalties")
    ids = drop_refiled_plays(_plays_in(262862116).with_columns(words))["id"].cast(pl.Int64).to_list()
    assert {262862116138, 262862116143} <= set(ids)


def test_a_foul_that_moves_nothing_can_be_drawn_twice():
    """ "Offside 0 yards from OPP01 to OPP01" leaves the ball at the 1, so the next snap can draw it again."""
    plays = _plays_in(401752679)
    pick = pl.col("text").str.contains("Berlowitz,Blaze pass intercepted by (?:Cook,Knai )?at CSU12")
    flat = plays.with_columns(pl.col("text").str.replace("10 yards from CSU29 to CSU19", "0 yards from CSU01 to CSU01"))
    assert drop_refiled_plays(plays).filter(pick).height == 1
    assert drop_refiled_plays(flat).filter(pick).height == 2


def test_a_misfiled_quarter_keeps_its_own_period_and_the_running_score():
    """Florida's 24-7 lead opens the third quarter; the filing there carried the final 31-7 throughout."""
    kept = drop_refiled_plays(_plays_in(260020057))
    second = kept.filter((pl.col("period.number") == 2) & (pl.col("text").str.contains("kickoff|punt|rush|pass")))
    assert second["start.adj_TimeSecsRem"].is_sorted(descending=True)
    third = kept.filter(pl.col("period.number") == 3)
    assert third["homeScore"].to_list()[0] == 24
    assert third["homeScore"].is_sorted()
    assert third["homeScore"].to_list()[-1] == 31


def test_the_wording_that_names_the_passer_stays():
    """One of UCF's two filings lost the passer: "pass incomplete to Kobe Hudson"."""
    plays = _plays_in(401636866)
    state = ["period.number", "start.team.id", "start.down", "start.distance", "start.yardsToEndzone"]
    incomplete = pl.col("text").str.contains("pass incomplete")
    unnamed = pl.col("text").str.starts_with("pass incomplete")
    named_twin = plays.filter(incomplete & ~unnamed).select(state).unique()
    assert plays.filter(unnamed).join(named_twin, on=state, how="semi").height >= 8
    assert drop_refiled_plays(plays).filter(unnamed).join(named_twin, on=state, how="semi").height == 0


@pytest.mark.parametrize("game_id", [g for g, *_ in FILED_TWICE])
def test_every_dropped_snap_leaves_its_twin(game_id):
    plays = _plays_in(game_id)
    kept = drop_refiled_plays(plays)
    snaps = plays.filter((pl.col("start.down") > 0) & pl.col("type.text").str.contains("(?i)rush|pass|sack|punt"))
    gone = snaps.join(kept, on="id", how="anti")
    assert gone.height > 0
    team_state = ["start.team.id", "start.down", "start.distance"]
    twins = gone.join(kept, on=team_state, suffix="_kept").filter(
        (
            (pl.col("start.yardsToEndzone") == pl.col("start.yardsToEndzone_kept"))
            | (pl.col("text") == pl.col("text_kept"))
        )
        & ((pl.col("period.number") - pl.col("period.number_kept")).abs() <= 1)
    )
    assert set(gone["id"]) == set(twins["id"])


def _dropped(game_id: int) -> list[tuple[str, str]]:
    """The rows the rule drops, as ``(clock, text)``."""
    plays = _plays_in(game_id)
    gone = plays.join(drop_refiled_plays(plays), on="id", how="anti", maintain_order="left")
    return list(gone.select("clock.displayValue", "text").iter_rows())


def test_the_punt_at_the_enforced_spot_stays():
    """401628416: one punt before and after a penalty on the return; Mississippi State starts at its 12."""
    (copy,) = _dropped(401628416)
    assert copy[0] == "12:56" and copy[1].strip().endswith("returns for 7 yds to the MSST 27")


def test_overtime_rows_twin_at_one_clock():
    """312742426 (Air Force-Navy 2011): overtime reads 15:00 on every row; two exact twins mark the copy."""
    gone = _dropped(312742426)
    assert {clock for clock, _ in gone} == {"15:00"}
    assert sum("Kriss Proctor rush for 1 yard for a TOUCHDOWN" in text for _, text in gone) == 1
    assert sum("Parker Herrington extra point GOOD" in text for _, text in gone) == 1


def test_a_play_filed_on_both_sides_of_a_quarter_break():
    """323150249: a 4th-down run at 0:03 and 15:00, and a touchdown with its try at 14:41 in both quarters."""
    gone = [text for _, text in _dropped(323150249)]
    assert any(text.startswith("Trey Fetner rush for no gain") for text in gone)
    assert any(text.startswith("Jeremy Brown rush for 51 yards") for text in gone)
    assert any(text.startswith("Zach Olen extra point GOOD") for text in gone)


def test_plays_filed_in_two_quarters_go_from_one_of_them():
    """263080052: Florida State's touchdown drive opens the fourth quarter; the third loses all of it."""
    plays = _plays_in(263080052)
    gone = plays.join(drop_refiled_plays(plays), on="id", how="anti")
    assert set(gone["period.number"]) == {3}
    assert gone.filter(pl.col("text").str.contains("extra point")).height == 1


def test_one_play_alike_in_two_quarters_is_chance():
    """401551769 (Ole Miss-Penn State, 2023 season): Allen's first-down run for 1 at 4:00 of two quarters."""
    assert _dropped(401551769) == []


def test_a_nullified_run_is_not_a_copy_of_the_down_played_again():
    """292550142: Geter's run came back for a hold; two other plays and a field goal really are filed twice."""
    gone = [text for _, text in _dropped(292550142)]
    assert len(gone) == 3
    assert "Jerry Phillips 32 yard field goal GOOD." in gone
    assert not any("Willie Geter" in text for text in gone)


def test_a_try_typed_as_its_touchdown_is_not_the_touchdown():
    """322942309: "Andrew Haldeman extra point GOOD." carries the 81-yard touchdown's type and gain."""
    assert not any("extra point" in text or "Josh Schaffer" in text for _, text in _dropped(322942309))


def test_a_kept_row_takes_the_names_only_its_copy_has():
    """401309542: the clocked filing reads "pass complete to  for 9 yds"; the clockless one names both men."""
    plays = _plays_in(401309542)
    kept = drop_refiled_plays(plays)
    nameless = pl.col("text").str.contains("pass complete to  for 9 yds")
    assert plays.filter(nameless).height >= 3
    borland = kept.filter(pl.col("text").str.contains("complete to Trevor Borland for 9 yds"))
    assert borland["clock.displayValue"].to_list() == ["7:34"]


def test_the_clocked_filing_stays():
    """401282184's first half is filed twice, once with every clock at 0:00."""
    half = pl.col("period.number") <= 2
    snaps = pl.col("type.text").str.contains("(?i)rush|pass|sack|punt")
    plays, kept = (
        frame.filter(half & snaps) for frame in (_plays_in(401282184), drop_refiled_plays(_plays_in(401282184)))
    )
    blank = pl.col("clock.displayValue") == "0:00"
    assert plays.filter(blank).height >= 60
    assert kept.filter(blank).height <= 9  # rows the clocked filing words or spots otherwise
    # one touchdown is filed twice with its clock, with and without the try in its text
    assert kept.filter(~blank).height == plays.filter(~blank).height - 1


def test_a_refiled_drive_takes_its_kickoffs_with_it():
    """401636866: no team kicks off twice within 15 seconds once the copies are gone."""

    def doubled(frame: pl.DataFrame) -> int:
        kicks = frame.filter(pl.col("type.text").str.contains("(?i)kickoff")).sort(
            "start.adj_TimeSecsRem", descending=True
        )
        close = (pl.col("start.adj_TimeSecsRem").diff().abs() <= 15) & (
            pl.col("start.team.id") == pl.col("start.team.id").shift(1)
        )
        return kicks.select(close.fill_null(False).sum()).item()

    plays = _plays_in(401636866)
    assert doubled(plays) >= 3
    assert doubled(drop_refiled_plays(plays)) == 0


def test_an_opening_drive_filed_again_under_its_own_id_stays_at_the_start():
    """Navy-Towson 2008: Towson's opening drive is filed again after Navy's second touchdown, still as drive 1.

    Towson had the ball first and Navy received the second-half kickoff, so Navy kicked off.
    """
    plays = drop_refiled_plays(_plays_in(282432426))
    opening = plays.filter(pl.col("drive.id").cast(pl.Utf8) == plays["drive.id"].cast(pl.Utf8).min())
    assert plays["text"][0].startswith("Matt Castor rush for no gain to the Tows 20")
    assert plays.filter(pl.col("text") == plays["text"][0]).height == 1
    assert opening.filter((pl.col("homeScore") > 0) | (pl.col("awayScore") > 0)).height == 0
    assert _parsed(282432426)["firstHalfKickoffTeamId"].cast(pl.Utf8).unique().to_list() == ["2426"]


@pytest.mark.parametrize("game_id", [282502393, 401387250])
def test_a_worse_copy_at_the_start_of_the_game_goes(game_id):
    """282502393 opens on a copy whose plays all end where they began; 401387250 on a stray row at 0:00."""
    plays = _plays_in(game_id)
    assert plays["id"][0] not in drop_refiled_plays(plays)["id"].to_list()


def test_a_frame_without_the_columns_passes_through():
    plays = _plays_in(401636866).drop("end.yardsToEndzone")
    assert drop_refiled_plays(plays).height == plays.height
