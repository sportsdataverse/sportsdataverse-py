"""Drive points scored from the drive's plays, not ESPN's drive.result header (football.drive_points).

Real fixtures, cut 2026-12-15 from the sportsdataverse-data releases (the columns the rule,
``tendencies`` and the usage box read):

* ``fixtures/drive_points/cfb_drives.parquet``: ``espn_cfb_pbp`` ``play_by_play_2025`` (asset
  updated 2026-12-14T10:44Z) games 401757224 and 401754523, and ``play_by_play_2018`` game
  401012295 (Georgia-Tennessee). Drive 40175722411 is ESPN "TD" whose touchdown is an
  interception return; 40175452311 is "END OF HALF" over a made field goal; 4010122952 is "TD"
  on a fumble Georgia recovered in the end zone, which the release flags a defensive score. Game
  401752794 (Rutgers-Ohio, 2025) adds drive 4017527942: Rutgers' rushing TD and Ohio's next
  possession under ONE drive id labeled "TD".
* ``fixtures/drive_points/nfl_drives.parquet``: ``espn_nfl_pbp`` ``play_by_play_2005`` (2026-12-08)
  games 250911025 and 250918010 and ``play_by_play_2022`` (2026-12-04) game 401437865. Drive
  25091801027 is "TD" whose touchdown is B. Kassell's interception return against Baltimore;
  25091102511 ("END OF 1ST HALF") ends in a made field goal; 40143786521 ("END OF GAME") in
  E. McPherson's 31-yarder "GOOD, NULLIFIED by Penalty", which the release still flags ``fg_made``.
* ``fixtures/drive_points/cfb_blocked_fg_td.parquet``: drive 30247200619 of ``play_by_play_2010``,
  Akron's field goal run back 57 yards for a touchdown, typed "Field Goal Good" with Akron as scorer.
* ``fixtures/drive_points/scoreboard_cases.parquet``: six drives of the same releases, each with the row
  before it and the two after it, where the play flags and the scoreboard disagree (see the test).
"""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.football.drive_points import DRIVE_RESULT_POINTS, with_drive_points
from sportsdataverse.football.tendencies import tendencies
from sportsdataverse.football.usage_box import _drive_frame, _standing_scrimmage, fit_third_down_curve

FIX = Path(__file__).parent / "fixtures" / "drive_points"


@pytest.fixture(scope="module")
def cfb() -> pl.DataFrame:
    return pl.read_parquet(FIX / "cfb_drives.parquet")


def _per_drive(plays: pl.DataFrame) -> dict[tuple[str, str], tuple[float, float]]:
    """(drive id, offense) -> (label points, drive points) over the standing scrimmage snaps."""
    d = (
        with_drive_points(plays)
        .filter(
            (pl.col("scrimmage_play") == True)  # noqa: E712
            & (pl.col("penalty_no_play").fill_null(False) == False)  # noqa: E712
            & pl.col("drive.id").is_not_null()
        )
        .group_by("drive.id", "pos_team")
        .agg(
            label=pl.col("drive.result").first().replace_strict(DRIVE_RESULT_POINTS, default=0.0),
            pts=pl.col("drive_pts").first(),
        )
    )
    return {(r[0], r[1]): (r[2], r[3]) for r in d.iter_rows()}


def test_the_plays_decide_where_the_label_misleads(cfb):
    d = _per_drive(cfb)
    owner = {k[0]: k for k in d if k[0] in ("40175722411", "40175452311", "4010122952")}
    # a pick-six under the passer's "TD" label: the offense scored nothing
    assert d[owner["40175722411"]] == (7.0, 0.0)
    # a field goal as the half ran out, labeled with the clock
    assert d[owner["40175452311"]] == (0.0, 3.0)
    # an own fumble recovered for a TD is the offense's, whatever the flags say
    assert d[("4010122952", "Georgia Bulldogs")] == (7.0, 7.0)
    moved = sorted(k[0] for k, (lab, pts) in d.items() if lab != pts and not k[0].startswith("401752794"))
    # and a "TD" header over a drive whose only score is UNLV's field goal
    assert d[("4017572249", "UNLV Rebels")] == (7.0, 3.0)
    assert moved == ["40175452311", "40175722411", "4017572249"]


def test_a_merged_drive_credits_the_touchdown_to_the_team_that_scored(cfb):
    d = _per_drive(cfb)
    assert d[("4017527942", "Rutgers Scarlet Knights")] == (7.0, 7.0)
    assert d[("4017527942", "Ohio Bobcats")] == (7.0, 0.0)


def test_a_drive_with_no_label_scores_from_its_plays(cfb):
    nulled = cfb.with_columns(
        pl.when(pl.col("drive.id") == "40175452311").then(None).otherwise(pl.col("drive.result")).alias("drive.result")
    )
    assert {k: v for k, v in _per_drive(nulled).items() if k[0] == "40175452311"} == {
        k: v for k, v in _per_drive(cfb).items() if k[0] == "40175452311"
    }


def test_the_defense_is_charged_the_same_points(cfb):
    t = tendencies(cfb, league="cfb")
    for team in t["pos_team"]:
        row = t.filter(pl.col("pos_team") == team).row(0, named=True)
        games = cfb.filter((pl.col("pos_team") == team) | (pl.col("def_pos_team") == team))
        opp = sum(pts for (drv, tm), (_, pts) in _per_drive(games).items() if tm != team)
        assert row["def_drive_points"] == opp, team


def test_tendencies_and_the_usage_box_score_drives_the_same_way(cfb):
    d = _per_drive(cfb)
    t = tendencies(cfb, league="cfb")
    for team in t["pos_team"]:
        want = sum(pts for (_, tm), (_, pts) in d.items() if tm == team)
        assert t.filter(pl.col("pos_team") == team)["drive_points"].item() == want, team
    for gid in (401757224, 401754523):
        drv = _drive_frame(_standing_scrimmage(cfb.filter(pl.col("game_id") == gid)))
        for r in drv.iter_rows(named=True):
            assert r["drive_pts"] == d[(r["drive.id"], r["pos_team"])][1]


def test_the_nfl_follows_the_same_rule():
    nfl = pl.read_parquet(FIX / "nfl_drives.parquet")
    d = _per_drive(nfl)
    assert d[("25091801027", "Baltimore Ravens")] == (7.0, 0.0)
    assert d[("25091102511", "St. Louis Rams")] == (0.0, 3.0)
    assert d[("40143786521", "Cincinnati Bengals")] == (0.0, 0.0)  # nullified: see below
    assert sorted(k[0] for k, (lab, pts) in d.items() if lab != pts) == ["25091102511", "25091801027"]
    t = tendencies(nfl, league="nfl")
    ravens = sum(pts for (_, tm), (_, pts) in d.items() if tm == "Baltimore Ravens")
    assert t.filter(pl.col("pos_team") == "Baltimore Ravens")["drive_points"].item() == ravens
    for gid in (250911025, 250918010, 401437865):
        drv = _drive_frame(_standing_scrimmage(nfl.filter(pl.col("game_id") == gid)))
        for r in drv.iter_rows(named=True):
            assert r["drive_pts"] == d[(r["drive.id"], r["pos_team"])][1]


def test_a_nullified_field_goal_scores_nothing():
    drive = pl.read_parquet(FIX / "nfl_drives.parquet").filter(pl.col("drive.id") == "40143786521")
    assert drive.filter(pl.col("fg_made") == True)["penalty_no_play"].to_list() == [True]  # noqa: E712
    assert with_drive_points(drive)["drive_pts"].unique().to_list() == [0.0]
    stood = with_drive_points(drive.with_columns(penalty_no_play=pl.lit(False)))
    assert 3.0 in stood["drive_pts"].to_list()


def test_a_blocked_kick_returned_for_a_touchdown_scores_nothing_for_the_kicking_team():
    drive = pl.read_parquet(FIX / "cfb_blocked_fg_td.parquet")
    kick = drive.filter(pl.col("type.text") == "Field Goal Good")
    assert kick.select("pos_team", "td_play", "offense_score_play", "fg_made").row(0) == (
        "Akron Zips",
        True,
        True,
        True,
    )
    assert with_drive_points(drive)["drive_pts"].unique().to_list() == [0.0]


@pytest.mark.parametrize(
    "drive, team, points",
    [
        # "Fumble Recovery (Own)" touchdown, but the score went to Troy: the defense recovered it
        ("4017616087", "Memphis Tigers", 0.0),
        # Hurts' touchdown run is filed as a fumble recovery without td_play; the score moved 7 to 14
        ("40167166611", "Philadelphia Eagles", 7.0),
        # "53 yd FG MISSED", typed "Field Goal Good" and flagged fg_made
        ("40130983613", "Colorado Buffaloes", 0.0),
        # a real touchdown whose own score is already on the row before the drive
        ("40175292322", "Maryland Terrapins", 7.0),
        ("4005479664", "Nebraska Cornhuskers", 0.0),
        # labeled TD with no scoring row: the touchdown is in the next drive id, which keeps its 7
        ("40175452917", "Pittsburgh Panthers", 0.0),
        ("40175452918", "Pittsburgh Panthers", 7.0),
    ],
)
def test_the_scoreboard_settles_a_wrong_flag(drive, team, points):
    rows = with_drive_points(pl.read_parquet(FIX / "scoreboard_cases.parquet")).filter(
        (pl.col("drive.id") == drive) & (pl.col("pos_team") == team)
    )
    assert rows.height and rows["drive_pts"].unique().to_list() == [points]


@pytest.mark.parametrize(
    "names",
    [
        {"pos_team_id": "start.pos_team.id"},  # the processor's final.json, which the usage box and tendencies read
        {"homeTeamId": "home_id"},  # cfbfastR-cfb-data's team-summaries frame
    ],
)
def test_the_scoreboard_is_read_under_every_producers_column_names(names, caplog):
    release = pl.read_parquet(FIX / "scoreboard_cases.parquet")
    frame = release.with_columns(pl.col(c).cast(pl.Utf8) for c in names).rename(names)
    assert with_drive_points(frame)["drive_pts"].to_list() == with_drive_points(release)["drive_pts"].to_list()
    assert not caplog.records


def test_a_safety_typed_as_a_field_goal_scores_nothing_for_the_team_that_gave_it_up():
    """Falcons-Raiders 2024 (401671697): "Team Safety" typed "Field Goal Good", drive labeled SF, Atlanta +2."""
    rows = with_drive_points(pl.read_parquet(FIX / "nfl_safety_typed_fg.parquet"))
    drive = rows.filter((pl.col("drive.id") == "4016716977") & (pl.col("pos_team") == "Las Vegas Raiders"))
    assert drive["fg_made"].any() and drive["drive_pts"].unique().to_list() == [0.0]


@pytest.mark.parametrize(
    ("drive_id", "points"),
    [
        # the kick counted
        ("40163410626", 3.0),  # labeled FG; the feed lists it after the opponent's next drive
        ("40128793026", 3.0),  # labeled FG; the board beside it moves 2 for the offense and more for the opponent
        ("31259264912", 3.0),  # labeled PUNT (two drives under one id); the opponent's 20 dips to 13 and returns
        ("4013099124", 3.0),  # labeled END OF HALF; both scores rose, the offense's by this kick
        # the team's score never rose by it
        ("25260244011", 0.0),  # labeled FG MISSED; the opponent's score blips from 7 to 13 and back
        ("29276263806", 0.0),  # labeled TURNOVER ON DOWNS; a second copy of the kick on drive 29276263804
        ("32308211704", 0.0),  # labeled PUNT; the opponent's own 37-yarder, filed on this drive
    ],
)
def test_a_flagged_kick_counts_unless_the_board_and_the_label_both_deny_it(drive_id, points):
    """Each kick is typed "Field Goal Good" and flagged ``fg_made``; the final score settles which ones counted."""
    rows = with_drive_points(pl.read_parquet(FIX / "fg_rule_cases.parquet"))
    kick = rows.filter((pl.col("drive.id") == drive_id) & (pl.col("fg_made") == True))  # noqa: E712
    assert kick.height and kick["drive_pts"].unique().to_list() == [points]


def test_a_drive_whose_made_kick_is_filed_beside_it_is_not_credited_twice():
    """Alabama 2021 overtime (401282146): the kick sits under drive 4012821460, so its "FG" drive adds nothing."""
    rows = with_drive_points(pl.read_parquet(FIX / "fg_rule_cases.parquet"))
    points = {d: rows.filter(pl.col("drive.id") == d)["drive_pts"].max() for d in ("40128214632", "4012821460")}
    assert points == {"40128214632": 0.0, "4012821460": 3.0}


@pytest.mark.parametrize("label", [None, "", "Not provided"])
def test_a_kick_without_a_label_is_not_denied_by_the_board_alone(label):
    rows = pl.read_parquet(FIX / "fg_rule_cases.parquet").filter(pl.col("drive.id") != "25260244011")
    rows = with_drive_points(rows.with_columns(pl.lit(label, dtype=pl.Utf8).alias("drive.result")))
    late = rows.filter((pl.col("drive.id") == "40128793026") & (pl.col("fg_made") == True))  # noqa: E712
    assert late["drive_pts"].unique().to_list() == [3.0]


@pytest.mark.parametrize("cut", ["scrimmage_play", "snaps"])
def test_a_frame_cut_to_snaps_warns_and_a_whole_game_does_not(recwarn, cut):
    plays = pl.read_parquet(FIX / "fg_rule_cases.parquet")
    with_drive_points(plays)
    with_drive_points(plays.with_columns(sp=pl.lit(None, dtype=pl.Boolean)))
    assert not recwarn.list
    keep = pl.col("scrimmage_play") == True if cut == "scrimmage_play" else pl.col("sp") == False  # noqa: E712
    with pytest.warns(UserWarning, match="no special-teams rows") as caught:  # shown without any logging setup
        with_drive_points(plays.filter(keep))
    assert caught[0].filename == __file__  # it points at the caller's line


@pytest.mark.parametrize("periods", [[5, 6], [1]])
def test_overtime_or_a_first_quarter_without_a_kick_does_not_warn(cfb, recwarn, periods):
    snaps = cfb.filter(pl.col("scrimmage_play") == True).with_row_index("i")  # noqa: E712
    with_drive_points(snaps.with_columns(period=pl.lit(periods).list.get(pl.col("i") % len(periods))))
    assert not recwarn.list


def test_the_third_down_fit_takes_a_scrimmage_only_frame_without_a_warning(cfb, recwarn):
    fit_third_down_curve(cfb.filter(pl.col("scrimmage_play") == True))  # noqa: E712
    assert not recwarn.list


def test_a_scrimmage_only_frame_without_the_special_teams_flag_warns(cfb):
    with pytest.warns(UserWarning, match="no special-teams rows"):
        with_drive_points(cfb.drop("sp", strict=False).filter(pl.col("scrimmage_play") == True))  # noqa: E712


def test_a_frame_without_a_scoreboard_says_so(caplog):
    blind = pl.read_parquet(FIX / "scoreboard_cases.parquet").drop("end.homeScore")
    pts = with_drive_points(blind).filter(pl.col("drive.id") == "4017616087")["drive_pts"]
    assert pts.unique().to_list() == [7.0]  # the wrong flag stands
    assert "play flags are not checked" in caplog.text


def test_a_frame_without_a_touchdown_column_scores_the_label():
    drive = pl.read_parquet(FIX / "cfb_drives.parquet").filter(pl.col("drive.id") == "4010122952")
    assert with_drive_points(drive.drop("td_play", "touchdown"))["drive_pts"].unique().to_list() == [7.0]


def test_a_frame_without_the_flags_scores_the_label():
    plays = pl.DataFrame(
        {
            "game_id": [1, 1],
            "drive.id": ["11", "12"],
            "pos_team": ["A", "B"],
            "drive.result": ["RUSHING TD", "END OF HALF"],
        }
    )
    assert with_drive_points(plays)["drive_pts"].to_list() == [7.0, 0.0]
