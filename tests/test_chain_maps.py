"""Chain maps over real released games, one from an early season and one from a late season per league.

Provenance and the finals behind the literals here: tests/fixtures/chain_maps/README.md.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.analytics import chain_maps as cm
from sportsdataverse.analytics.chain_adjust import _other_games, chain_adjusted_splits
from sportsdataverse.mlb.mlb_run_expectancy import mlb_base_out_transitions, mlb_markov_run_expectancy

FIX = Path(__file__).parent / "fixtures" / "chain_maps"
LABELS = {"season": "s", "provider": "p", "producer": "q"}


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{name}.parquet")


LEAGUES = {
    "nba": lambda: cm.nba_chain_steps(_read("nba_pbp"), _read("nba_poss")),
    "wnba": lambda: cm.nba_chain_steps(_read("wnba_pbp"), _read("wnba_poss")),
    "mbb": lambda: cm.ncaa_basketball_chain_steps(_read("mbb_pbp"), "mbb"),
    "wbb": lambda: cm.ncaa_basketball_chain_steps(_read("wbb_pbp"), "wbb"),
    "nfl": lambda: cm.football_chain_steps(_read("nfl_pbp"), "nfl"),
    "cfb": lambda: cm.football_chain_steps(_read("cfb_pbp"), "cfb"),
    "nhl": lambda: cm.nhl_chain_steps(_read("nhl_pbp")),
    "mlb": lambda: cm.mlb_inning_chain_steps(_read("mlb_pbp")),
}
#: game -> (units on the chain, both teams' final scores added together)
FINALS = {
    "nba": {"0029600001": (191, 205), "0022500001": (222, 249)},
    "wnba": {"1029700001": (162, 124), "1022600001": (174, 181)},
    "mbb": {"1733866": (119, 113), "6388769": (133, 164)},
    "wbb": {"805021": (191, 142), "6387146": (138, 133)},
    "nfl": {"230904028": (19, 29), "401772510": (16, 44)},
    "cfb": {"282410024": (26, 64), "401752665": (20, 48)},
    "nhl": {"2011020001": (48, 3), "2025020001": (70, 5)},
    "mlb": {"208913": (17, 15), "822678": (17, 8)},
}


@pytest.fixture(scope="module")
def steps() -> dict[str, pl.DataFrame]:
    return {k: f() for k, f in LEAGUES.items()}


@pytest.mark.parametrize("league", LEAGUES)
def test_every_game_rebuilds_its_final_score(steps, league):
    finals = pl.DataFrame({"game_id": list(FINALS[league]), "final_points": [p for _, p in FINALS[league].values()]})
    out = cm.chain_game_check(steps[league], finals)
    assert {r["game_id"]: r["units"] for r in out.to_dicts()} == {g: u for g, (u, _) in FINALS[league].items()}
    assert out["gap"].to_list() == [0.0, 0.0]


@pytest.mark.parametrize("league", LEAGUES)
def test_table_is_a_closed_chain(steps, league):
    s = steps[league]
    out = cm.chain_transitions(s, league=league, **LABELS)
    assert out.schema == pl.Schema(cm.TRANSITION_SCHEMA)
    assert out.group_by("node").agg(pl.col("share").sum())["share"].to_list() == pytest.approx(
        [1.0] * out["node"].n_unique()
    )
    starts = cm.chain_starts(s)
    units = s["unit"].drop_nulls().n_unique()
    assert starts["n"].sum() == starts["units"][0] == units
    assert out.filter(pl.col("next_node").str.starts_with(cm.END))["n"].sum() == units
    # flow in (starts plus arrivals) equals visits at every node
    came = pl.concat([starts.select("node", "n"), out.select(pl.col("next_node").alias("node"), "n")])
    flow = came.group_by("node").agg(pl.col("n").sum()).join(out.select("node", "node_visits").unique(), on="node")
    assert flow["n"].to_list() == flow["node_visits"].to_list()
    # the solved values, weighted by where units start, give back the observed points per unit
    worth = starts.join(out.select("node", "value_chain").unique(), on="node")
    assert (worth["share"] * worth["value_chain"]).sum() == pytest.approx(starts["points_per_unit"][0])


@pytest.mark.parametrize("league", LEAGUES)
def test_splits_partition_the_units(steps, league):
    s = steps[league]
    for by in [c for c in s.columns if c not in cm.STEP_SCHEMA]:
        starts = cm.chain_starts(s, by)
        assert starts["n"].sum() == s["unit"].drop_nulls().n_unique(), by
        out = cm.chain_transitions(s, by=by, league=league, **LABELS)
        assert out["n"].sum() == s["unit"].is_not_null().sum(), by
        assert out["value_chain"].null_count() == (out.height if by == "distance_at_snap" else 0), by


def test_basketball_steps_match_the_raw_rows(steps):
    p, q = _read("nba_pbp"), _read("nba_poss")
    s = steps["nba"]
    shots = p.filter(pl.col("event_type").is_in(["made_shot", "missed_shot"]))
    assert s.filter(pl.col("node") == "Three").height == shots.filter(pl.col("shot_value") == 3).height
    assert s.filter(pl.col("node").is_in(["Three", "Rim shot", "Midrange"])).height == shots.height
    assert s["unit"].drop_nulls().n_unique() == q["count_as_possession"].sum()
    # four of these are shot-clock turnovers, which carry team_id 0
    turnovers = p.filter(pl.col("event_type") == "turnover")
    assert turnovers.filter(pl.col("team_id") == 0).height == 4
    assert (
        s.filter(pl.col("edge").str.starts_with("turnover") & pl.col("unit").is_not_null()).height == turnovers.height
    )


def test_team_rebounds_and_turnovers_stay_with_the_offense(steps):
    """The points of each side, not only their sum: nothing is credited to the team without the ball."""
    s, q = steps["nba"], _read("nba_poss").filter(pl.col("count_as_possession"))
    assert s.filter(pl.col("unit").is_null())["points"].sum() == 0
    # possessions come back in order, so unit k is the k-th counted possession
    q = q.sort("game_id", "possession_number").with_row_index("unit")
    got = s.group_by("unit").agg(pl.col("points").sum()).join(q.with_columns(pl.col("unit").cast(pl.Int64)), on="unit")
    shots = _read("nba_pbp").filter(pl.col("event_type") == "made_shot")
    shots = shots.group_by("game_id", pl.col("team_id").alias("offense_team_id")).agg(pl.col("shot_value").sum())
    free = _read("nba_pbp").filter(
        (pl.col("event_type") == "free_throw") & (pl.col("description").str.starts_with("MISS") == False)
    )
    free = free.group_by("game_id", pl.col("team_id").alias("offense_team_id")).agg(ft=pl.len())
    side = got.group_by("game_id", "offense_team_id").agg(pl.col("points").sum())
    want = side.join(shots, on=["game_id", "offense_team_id"]).join(free, on=["game_id", "offense_team_id"])
    assert want.height == 4 and (want["points"] == want["shot_value"] + want["ft"]).all()


def test_free_throws_without_numbers_are_grouped_into_trips(steps):
    """The 2011-12 file numbers no free throws, and logs offensive rebounds just before their miss."""
    raw = _read("mbb_pbp").filter((pl.col("contest_id") == "1733866") & (pl.col("event_type") == "Free Throw"))
    assert raw["ft_number"].null_count() == raw.height == 22
    s = steps["mbb"].filter(pl.col("game_id") == "1733866")
    line = dict(s.filter(pl.col("node").str.contains("free throw|One-and")).group_by("node").len().rows())
    trips = raw.group_by("poss_num", "event_team", "game_seconds").len()["len"]
    assert (trips == 2).sum() == 9 and trips.max() == 2
    # nine trips of two; three and-ones or lone makes; a lone miss is the front end of a one-and-one, unless it is an and-one
    assert line.get("Two free throws left") == 9
    assert line.get("Last free throw", 0) + line.get("One-and-one", 0) == trips.len()
    assert s.filter(pl.col("edge") == "offense keeps it, no rebound logged").height == 0


def test_women_shot_one_and_ones_only_while_they_played_halves():
    """The same missed front ends, once on a clock of halves and once on a clock of quarters."""
    halves = _read("mbb_pbp")
    minutes = pl.col("clock").str.split(":")
    short = pl.concat_str(minutes.list.get(0).cast(pl.Int64) // 2, minutes.list.get(1), separator=":")
    quarters = halves.with_columns(clock=short, is_one_and_one=pl.lit(None, dtype=pl.Boolean))
    halves = halves.with_columns(is_one_and_one=pl.lit(None, dtype=pl.Boolean))
    count = {
        (league, name): cm.ncaa_basketball_chain_steps(raw, league).filter(pl.col("node") == "One-and-one").height
        for league in ("mbb", "wbb")
        for name, raw in (("halves", halves), ("quarters", quarters))
    }
    assert count["wbb", "halves"] == count["mbb", "halves"] > 0
    assert count["wbb", "quarters"] == 0


def test_late_and_close_knows_halves_from_quarters(steps):
    late = pl.col("late_and_close") == "Last 5 minutes, within 5"
    # the clock, not the league argument, says how the game is divided
    men, same = (cm.ncaa_basketball_chain_steps(_read("mbb_pbp"), k) for k in ("mbb", "wbb"))
    first = pl.col("step") == 0
    assert men.filter(first & late).height == same.filter(first & late).height == 24
    # one impossible clock does not turn quarters into halves
    first_row = pl.int_range(pl.len()).over("game_id") == 0
    clock = pl.when(first_row).then(3299).otherwise("seconds_remaining")
    odd = _read("nba_pbp").with_columns(clock.cast(pl.Float64).alias("seconds_remaining"))
    assert cm.nba_chain_steps(odd, _read("nba_poss")).filter(first & late).height == 54
    # a game of quarters is only late in the fourth
    p = _read("nba_pbp").with_columns(pl.col("game_id").cast(pl.String))
    assert p["seconds_remaining"].max() <= 720 and p["period"].max() >= 4
    assert steps["nba"].filter(first & late).height == 54


def test_flagrant_free_throws_leave_the_ball_with_the_offense():
    raw = _read("nba_pbp")
    trip = raw.filter(
        (pl.col("event_type") == "free_throw")
        & (pl.col("ft_trip_kind").is_in(["technical", "flagrant", "and_one"]) == False)
    ).row(0, named=True)
    here = (pl.col("game_id") == trip["game_id"]) & (pl.col("possession_number") == trip["possession_number"])
    kind = pl.when(here & (pl.col("event_type") == "free_throw")).then(pl.lit("flagrant")).otherwise("ft_trip_kind")
    edge = pl.col("edge") == "technical or flagrant free throws"
    before = cm.nba_chain_steps(raw, _read("nba_poss"))
    after = cm.nba_chain_steps(raw.with_columns(kind.alias("ft_trip_kind")), _read("nba_poss"))
    assert after.filter(edge).height == before.filter(edge).height + 1
    assert after["points"].sum() == before["points"].sum()


def test_football_survives_gaps_in_the_feed(steps):
    raw, want = _read("cfb_pbp"), steps["cfb"]
    # early college files have no two-point column
    assert cm.football_chain_steps(raw.drop("two_point_conv_result"), "cfb").equals(want)
    # one scoreless snap with no distance, spot or type leaves the chain; every drive and every point stays
    calm = raw.filter((pl.col("type.text") == "Rush") & (pl.col("pos_score_pts") == 0))[5]
    here = (pl.col("game_id") == calm["game_id"][0]) & (pl.col("game_play_number") == calm["game_play_number"][0])
    for col in ("start.distance", "start.yardsToEndzone", "type.text"):
        holed = raw.with_columns(pl.when(here).then(None).otherwise(col).alias(col))
        got = cm.football_chain_steps(holed, "cfb")
        assert got.height == want.height - 1, col
        assert got["unit"].n_unique() == want["unit"].n_unique(), col
        assert got["points"].sum() == want["points"].sum(), col


def test_a_play_logged_out_of_order_does_not_cut_a_drive_in_two(steps):
    raw, n = _read("nfl_pbp"), pl.col("game_play_number")
    # play 12 of the second drive is logged after the third drive has begun
    here = (pl.col("game_id").cast(pl.String) == "401772510") & (n == 18)
    late = raw.with_columns(game_play_number=pl.when(here).then(23.5).otherwise(n))
    assert late.sort("game_id", "game_play_number")["drive.id"].rle().len() > raw["drive.id"].rle().len()
    got, want = cm.football_chain_steps(late, "nfl"), steps["nfl"]
    assert got["unit"].n_unique() == want["unit"].n_unique()
    ends = pl.col("next_node").str.starts_with(cm.END)
    assert got.filter(ends)["next_node"].to_list() == want.filter(ends)["next_node"].to_list()


def _play(kind="Rush", points=0, result="TD", **more):
    return (
        {"type.text": kind, "pos_score_pts": points, "drive.result": result, "int": False}
        | {
            "start.distance": 10,
            "start.yardsToEndzone": 60,
        }
        | more
    )


def test_the_play_that_ended_a_drive_comes_last():
    run, score, kick = _play(), _play("Rushing Touchdown", 7), _play("Punt", result="PUNT")
    assert cm._close_drive([run, score, run]) == ([run, run, score], 0.0)  # a run logged late
    assert cm._close_drive([run, score, _play("Penalty", -2)]) == ([run, score], 2.0)  # a penalty on the try
    early = _play(result="PUNT")
    assert cm._close_drive([early, kick, kick]) == ([early, kick], 0.0)  # one punt logged twice
    muffed = [_play("Punt"), run, score]
    assert cm._close_drive(muffed) == (muffed, 0.0)  # the offense got a muffed punt back and scored
    unnamed = [kick | {"drive.result": None}, run]
    assert cm._close_drive(unnamed) == (unnamed, 0.0)
    good, blank = _play("Field Goal Good", 3, "FG"), _play("Field Goal Good", 0, "FG")
    first = _play(result="FG")
    assert cm._close_drive([first, good, blank]) == ([first, good], 0.0)  # the copy with the points is kept
    assert cm._close_drive([first, good, good]) == ([first, good], 3.0)
    miss = _play("Field Goal Missed", 0, "MISSED FG")
    assert cm._close_drive([miss, run, good]) == ([miss, run, good], 0.0)  # the last one ends it
    assert cm._close_drive([miss, run]) == ([run, miss], 0.0)
    other = _play("Field Goal Good", 3, "PUNT")
    assert cm._close_drive([other, run]) == ([run, other], 0.0)  # a made field goal ends it whatever the result says
    safety = _play("Safety", -2, "SF")
    assert cm._close_drive([safety, _play("Penalty")]) == ([safety], 0.0)
    fake = _play("Pass Incompletion", **{"start.yardsToEndzone": 3})
    assert cm._close_drive([run, score, fake]) == ([run, score], 0.0)  # a try logged as 1st and 10 from the 3
    # the NFL through 2003 or so logs a two-point try as its own row
    six = _play("Passing Touchdown", 6)
    (good,), off = cm._close_drive([six, _play("Two Point Pass", 2)])
    (bad,), _ = cm._close_drive([six, _play("Two Point Rush")])
    assert (good["pos_score_pts"], off, bad["pos_score_pts"], bad["two_point_conv_result"]) == (8, 0.0, 6, "failure")
    (again,), off = cm._close_drive([six, _play("Passing Touchdown", 1)])
    assert (again["pos_score_pts"], off) == (7, 0.0)
    assert cm._close_drive([six, _play("Two Point Pass", -2)]) == ([six], 2.0)  # returned by the defense


def test_points_logged_after_the_drive_ended_are_off_the_chain(steps):
    raw = _read("nfl_pbp")
    kick = raw.filter((pl.col("type.text") == "Field Goal Good") & (pl.col("pos_score_pts") == 3)).head(1)
    got = cm.football_chain_steps(pl.concat([raw, kick]), "nfl")
    assert got.filter(pl.col("edge") == "after the drive ended")["points"].to_list() == [3]
    assert got["points"].sum() == steps["nfl"]["points"].sum() + 3
    assert got.filter(pl.col("unit").is_not_null())["points"].sum() == (
        steps["nfl"].filter(pl.col("unit").is_not_null())["points"].sum()
    )


@pytest.mark.parametrize("league", ["nfl", "cfb"])
def test_no_drive_runs_past_a_score(steps, league):
    scored = (pl.col("node") == "Try after touchdown") | (
        (pl.col("node") == "Field goal try") & (pl.col("edge") == "good")
    )
    out = steps[league].filter(scored)
    assert out.height > 0 and out["next_node"].str.starts_with(cm.END).all()


def test_college_overtime_is_off_the_chain(steps):
    raw, want = _read("cfb_pbp").with_columns(pl.col("game_id").cast(pl.String)), steps["cfb"]
    scored = raw.filter(pl.col("pos_score_pts") >= 6).row(-1, named=True)
    here = (pl.col("game_id") == scored["game_id"]) & (pl.col("drive.id") == scored["drive.id"])
    period = pl.when(here).then(5).otherwise("period.number").cast(raw.schema["period.number"])
    got = cm.football_chain_steps(raw.with_columns(period.alias("period.number")), "cfb")
    assert got["unit"].drop_nulls().n_unique() == want["unit"].drop_nulls().n_unique() - 1
    assert got.filter(pl.col("edge") == "overtime")["points"].sum() == scored["pos_score_pts"]
    assert got["points"].sum() == want["points"].sum()


def test_teammate_blocks_match_the_official_shooting_team():
    pbp = _read("nhl_pbp")
    mask = (pl.col("event_type") == "BLOCKED_SHOT") & (pl.col("reason") == "teammate-blocked")
    blocks = pbp.filter(mask)
    official = pl.read_csv(FIX / "nhl_teammate_blocks.csv")
    assert official.height == blocks.height == 6
    assert blocks["game_id"].cast(pl.String).unique().to_list() == ["2025020001"]
    assert blocks["x_fixed"].abs().to_list() == official["x"].abs().to_list()
    assert official["shooter_team"].equals(official["blocker_team"])
    assert official["shooter_team"].equals(official["owner"])
    owners = ["home" if team == 13 else "away" for team in official["owner"]]
    assert blocks["event_team_type"].to_list() == owners
    # Release files published before 2026-12-24 differ in these six owner labels only.
    labels = pbp["event_team_type"].to_list()
    for index, owner in zip(pbp.with_row_index().filter(mask)["index"], owners, strict=True):
        labels[index] = "away" if owner == "home" else "home"
    legacy = pbp.with_columns(pl.Series("event_team_type", labels))
    expected = cm.nhl_chain_steps(pbp)
    assert cm.nhl_chain_steps(pbp, teammate_blocks="shooter").equals(expected)
    assert cm.nhl_chain_steps(legacy, teammate_blocks="legacy").equals(expected)
    assert not cm.nhl_chain_steps(legacy).equals(expected)
    with pytest.raises(ValueError, match="teammate_blocks"):
        cm.nhl_chain_steps(pbp, teammate_blocks="unknown")


def test_hockey_rows_logged_to_the_other_team():
    rows = [
        ("FACEOFF", "home", None),
        ("BLOCKED_SHOT", "away", "blocked"),  # logged to the blocker
        ("BLOCKED_SHOT", "home", "teammate-blocked"),  # the blocker is a teammate, so ours either way
        ("GIVEAWAY", "home", None),  # logged to the team that lost the puck
        ("HIT", "home", None),  # logged to the hitter
        ("SHOT", "away", None),
        ("STOP", None, "icing"),
    ]
    game = pl.DataFrame(rows, schema=["event_type", "event_team_type", "reason"], orient="row").with_columns(
        game_id=1, period_type=pl.lit("REGULAR"), x_fixed=69.0, home_skaters=5, away_skaters=5
    )
    assert cm.nhl_chain_steps(game)["next_node"].to_list() == [
        "Our shot missed or blocked",
        "Our shot missed or blocked",
        "They win the puck",
        "They take a hit",
        "Their shot on goal",
        "END:Icing",
    ]


def test_a_dead_ball_rebound_goes_to_the_team_that_got_it():
    miss = ("shot", "Three", 0, 3, False)
    for ours, edge, end in (
        (True, "offensive rebound", "Clock runs out"),
        (False, "defensive rebound", "Defensive rebound"),
    ):
        steps, ending = cm._basketball_unit([miss, ("dead", ours)])
        assert ("Miss, ball loose", edge, 0, 0) in steps and ending == end


def _shot(num, of=2, made=1, kind="ft", team=1, secs=60):
    return {"kind": kind, "num": num, "of": of, "made": made, "team": team, "secs": secs}


def test_rows_in_one_possession_are_put_in_order():
    one, two = _shot(1), _shot(2)
    assert cm._in_order([two, one]) == [one, two]  # a shuffled trip
    assert cm._in_order([one, two, one, two]) == [one, two, one, two]  # two trips at one clock reading
    assert cm._in_order([one, _shot(1, kind="dead"), two]) == [one, two]  # a dead-ball rebound inside a trip
    miss, last = _shot(1, 1, 0, "shot"), _shot(2, made=0)
    ours, theirs = _shot(1, 1, 0, "oreb"), _shot(1, 1, 0, "dreb", team=2)
    assert cm._in_order([ours, miss]) == [miss, ours]
    assert cm._in_order([theirs, last]) == [last, theirs]
    front = _shot(1, made=0)
    assert cm._in_order([front, theirs, last]) == [front, last, theirs]  # nothing is loose until the last shot
    assert cm._in_order([miss, ours, miss]) == [miss, ours, miss]  # the first miss already has its rebound
    later = miss | {"secs": 50}
    assert cm._in_order([ours, later]) == [ours, later]


def test_a_stray_first_row_does_not_name_the_drives_offense(steps):
    raw = _read("nfl_pbp").with_columns(pl.col("game_id").cast(pl.String))
    game = raw.filter(pl.col("game_id") == "401772510")
    # the second drive opens with a kickoff (10); give its first snap (11) to the team that is on defense
    snap = game.filter(pl.col("game_play_number") == 11)["start.pos_team.id"][0]
    other = game.filter(pl.col("start.pos_team.id") != snap)["start.pos_team.id"][0]
    here = (pl.col("game_id") == "401772510") & (pl.col("game_play_number") == 11)
    team = pl.when(here).then(pl.lit(other)).otherwise("start.pos_team.id")
    got = cm.football_chain_steps(raw.with_columns(team.alias("start.pos_team.id")), "nfl")
    want = steps["nfl"]
    assert got["unit"].drop_nulls().n_unique() == want["unit"].drop_nulls().n_unique()
    assert got["unit"].is_not_null().sum() == want["unit"].is_not_null().sum() - 1  # only that snap leaves the drive
    assert got["points"].sum() == want["points"].sum()


def test_football_nodes_and_endings(steps):
    raw, s = _read("nfl_pbp"), steps["nfl"]
    ends = dict(s.filter(pl.col("next_node").str.starts_with(cm.END)).group_by("next_node").len().rows())
    assert ends["END:Punt"] == raw.filter(pl.col("type.text").str.contains("Punt")).height
    assert ends["END:Field goal"] == raw.filter(pl.col("type.text") == "Field Goal Good").height
    fine = cm.football_chain_steps(raw, "nfl", nodes="distance_zone")
    coarse = cm.football_chain_steps(raw, "nfl", nodes="distance")
    assert fine.height == coarse.height == s.height
    assert "1st and long, own end" in fine["node"].to_list() and "1st and long" in coarse["node"].to_list()


def test_football_nodes_by_yards_to_the_end_zone(steps):
    raw = _read("nfl_pbp")
    bands = cm.football_chain_steps(raw, "nfl", nodes="yards_to_endzone")
    both = cm.football_chain_steps(raw, "nfl", nodes="distance_yards_to_endzone")
    same = ["game_id", "unit", "step", "edge", "points", "points_against"]
    assert bands.select(same).equals(steps["nfl"].select(same)) and both.select(same).equals(bands.select(same))
    snaps = bands.filter(pl.col("node").str.contains(" down, "))
    yards = snaps["node"].str.extract(r"(\d+) to \d+ yards out", 1).cast(pl.Int64)
    zones = steps["nfl"].filter(pl.col("node").str.contains(" down, "))["node"]
    # the ten-yard bands sit inside the three zones, so nothing moved
    want = ["red zone" if y <= 20 else "midfield" if y <= 60 else "own end" for y in yards]
    assert [z.split(", ")[1] for z in zones] == want and len(want) > 200
    row = {"start.down": 1}
    names = [cm._football_node(row | {"start.yardsToEndzone": y}, "long", "yards_to_endzone") for y in (1, 10, 11, 99)]
    where = ["1 to 10", "1 to 10", "11 to 20", "91 to 99"]
    assert names == [f"1st down, {w} yards out" for w in where]
    assert "1st and long, 71 to 80 yards out" in both["node"].to_list()


@pytest.fixture(scope="module")
def division() -> pl.DataFrame:
    return cm.football_chain_steps(_read("nfl_division_pbp"), "nfl", teams=True)


def test_football_steps_name_both_teams_only_when_asked(division):
    plain = cm.football_chain_steps(_read("nfl_division_pbp"), "nfl")
    assert plain.columns == [*cm.STEP_SCHEMA, *cm._FB_SPLITS]
    assert division.drop("offense", "defense").equals(plain)
    on = division.filter(pl.col("unit").is_not_null())
    assert on.select("offense", "defense").null_count().row(0) == (0, 0)
    assert on.filter(pl.col("offense") == pl.col("defense")).height == 0
    assert set(on["offense"]) == set(on["defense"]) == {7, 12, 13, 24}


@pytest.mark.parametrize("by", ["score_state", "where_started", "how_started"])
def test_adjusted_splits_rate_teams_on_their_other_games(division, by):
    got = chain_adjusted_splits(division, by)
    raw = cm.chain_starts(division, by).select("split_value", "units", "points_per_unit").unique().sort("split_value")
    assert got.select("split_value", "units").equals(raw.select("split_value", "units"))
    assert got["points_per_unit"].to_list() == pytest.approx(raw["points_per_unit"].to_list())
    # the same thing the long way: refit without each game, then take the two ratings off its drives
    u = cm._on_chain(division).filter(pl.col("step") == 0)
    teams, values = sorted(u["offense"].unique()), sorted(u[by].unique())
    x = np.array([[r[by] == v for v in values] + [r[c] == t for c in ("offense", "defense") for t in teams]
                  for r in u.iter_rows(named=True)], dtype=float)  # fmt: skip
    y, game, rest = u["tail"].to_numpy(), u["game_id"].to_numpy(), np.empty(u.height)
    for g in set(game):
        fit = np.linalg.lstsq(x[game != g], y[game != g], rcond=None)[0]
        off, dfn = fit[len(values) :].reshape(2, 4)
        rating = np.concatenate([0 * fit[: len(values)], off - off.mean(), dfn - dfn.mean()])
        rest[game == g] = y[game == g] - x[game == g] @ rating
    want = [rest[u[by].to_numpy() == v].mean() - rest.mean() + y.mean() for v in values]
    assert got["adjusted_points_per_unit"].to_list() == pytest.approx(want, abs=1e-5)
    weighted = (got["units"] * got["adjusted_points_per_unit"]).sum() / got["units"].sum()
    assert weighted == pytest.approx(y.mean())


def test_a_game_never_rates_its_own_teams(division):
    # 100 points on every drive of one game change what other games are adjusted by, never what that game is
    u = cm._on_chain(division).filter(pl.col("step") == 0)
    code = u.select(pl.col("score_state", "game_id", "offense", "defense").rank("dense").cast(pl.Int64) - 1)
    split, game, *sides = (code[c].to_numpy() for c in ("score_state", "game_id", "offense", "defense"))
    y = u["tail"].to_numpy()
    before = _other_games(y, split, sides, game)
    after = _other_games(y + 100 * (game == 0), split, sides, game)
    assert after[game == 0].tolist() == pytest.approx(before[game == 0].tolist(), abs=1e-3)
    assert abs(after[game != 0] - before[game != 0]).max() > 1


def test_a_team_with_no_other_game_counts_as_average():
    # eight teams meet once each, a ninth plays one game, and every drive is worth 2: nobody is above average
    pairs = [(a, b) for a in range(8) for b in range(a + 1, 8)] + [(0, 8)]
    game, off, dfn = np.array([(g, *p) for g, (a, b) in enumerate(pairs) for p in ((a, b), (b, a)) * 5]).T
    got = _other_games(np.full(len(game), 2.0), np.zeros(len(game), dtype=int), [off, dfn], game)
    assert got.tolist() == pytest.approx([0.0] * len(game), abs=1e-3)


def test_a_split_seen_in_one_game_has_no_standard_error(division):
    first = pl.col("game_id") == pl.col("game_id").min()
    marked = division.with_columns(score_state=pl.when(first).then(pl.lit("here")).otherwise(pl.lit("elsewhere")))
    got = {r["split_value"]: r for r in chain_adjusted_splits(marked, "score_state").iter_rows(named=True)}
    assert (got["here"]["games"], got["here"]["std_error"]) == (1, None)
    assert got["elsewhere"]["std_error"] > 0


def test_adjusted_splits_refuse_what_they_cannot_adjust(division, steps):
    with pytest.raises(ValueError, match="teams=True"):
        chain_adjusted_splits(steps["nfl"], "score_state")
    with pytest.raises(ValueError, match="changes inside a drive"):
        chain_adjusted_splits(division, "distance_at_snap")
    with pytest.raises(ValueError, match="is a team"):
        chain_adjusted_splits(division, "offense")
    with pytest.raises(ValueError, match="at least 2"):
        chain_adjusted_splits(division, "score_state", min_games=1)
    with pytest.raises(ValueError, match="no team has 7 games"):
        chain_adjusted_splits(division, "score_state", min_games=7)
    one = division.filter(pl.col("offense") == pl.col("offense").min()).with_columns(defense=None)
    with pytest.raises(ValueError, match="no team has"):
        chain_adjusted_splits(one, "score_state")


def test_mlb_inning_values_are_the_run_expectancy(steps):
    names = {"inning": "about_inning", "half_inning": "about_half_inning", "at_bat_index": "about_at_bat_index"}
    names |= {"outs": "count_outs", "home_score": "result_home_score", "away_score": "result_away_score"}
    names |= {"batter_id": "matchup_batter_id"} | {
        f"post_on_{b}_id": f"matchup_post_on_{b}_id" for b in ("first", "second", "third")
    }
    raw = _read("mlb_pbp").with_columns(pl.col("game_pk").cast(pl.String).alias("game_id")).rename(names)
    want = mlb_markov_run_expectancy(mlb_base_out_transitions(raw))
    got = cm.chain_transitions(steps["mlb"], league="MLB", **LABELS).select("node", "value_chain").unique()
    empty = want.filter((pl.col("base_state") == "___") & (pl.col("outs") == 0))
    assert got.filter(pl.col("node") == "Bases empty, 0 out")["value_chain"][0] == pytest.approx(empty["re"][0])


def test_mlb_counts_carry_run_values():
    s = cm.mlb_count_chain_steps(_read("mlb_pbp"), _read("mlb_pitches"))
    assert s.filter(pl.col("step") == 0)["node"].unique().to_list() == ["0-0"]
    assert s.filter(pl.col("points") != 0)["next_node"].str.starts_with(cm.END).all()
    # every plate appearance with a pitch reaches its logged result: walks include the two intentional ones
    raw = _read("mlb_pbp")["event_type"].value_counts()
    logged, ends = dict(raw.rows()), dict(s.group_by("next_node").len().rows())
    assert ends["END:Walk"] == logged["walk"] + logged["intent_walk"] == 18
    assert ends["END:Strikeout"] == logged["strikeout"] and ends["END:Home run"] == logged["home_run"]
    assert s["unit"].n_unique() == _read("mlb_pbp").height - 1  # a plate appearance with no pitches
    # a foul bunt with two strikes is strike three
    p, c = _read("mlb_pbp"), _read("mlb_pitches")
    third = (pl.col("strikes") == 3) & pl.col("call_code").is_in(["S", "C"])
    assert c.filter(third).height > 0
    bunt = c.with_columns(pl.when(third).then(pl.lit("L")).otherwise("call_code").alias("call_code"))
    assert (
        cm.mlb_count_chain_steps(p, bunt).filter(pl.col("next_node") == "END:Strikeout").height == ends["END:Strikeout"]
    )
    walks = s.filter(pl.col("next_node") == "END:Walk")
    assert walks["node"].str.starts_with("3-").all() and (walks["edge"] == "ball").all()


def test_mlb_counts_leave_out_made_up_pitches():
    p, c = _read("mlb_made_up_pbp"), _read("mlb_made_up_pitches")
    pa = ["game_pk", "at_bat_index"]
    marked = c.filter(pl.col("is_placeholder"))
    assert (c.select(pa).unique().height, marked.select(pa).unique().height) == (147, 63)
    got, blind = cm.mlb_count_chain_steps(p, c), cm.mlb_count_chain_steps(p, c.drop("is_placeholder"))
    assert blind["unit"].n_unique() - got["unit"].n_unique() == 63
    # the feed's made-up pitch for a ball in play is the first one, which put 47 of 147 in play instead of 12 of 84
    first = [s.filter((pl.col("step") == 0) & (pl.col("edge") == "ball in play")).height for s in (got, blind)]
    assert first == [12, 47]
    # dropping the marked rows by hand gives the same plate appearances, with the same run values
    assert got.equals(cm.mlb_count_chain_steps(p, c.filter(pl.col("is_placeholder") == False)))
    # one marked pitch is enough to leave its plate appearance out
    one = c.with_columns(pl.col("is_placeholder") & (pl.col("pitch_number") == pl.col("pitch_number").min().over(pa)))
    assert got.equals(cm.mlb_count_chain_steps(p, one))


def test_mlb_ignores_repeated_rows_and_stops_at_a_walk_off(steps):
    p, c = _read("mlb_pbp"), _read("mlb_pitches")
    assert cm.mlb_inning_chain_steps(pl.concat([p, p])).equals(steps["mlb"])
    assert cm.mlb_count_chain_steps(pl.concat([p, p]), pl.concat([c, c])).equals(cm.mlb_count_chain_steps(p, c))
    # end the game on a home run with fewer than three outs: nothing is still to come after it
    hit = p.filter((pl.col("event_type") == "home_run") & (pl.col("outs") < 3) & (pl.col("inning") > 1))[-1]
    cut = p.filter((pl.col("game_pk") < hit["game_pk"][0]) | (pl.col("at_bat_index") <= hit["at_bat_index"][0]))
    last = cm.mlb_count_chain_steps(cut, c).filter(pl.col("game_id") == str(hit["game_pk"][0]))[-1]
    halves = cm.chain_transitions(cm.mlb_inning_chain_steps(cut), league="MLB", **LABELS)
    worth = dict(halves.select("node", "value_from_node").rows())
    assert last["edge"][0] == "home run"
    runs = {1.0, 2.0, 3.0, 4.0}
    assert any(last["points"][0] == pytest.approx(r - v) for r in runs for v in worth.values())


@pytest.mark.parametrize(
    ("events", "nodes", "end"),
    [
        # a make, the foul on it, and the free throw
        (
            [("shot", "Three", 1, 3, True), ("ft", 1, 1, 1, "and1")],
            ["New possession", "Three", "Last free throw"],
            "Free throw",
        ),
        # a miss kept alive, then a put-back
        (
            [("shot", "Three", 0, 3, False), ("oreb",), ("shot", "Rim shot", 1, 2, False)],
            ["New possession", "Three", "Miss, ball loose", "Second chance", "Rim shot"],
            "Basket",
        ),
        # a technical changes nothing about who has the ball
        ([("ft", 1, 1, 1, "tech"), ("to", False)], ["New possession", "New possession"], "Dead-ball turnover"),
        # the front end of a one-and-one, missed and rebounded by the defense
        (
            [("ft", 1, 1, 0, "1and1"), ("dreb",)],
            ["New possession", "One-and-one", "Miss, ball loose"],
            "Defensive rebound",
        ),
        # a dead-ball rebound counts only when a miss is loose
        (
            [("dead", True), ("shot", "Three", 0, 3, False), ("dead", True), ("to", True)],
            ["New possession", "Three", "Miss, ball loose", "Second chance"],
            "Live-ball turnover",
        ),
        ([], ["New possession"], "Clock runs out"),
    ],
)
def test_basketball_unit(events, nodes, end):
    steps, got = cm._basketball_unit(events)
    assert ([s[0] for s in steps], got) == (nodes, end)


def _toy(rows):
    return pl.DataFrame(rows, schema=cm.STEP_SCHEMA | {"side": pl.String}, orient="row")


TOY = [
    ("g", 0, 0, "A", "go", "B", 0.0, 0.0, "x"),
    ("g", 0, 1, "B", "score", "END:Win", 2.0, 0.0, "x"),
    ("g", 1, 0, "A", "stop", "END:Lose", 0.0, 1.0, "y"),
    ("g", None, None, None, "elsewhere", None, 3.0, 0.0, None),
]


def test_values_by_hand():
    out = {r["edge"]: r for r in cm.chain_transitions(_toy(TOY), league="toy", **LABELS).to_dicts()}
    assert (out["go"]["share"], out["go"]["value_chain"], out["score"]["value_chain"]) == (0.5, 1.0, 2.0)
    assert out["go"]["against_from_node"] == 0.5
    check = cm.chain_game_check(_toy(TOY), pl.DataFrame({"game_id": ["g", "h"], "final_points": [7, 1]}))
    assert check.rows() == [("g", 2, 3.0, 3.0, 7.0, 1.0), ("h", None, None, None, 1.0, None)]


def test_broken_units_and_bad_arguments_raise():
    broken = [("g", 0, 0, "A", "go", "B", 0.0, 0.0, "x")]  # never ends
    skipped = [TOY[0], ("g", 0, 1, "C", "score", "END:Win", 2.0, 0.0, "x")]  # lands on B, resumes on C
    for rows in (broken, skipped):
        with pytest.raises(ValueError, match="must end once"):
            cm.chain_starts(_toy(rows))
    with pytest.raises(ValueError, match="split column"):
        cm.chain_starts(_toy(TOY), by="node")
    with pytest.raises(ValueError, match="share no game_id"):
        stripped = pl.col("game_id").cast(pl.String).str.strip_chars_start("0")
        cm.nba_chain_steps(_read("nba_pbp"), _read("nba_poss").with_columns(stripped))
    with pytest.raises(ValueError, match="league must be"):
        cm.ncaa_basketball_chain_steps(_read("mbb_pbp"), "nba")
    with pytest.raises(ValueError, match="league must be"):
        cm.football_chain_steps(_read("nfl_pbp"), "ufl")
    with pytest.raises(ValueError, match="nodes must be"):
        cm.football_chain_steps(_read("nfl_pbp"), "nfl", nodes="yards")


def test_a_jumper_with_no_recorded_location_is_not_a_rim_shot():
    # 1997 files it at (0, 0) with shot_distance 0; 48 of this game's shots are jumpers, hooks or untyped there
    p, q = _read("wnba_unlocated_pbp"), _read("wnba_unlocated_poss")
    zones = cm.nba_chain_steps(p, q)["node"]
    twos = p.filter(pl.col("event_type").is_in(["made_shot", "missed_shot"]) & (pl.col("shot_value") == 2))
    rim_type = pl.col("sub_type").str.contains("(?i)dunk|layup|tip")
    at_origin = (pl.col("x_legacy") == 0) & (pl.col("y_legacy") == 0)
    assert twos.filter(at_origin & rim_type.not_()).height == 48
    assert (zones == "Rim shot").sum() == twos.filter(
        (pl.col("shot_distance") <= 4) & (at_origin & rim_type.not_()).not_()
    ).height


@pytest.mark.parametrize("league", ["nba", "wnba"])
def test_replayed_possession_page_cannot_duplicate_shot_credit(league):
    pbp, poss = _read(f"{league}_pbp"), _read(f"{league}_poss")
    expected = cm.nba_chain_steps(pbp, poss)
    replay = pl.concat([poss, poss.head(30)])
    assert cm.nba_chain_steps(pbp, replay).equals(expected)
