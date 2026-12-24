"""PWHL strength replayed from the penalties, on captured games."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.hockeytech._strength import game_strength, with_clock
from sportsdataverse.pwhl import pwhl_team_games
from sportsdataverse.pwhl._impact_contract import adapt_pwhl_impact_inputs, replay_strength
from sportsdataverse.pwhl.pwhl_xg_proxy import fit_pwhl_coord_xg

FIX = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact"


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{name}.parquet")


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return _read("play_by_play_2025_slice")


def _more_skaters(plays: pl.DataFrame) -> pl.DataFrame:
    """Per goal, the league's own flags and how many more skaters the scoring side had on the shot that went in."""
    home = pl.col("team_id") == pl.col("home_team_id")
    ahead = pl.col("skaters_home") - pl.col("skaters_away")
    shot = pl.when(home).then(ahead).otherwise(-ahead).shift().over("game_id")
    return (
        plays.with_columns(_ahead=shot, _shot=pl.col("event").shift().over("game_id"))
        .filter((pl.col("event") == "goal") & (pl.col("_shot") == "shot"))
        .select("power_play", "short_handed", "empty_net", "_ahead")
    )


def test_the_leagues_power_play_goals_come_at_a_man_advantage(pbp) -> None:
    replayed = _more_skaters(replay_strength(pbp)[0])
    power_play = pl.col("power_play") == "1"
    assert replayed.height == 25
    assert replayed.filter(power_play)["_ahead"].to_list() == [1] * 8
    even = replayed.filter(power_play.not_() & (pl.col("short_handed") != "1") & (pl.col("empty_net") != "1"))
    assert set(even["_ahead"]) <= {0, -1}  # -1: the other side has an extra attacker on
    # the shift chart, which the feed's own strength counts, has the next line on at the second of the goal
    charted = _more_skaters(pbp).filter(power_play)["_ahead"].to_list()
    assert sum(n is not None and n > 0 for n in charted) == 3


def test_a_short_handed_goal_ends_the_minor_in_the_pwhl_alone() -> None:
    """Game 329: Boston's minor of 3269, and its goal at 3296."""
    plays = with_clock(_read("late_pull_pbp"))
    faceoff = (pl.col("_t") >= 3296) & (pl.col("event") == "faceoff")
    after = {
        rule: game_strength(plays.drop("skaters_home", "skaters_away"), 300, jailbreak=rule)[0].filter(faceoff).head(1)
        for rule in (True, False)
    }
    states = {rule: play.select("skaters_home", "skaters_away").row(0) for rule, play in after.items()}
    assert states == {True: (5, 5), False: (4, 5)}


def test_the_timeline_and_the_plays_agree(pbp) -> None:
    plays, timeline = replay_strength(pbp)
    assert plays.height == pbp.height
    assert plays.drop("skaters_home", "skaters_away", "strength_state", "strength_state_valid").equals(
        pbp.drop("skaters_home", "skaters_away", "strength_state", "strength_state_valid")
    )
    hits = with_clock(plays).filter((pl.col("event") == "hit") & (pl.col("_t") > 0))
    # a hit in the second a count changes can stand on either side of the change
    quiet = hits.join(timeline, left_on=["game_id", "_t"], right_on=["game_id", "game_seconds"], how="anti").sort("_t")
    then = quiet.join_asof(
        timeline.sort("game_seconds"), left_on="_t", right_on="game_seconds", by="game_id", check_sortedness=False
    )
    assert then.height > 100
    assert then["strength_state"].equals(then["strength_state_right"])


def test_ice_time_and_shots_share_one_strength(pbp) -> None:
    """The chart lacks skaters, so its counts took time from 5v5 and gave shots at 5v5 to other strengths."""
    shifts = _read("shifts_2025_slice")
    games = pwhl_team_games(pbp, shifts)
    seconds = dict(games.group_by("situation").agg(pl.col("ice_time").sum()).iter_rows())
    events, _ = adapt_pwhl_impact_inputs(pbp, shifts)
    lines = events.filter(pl.col("event_type") == "CHANGE")
    assert lines["strength_state"].null_count() == 0
    # each side's power play is the other's penalty kill, and the parts are the whole
    assert seconds["5v4"] == seconds["4v5"]
    assert sum(t for k, t in seconds.items() if k != "all") == seconds["all"]
    timeline = replay_strength(pbp)[1].with_columns(
        _long=pl.col("game_seconds").shift(-1).over("game_id") - pl.col("game_seconds")
    )
    even = timeline.filter(pl.col("strength_state") == "5v5")["_long"].sum()
    # 30,684 of 30,696 seconds; six of the 15,348 have nobody on the chart. The chart's own counts gave 24,920
    assert 0.999 * 2 * even <= seconds["5v5"] <= 2 * even


def test_the_shot_model_counts_the_replayed_skaters(pbp) -> None:
    """A model fitted on the feed's frame is the one fitted on the replayed frame."""
    from_feed, from_replay = (
        fit_pwhl_coord_xg(plays, calibrate_strength=False).model.coef_[0]
        for plays in (pbp, replay_strength(pbp)[0].drop(["home_team"]))
    )
    assert from_feed.tolist() == from_replay.tolist()


def test_plays_without_the_goalie_who_left_replay_the_same(pbp) -> None:
    """Older files lack ``goalie_out_id``; it only settles which of two goalies of one second stays."""
    whole, short = (replay_strength(plays)[0] for plays in (pbp, pbp.drop("goalie_out_id")))
    assert short.select("strength_state").equals(whole.select("strength_state"))
    assert adapt_pwhl_impact_inputs(pbp.drop("goalie_out_id"), _read("shifts_2025_slice"))[0].height > pbp.height / 2
