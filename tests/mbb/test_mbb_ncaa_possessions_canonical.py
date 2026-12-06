"""``ncaa_possessions_canonical`` on six real contests (fixture README: possessions and pbp of the same contests)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import _POSS_ADDED, ncaa_possessions_canonical

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_ncaa_pbp_canonical"
FLAGS = ("is_transition", "is_garbage_time", "is_assisted")


@pytest.fixture(scope="module")
def frames() -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    poss = pl.read_parquet(FIX / "possessions_mbb.parquet")
    pbp = pl.read_parquet(FIX / "possessions_mbb_pbp.parquet")
    return poss, pbp, ncaa_possessions_canonical(poss, pbp)


def test_appends_columns_keeps_rows_and_runs_twice(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, pbp, out = frames
    assert out.columns == [c for c in poss.columns if c not in FLAGS] + list(_POSS_ADDED)
    assert out.select("contest_id", "poss_num", "pts").equals(poss.select("contest_id", "poss_num", "pts"))
    assert ncaa_possessions_canonical(out, pbp).equals(out)
    shuffled = ncaa_possessions_canonical(poss.sample(fraction=1.0, shuffle=True, seed=4), pbp)
    key = ["contest_id", "poss_num"]
    assert shuffled.sort(key).equals(out.sort(key))  # the possessions' row order does not matter


def test_points_are_the_offenses_own(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, pbp, out = frames
    # the release's pts also counts the defense's points its pbp files under a possession: only in 6388769
    differ = out.filter(pl.col("points") != pl.col("pts"))
    assert differ["contest_id"].unique().to_list() == ["6388769"]
    # every team's points over its possessions add up to its final score, except those two free throws
    scored = out.group_by("contest_id", "is_home_offense").agg(pl.col("points").sum())
    final = pbp.group_by("contest_id").agg(pl.col("home_score").max().alias("h"), pl.col("away_score").max().alias("a"))
    j = scored.join(final, on="contest_id").with_columns(
        pl.when(pl.col("is_home_offense")).then(pl.col("h")).otherwise(pl.col("a")).alias("final")
    )
    short = j.filter(pl.col("points") != pl.col("final"))
    assert short.select("contest_id", (pl.col("final") - pl.col("points")).alias("d")).rows() == [("6388769", 2)]


def test_sides_orientation_and_ids(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, _, out = frames
    home = out.filter(pl.col("is_home_offense") == True)
    assert (home["offense_team_id"] == home["home_team_id"]).all()
    assert home.select((pl.col("off_player_1_id") == pl.col("home_1_player_id")).all()).item()
    assert home.select((pl.col("def_player_5_id") == pl.col("away_5_player_id")).all()).item()
    away = out.filter(pl.col("is_home_offense") == False)
    assert away.select((pl.col("off_player_3_id") == pl.col("away_3_player_id")).all()).item()
    # Farmingdale St. is not Division I: no ESPN id and no player ids in the release, so its offense id and slots
    # are null, but its side is set and its slots follow the release's
    fd = out.filter((pl.col("contest_id") == "6398358") & (pl.col("poss_team") == "Farmingdale St."))
    assert fd.height > 50 and fd["offense_team_id"].null_count() == fd.height
    assert fd["is_home_offense"].null_count() == 0
    side = "home" if fd["is_home_offense"][0] else "away"
    assert fd.select(pl.col("off_player_1_id").eq_missing(pl.col(f"{side}_1_player_id")).all()).item()


def test_box_order_clock_and_flags(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, _, out = frames
    assert {c: out.schema[c] for c in FLAGS} == dict.fromkeys(FLAGS, pl.Boolean())
    assert (out["is_assisted"] == (poss["is_assisted"] > 0)).all()  # the release counts assisted shots, 0 to 2
    assert (out["is_second_chance"] == (out["oreb"] > 0)).all()
    assert out.select((pl.col("fg2m") <= pl.col("fg2a")) & (pl.col("ftm") <= pl.col("fta"))).to_series().all()
    # possessions are consecutive runs of the pbp, and the clock runs down within one
    nxt = out.sort("contest_id", "poss_num").with_columns(
        pl.col("start_order_index").shift(-1).over("contest_id").alias("n")
    )
    assert nxt.filter(pl.col("n").is_not_null()).select((pl.col("end_order_index") < pl.col("n")).all()).item()
    assert (out["start_seconds_remaining"] >= out["end_seconds_remaining"]).all()
    # number_in_period counts 1..n within each period
    per = out.group_by("contest_id", "period").agg(
        pl.col("number_in_period").min().alias("lo"), pl.col("number_in_period").max().alias("hi"), pl.len()
    )
    assert per.select(((pl.col("lo") == 1) & (pl.col("hi") == pl.col("len"))).all()).item()
    assert out["seconds_to_first_shot"].dtype == pl.Float64 and out["duration_seconds"].null_count() == 0


def test_start_scores_follow_the_points(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, _, out = frames
    # the offense's score before a possession is its score before the previous possession plus what it scored
    # since; on two possessions in a row by the same side the step is exactly the earlier one's points
    o = out.sort("contest_id", "poss_num").with_columns(
        pl.col("start_score_off").shift(-1).over("contest_id").alias("n"),
        pl.col("is_home_offense").shift(-1).over("contest_id").alias("n_home"),
    )
    other = o.filter(pl.col("n").is_not_null() & (pl.col("n_home") != pl.col("is_home_offense")))
    assert other.select((pl.col("n") == pl.col("start_score_def")).mean()).item() > 0.99
    assert out.filter(pl.col("start_order_index") == 1)["start_score_off"].to_list() == [0] * 6


def test_errors_and_empty_input(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, pbp, _ = frames
    with pytest.raises(ValueError, match="possessions is missing"):
        ncaa_possessions_canonical(poss.drop("first_shot_time"), pbp)
    with pytest.raises(ValueError, match="pbp is missing"):
        ncaa_possessions_canonical(poss, pbp.drop("event_team"))
    with pytest.raises(ValueError, match="contest_id dtypes differ"):
        ncaa_possessions_canonical(poss.with_columns(pl.col("contest_id").cast(pl.Int64)), pbp)
    empty = ncaa_possessions_canonical(poss.head(0), pbp.head(0))
    assert empty.height == 0 and empty.columns[-len(_POSS_ADDED) :] == list(_POSS_ADDED)


def test_clocks_come_from_the_first_and_last_rows(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import ncaa_pbp_canonical

    _, pbp, out = frames
    rows = ncaa_pbp_canonical(pbp).select("contest_id", "order_index", "seconds_remaining")
    for end in ("start", "end"):
        j = out.join(rows, left_on=["contest_id", f"{end}_order_index"], right_on=["contest_id", "order_index"])
        assert j.height == out.height and (j[f"{end}_seconds_remaining"] == j["seconds_remaining"]).all()
    # the clock is whole seconds, so a possession often starts and ends on the same one
    assert (out["start_seconds_remaining"] >= out["end_seconds_remaining"]).all()


def test_defensive_rebounds_are_the_defenses(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, pbp, out = frames
    boards = pbp.filter(pl.col("event_type") == "Defensive Rebound").height
    # nearly every defensive rebound ends the possession it belongs to, by the other side
    assert out["dreb"].sum() >= 0.95 * boards and (out["dreb"] <= 1).mean() > 0.99
