"""ncaa_pbp_canonical on whole release contests (tests/fixtures/bb_ncaa_pbp_canonical, README there)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import ncaa_pbp_canonical

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_ncaa_pbp_canonical"
#: (league, season, regulation periods, regulation period seconds)
CASES = [("mbb", 2027, 2, 1200), ("mbb", 2015, 2, 1200), ("wbb", 2027, 4, 600)]
TAGS = ("is_fastbreak", "is_paint", "is_second_chance", "is_from_turnover")


def _raw(lg: str, season: int) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"ncaa_{lg}_pbp_{season}.parquet")


@pytest.mark.parametrize(("lg", "season", "reg", "plen"), CASES)
def test_columns_follow_the_release(lg: str, season: int, reg: int, plen: int) -> None:
    raw = _raw(lg, season)
    out = ncaa_pbp_canonical(raw)
    assert out.select(raw.columns).equals(raw)  # nothing the release carries changes, the tags included
    assert ncaa_pbp_canonical(out).equals(out)
    # the period clock, read independently of game_seconds (cumulative elapsed): halves or quarters, then 5-min OT
    start = (
        pl.when(pl.col("period") <= reg)
        .then((pl.col("period") - 1) * plen)
        .otherwise(reg * plen + (pl.col("period") - reg - 1) * 300)
    )
    length = pl.when(pl.col("period") <= reg).then(plen).otherwise(300)
    assert out.filter(start + length - pl.col("seconds_remaining") != pl.col("game_seconds")).height == 0
    numbered = out.group_by("contest_id").agg((pl.col("order_index") == pl.int_range(1, pl.len() + 1)).all())
    assert numbered["order_index"].all()


@pytest.mark.parametrize(("lg", "season", "reg", "plen"), CASES)
def test_event_flags_rebuild_the_final_score(lg: str, season: int, reg: int, plen: int) -> None:
    out = ncaa_pbp_canonical(_raw(lg, season))
    pts = (
        pl.when(pl.col("is_made_shot") == True)  # noqa: E712
        .then(pl.col("shot_value"))
        .when((pl.col("is_free_throw") == True) & (pl.col("event_result") == "made"))  # noqa: E712
        .then(1)
        .otherwise(0)
    )
    per_side = out.group_by("contest_id").agg(
        (pts * (pl.col("event_team") == pl.col("home"))).sum().alias("h"),
        (pts * (pl.col("event_team") == pl.col("away"))).sum().alias("a"),
        pl.col("home_score").last(),
        pl.col("away_score").last(),
    )
    assert per_side.filter((pl.col("h") != pl.col("home_score")) | (pl.col("a") != pl.col("away_score"))).height == 0
    made = out.filter(pl.col("is_made_shot") == True)  # noqa: E712
    assert made.height > 0 and (made["event_team"] == made["poss_team"]).all()  # the shooter's side is the offense
    assert out["is_foul"].sum() == (out["event_type"] == "Commits Foul").sum()  # the fouler's row only
    assert not out.filter(pl.col("event_type") == "Draw Foul")["is_foul"].any()


def test_offense_orientation_and_ids() -> None:
    out = ncaa_pbp_canonical(_raw("mbb", 2027))
    made = out.filter(pl.col("is_made_shot") == True)  # noqa: E712
    assert (made["is_home_offense"] == (made["event_team"] == made["home"])).all()  # the shooter's side has the ball
    home = out.filter(pl.col("is_home_offense") == True)  # noqa: E712
    assert (home["offense_team_id"] == home["home_team_id"]).all()
    assert (home["off_player_1_id"] == home["home_1_player_id"]).all()
    assert (home["def_player_5_id"] == home["away_5_player_id"]).all()
    away = out.filter(pl.col("is_home_offense") == False)  # noqa: E712
    assert (away["defense_team_id"] == away["home_team_id"]).all()
    assert out.schema["offense_team_id"] == pl.Int64 and out.schema["off_player_1_id"] == pl.Utf8
    # a non-Division I opponent has no ESPN id, so its side's team id is null, never a wrong team
    non_d1 = out.filter(pl.col("away_espn_team_id").is_null())
    assert non_d1.height > 0 and non_d1["away_team_id"].null_count() == non_d1.height


def test_tags_only_where_the_page_writes_them() -> None:
    new = ncaa_pbp_canonical(_raw("mbb", 2027))
    old = ncaa_pbp_canonical(_raw("mbb", 2015))
    assert all(new[t].sum() > 0 for t in TAGS)
    assert not any(old[t].any() for t in TAGS)  # the 2015 pages carry no tags


def test_empty_missing_and_pandas() -> None:
    raw = _raw("wbb", 2027)
    empty = ncaa_pbp_canonical(raw.head(0))
    assert empty.height == 0 and empty.columns == ncaa_pbp_canonical(raw).columns
    with pytest.raises(ValueError, match="poss_team"):
        ncaa_pbp_canonical(raw.drop("poss_team"))
    assert ncaa_pbp_canonical(raw, return_as_pandas=True).shape == ncaa_pbp_canonical(raw).shape
