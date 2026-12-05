"""ncaa_pbp_canonical on whole release contests (tests/fixtures/bb_ncaa_pbp_canonical, README there)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import ncaa_pbp_canonical

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_ncaa_pbp_canonical"
#: (league, season, regulation periods, regulation period seconds)
CASES = [("mbb", 2027, 2, 1200), ("mbb", 2015, 2, 1200), ("wbb", 2027, 4, 600)]
FLAGS = ("is_field_goal", "is_made_shot", "is_missed_shot", "is_free_throw", "is_rebound", "is_turnover", "is_foul",
         "is_substitution", "is_timeout")  # fmt: skip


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
    assert out["seconds_remaining"].null_count() == 0  # every fixture clock is MM:SS
    assert out.filter(start + length - pl.col("seconds_remaining") != pl.col("game_seconds")).height == 0
    assert out["possession_number"].null_count() == raw["poss_num"].null_count()
    # game order: order_index never runs backwards against the cumulative clock
    back = out.sort("contest_id", "order_index").filter(pl.col("game_seconds").diff().over("contest_id") < 0)
    assert (
        back.height == 0
        and out.group_by("contest_id").agg(pl.col("order_index").max() == pl.len())["order_index"].all()
    )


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
    assert all(out[f].sum() > 0 for f in FLAGS)  # every event kind occurs in a whole game
    assert out["is_jump_ball"].sum() == out["event_type"].str.contains("(?i)jumpball").sum()  # none on the 2015 page
    assert out["is_rebound"].sum() == out["event_type"].str.ends_with("Rebound").sum()
    assert out["is_substitution"].sum() == out["event_type"].str.ends_with(" Game").sum()
    assert (out["is_field_goal"] == (out["is_made_shot"] ^ out["is_missed_shot"])).all()  # made or missed, never both
    assert not out.filter(pl.col("event_type") == "Draw Foul")["is_foul"].any()


def test_offense_orientation_and_ids() -> None:
    out = ncaa_pbp_canonical(_raw("mbb", 2027))
    assert out["is_jump_ball"].sum() > 0
    made = out.filter(pl.col("is_made_shot") == True)  # noqa: E712
    assert (made["is_home_offense"] == (made["event_team"] == made["home"])).all()  # the shooter's side has the ball
    home = out.filter(pl.col("is_home_offense") == True)  # noqa: E712
    assert home["offense_team_id"].eq_missing(home["home_team_id"]).all()
    assert home["off_player_1_id"].eq_missing(home["home_1_player_id"]).all()
    assert home["def_player_5_id"].eq_missing(home["away_5_player_id"]).all()
    away = out.filter(pl.col("is_home_offense") == False)  # noqa: E712
    assert away["defense_team_id"].eq_missing(away["home_team_id"]).all()
    assert away["off_player_3_id"].eq_missing(away["away_3_player_id"]).all()
    both = out.filter(pl.col("home_espn_team_id").is_not_null() & pl.col("away_espn_team_id").is_not_null())
    assert both.height > 0 and both.select("offense_team_id", "defense_team_id").null_count().sum_horizontal()[0] == 0
    assert out.schema["offense_team_id"] == pl.Int64 and out.schema["off_player_1_id"] == pl.Utf8
    # a non-Division I opponent has no ESPN id, so its side's team id is null, never a wrong team
    non_d1 = out.filter(pl.col("away_espn_team_id").is_null())
    assert non_d1.height > 0 and non_d1["away_team_id"].null_count() == non_d1.height


def test_no_possession_team_means_no_offense() -> None:
    raw = _raw("mbb", 2027).with_columns(
        pl.when(pl.int_range(pl.len()) < 5).then(None).otherwise(pl.col("poss_team")).alias("poss_team")
    )
    head = ncaa_pbp_canonical(raw).head(5)
    cols = ["is_home_offense", "offense_team_id", "defense_team_id", "off_player_1_id", "def_player_5_id"]
    assert head.select(cols).null_count().row(0) == (5,) * len(cols)  # null, never the away side by default


def test_empty_missing_and_pandas() -> None:
    raw = _raw("wbb", 2027)
    empty = ncaa_pbp_canonical(raw.head(0))
    assert empty.height == 0 and empty.columns == ncaa_pbp_canonical(raw).columns
    with pytest.raises(ValueError, match="poss_team"):
        ncaa_pbp_canonical(raw.drop("poss_team"))
    pdf = ncaa_pbp_canonical(raw, return_as_pandas=True)
    assert pdf.shape == ncaa_pbp_canonical(raw).shape
    assert str(pdf["offense_team_id"].dtype) == "Int64"  # nullable ints, never float ids
