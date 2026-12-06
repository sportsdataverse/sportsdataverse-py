"""ncaa_pbp_canonical on whole release contests (tests/fixtures/bb_ncaa_pbp_canonical, README there)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._codegen_runtime import _cast_ids_int32
from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import ncaa_pbp_canonical

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_ncaa_pbp_canonical"
#: (league, season, regulation periods, regulation period seconds)
CASES = [("mbb", 2027, 2, 1200), ("mbb", 2015, 2, 1200), ("wbb", 2027, 4, 600)]
FLAGS = ("is_field_goal", "is_made_shot", "is_missed_shot", "is_free_throw", "is_rebound", "is_turnover", "is_foul",
         "is_substitution", "is_timeout")  # fmt: skip
SLOTS = [f"{role}_player_{n}_id" for role in ("off", "def") for n in range(1, 6)]
TEAM_IDS = ("home_team_id", "away_team_id", "offense_team_id", "defense_team_id")


#: The ids load_ncaa_mbb_pbp pins to Int32; the wbb fixture keeps the release's String, so both input dtypes run.
MBB_INT32_IDS = ["espn_game_id", "home_espn_team_id", "away_espn_team_id", "event_team_espn_team_id",
                 "poss_team_espn_team_id"]  # fmt: skip


def _raw(lg: str, season: int) -> pl.DataFrame:
    df = pl.read_parquet(FIX / f"ncaa_{lg}_pbp_{season}.parquet")
    return _cast_ids_int32(df, MBB_INT32_IDS) if lg == "mbb" else df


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
    assert back.height == 0 and out["order_index"].null_count() == 0
    assert (
        out.group_by("contest_id").agg(pl.col("order_index").max() == pl.len())["order_index"].all(ignore_nulls=False)
    )


@pytest.mark.parametrize(("lg", "season", "reg", "plen"), CASES)
def test_event_flags_rebuild_the_final_score(lg: str, season: int, reg: int, plen: int) -> None:
    out = ncaa_pbp_canonical(_raw(lg, season))
    pts = (
        pl.when(pl.col("is_made_shot") == True)
        .then(pl.col("shot_value"))
        .when((pl.col("is_free_throw") == True) & (pl.col("event_result") == "made"))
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
    made = out.filter(pl.col("is_made_shot") == True)
    assert made.height > 0 and (made["event_team"] == made["poss_team"]).all()  # the shooter's side is the offense
    assert out["is_foul"].sum() == (out["event_type"] == "Commits Foul").sum()  # the fouler's row only
    assert all(out[f].sum() > 0 for f in FLAGS)  # every event kind occurs in a whole game
    assert not (out["is_free_throw"] & out["is_field_goal"]).any()  # a free throw is never a field goal
    assert out["is_rebound"].sum() == out["event_type"].str.ends_with("Rebound").sum()
    assert out["is_substitution"].sum() == out["event_type"].str.ends_with(" Game").sum()
    assert (out["is_field_goal"] == (out["is_made_shot"] ^ out["is_missed_shot"])).all()  # made or missed, never both
    assert not out.filter(pl.col("event_type") == "Draw Foul")["is_foul"].any()


def test_offense_orientation_and_ids() -> None:
    out = ncaa_pbp_canonical(_raw("mbb", 2027))
    made = out.filter(pl.col("is_made_shot") == True)
    # the shooter's side has the ball
    assert (made["is_home_offense"] == (made["event_team"] == made["home"])).all(ignore_nulls=False)
    # the release's own possession-team ESPN id agrees on every row (null for a non-Division I side)
    assert out["offense_team_id"].eq_missing(out["poss_team_espn_team_id"].cast(pl.Int64)).all()
    for home_ball, off_side, def_side in ((True, "home", "away"), (False, "away", "home")):
        part = out.filter(pl.col("is_home_offense") == home_ball)
        assert part.height > 0
        for n in range(1, 6):
            assert part[f"off_player_{n}_id"].eq_missing(part[f"{off_side}_{n}_player_id"]).all()
            assert part[f"def_player_{n}_id"].eq_missing(part[f"{def_side}_{n}_player_id"]).all()
        assert part["defense_team_id"].eq_missing(part[f"{def_side}_team_id"]).all()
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
    cols = ["is_home_offense", "offense_team_id", "defense_team_id", *SLOTS]
    assert head.select(cols).null_count().row(0) == (5,) * len(cols)  # null, never the away side by default


def test_empty_missing_and_pandas() -> None:
    raw = _raw("wbb", 2027)
    empty = ncaa_pbp_canonical(raw.head(0))
    assert empty.height == 0 and empty.columns == ncaa_pbp_canonical(raw).columns
    with pytest.raises(ValueError, match="poss_team"):
        ncaa_pbp_canonical(raw.drop("poss_team"))
    pdf = ncaa_pbp_canonical(raw, return_as_pandas=True)
    assert pdf.shape == ncaa_pbp_canonical(raw).shape
    assert all(str(pdf[c].dtype) == "Int64" for c in TEAM_IDS)  # nullable ints, never float ids


@pytest.mark.parametrize("lg", ["mbb", "wbb"])
def test_flags_match_the_play_text_tokens(lg: str) -> None:
    """The newer pages spell each event in event_description: an independent read of the parsed event_type."""
    out = ncaa_pbp_canonical(_raw(lg, 2027))
    tokens = {"is_turnover": ", turnover ", "is_timeout": ", timeout ", "is_free_throw": r"freethrow \dof\d",
              "is_jump_ball": "(?i)jumpball"}  # fmt: skip
    for flag, token in tokens.items():
        said = pl.col("event_description").str.contains(token).fill_null(False)
        assert out.select((pl.col(flag) == said).all(ignore_nulls=False)).item(), flag
        assert out[flag].sum() > 0, flag


def test_an_empty_or_padded_espn_id() -> None:
    # a non-Division I team as an empty string is a null id; a padded id is still read; any other text raises
    pbp = pl.read_parquet(FIX / "ncaa_mbb_pbp_2026.parquet")
    contest = pbp["contest_id"][0]
    mine = pl.col("contest_id") == contest
    want = ncaa_pbp_canonical(pbp)
    blank = ncaa_pbp_canonical(
        pbp.with_columns(pl.when(mine).then(pl.lit("")).otherwise("home_espn_team_id").alias("home_espn_team_id"))
    )
    assert blank.filter(mine)["home_team_id"].null_count() == blank.filter(mine).height
    assert blank.filter(mine == False)["home_team_id"].equals(want.filter(mine == False)["home_team_id"])
    padded = ncaa_pbp_canonical(
        pbp.with_columns((pl.lit(" ") + pl.col("home_espn_team_id") + pl.lit(" ")).alias("home_espn_team_id"))
    )
    assert padded["home_team_id"].equals(want["home_team_id"])
    floats = ncaa_pbp_canonical(pbp.with_columns(pl.col("home_espn_team_id").cast(pl.Float64)))
    assert floats["home_team_id"].equals(want["home_team_id"])
    with pytest.raises(pl.exceptions.InvalidOperationError):
        ncaa_pbp_canonical(pbp.with_columns(pl.lit("abc").alias("home_espn_team_id")))
