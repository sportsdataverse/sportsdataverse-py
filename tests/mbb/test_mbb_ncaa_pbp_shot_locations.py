"""``ncaa_pbp_shot_locations`` on real release contests (fixture README: pbp + shots of the same contests)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import _SHOT_ADDED, _shot_keys, ncaa_pbp_shot_locations
from sportsdataverse.mbb.ncaa_pbp.to_espn_summary import _claim_shot, _shot_index

FIX = Path(__file__).parents[1] / "fixtures" / "bb_ncaa_pbp_canonical"
FG = pl.col("shot_value").is_in([2, 3]) & pl.col("event_result").is_in(["made", "missed"])


def _load(league: str, season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    if league == "join":  # shot_join_mbb_2027_*: 6613751, 6630675 and 6625134 pin the time key's value, period, result
        return (
            pl.read_parquet(FIX / "shot_join_mbb_2027_pbp.parquet"),
            pl.read_parquet(FIX / "shot_join_mbb_2027_shots.parquet"),
        )
    return (
        pl.read_parquet(FIX / f"ncaa_{league}_pbp_{season}.parquet"),
        pl.read_parquet(FIX / f"ncaa_{league}_shots_{season}.parquet"),
    )


@pytest.fixture(scope="module")
def mbb27() -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    pbp, shots = _load("mbb", 2027)
    return pbp, shots, ncaa_pbp_shot_locations(pbp, shots)


def test_appends_columns_and_keeps_rows(mbb27: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    pbp, shots, out = mbb27
    assert out.columns == pbp.columns + list(_SHOT_ADDED)
    assert out.select(pbp.columns).equals(pbp)  # no value or row order changes
    assert ncaa_pbp_shot_locations(out, shots).equals(out)  # runs twice
    assert out.filter(~FG)["shot_match"].null_count() == out.filter(~FG).height  # free throws, non-shots: null


def test_a_timed_season_pairs_by_time(mbb27: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    out = mbb27[2].filter(FG)
    got = dict(((c, m), n) for c, m, n in out.group_by("contest_id", "shot_match").len().rows())
    # every field goal, the 18 + 4 taken with under a minute left included: the chart keeps tenths there
    # (53.9) and the pbp clock whole seconds (00:53), so the time key is the chart's floor
    assert got == {("6650600", "time"): 138, ("6656194", "time"): 140}
    late = out.filter((pl.col("period") == 1) & (pl.col("clock") < "01:00"))
    assert late.height > 0 and (late["shot_match"] == "time").all()
    # the time pass needs no shooter id: the non-Division I side of 6656194 carries none, and all 66 still pair
    no_id = out.filter(pl.col("player_1_id").is_null())
    assert no_id.height == 66 and (no_id["shot_match"] == "time").all()
    first = out.filter(pl.col("contest_id") == "6650600").row(0, named=True)
    assert first["event_description"].startswith("Isaiah Sullivan, 3pt jumpshot")
    assert (first["shot_x"], first["shot_y"], first["shot_zone"], first["shot_match"]) == (
        23.5,
        pytest.approx(-0.3),
        "corner3",
        "time",
    )
    assert first["shot_distance"] == pytest.approx(23.5019, abs=1e-4)


def test_a_time_pair_whose_shooters_disagree_is_dropped(
    mbb27: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    pbp, shots, _ = mbb27
    # Sullivan's first shot, re-labeled to another shooter id: the same second no longer pairs it.
    sullivan = (pl.col("contest_id") == "6650600") & (pl.col("shooter_player_id") == "12337824")
    first = shots.with_row_index("_i").filter(sullivan)["_i"][0]
    relabelled = (
        shots.with_row_index("_i")
        .with_columns(
            pl.when(pl.col("_i") == first).then(pl.lit("0")).otherwise("shooter_player_id").alias("shooter_player_id")
        )
        .drop("_i")
    )
    out = ncaa_pbp_shot_locations(pbp, relabelled).filter(FG & (pl.col("contest_id") == "6650600"))
    assert out.row(0, named=True)["shot_match"] != "time"


def test_an_untimed_season_pairs_by_sequence() -> None:
    pbp, shots = _load("mbb", 2026)
    assert shots.schema["period"] == pl.Null and shots.schema["sec_left"] == pl.Null  # as released, 2019-2026
    out = ncaa_pbp_shot_locations(pbp, shots).filter(FG)
    # 6389095 pairs differently without the result in the sequence key: it pins that key
    assert dict(out["shot_match"].value_counts().rows()) == {"sequence": 213, None: 1}


def test_period_result_and_point_value_are_time_keys() -> None:
    pbp, shots = _load("join", 2027)
    out = ncaa_pbp_shot_locations(pbp, shots).filter(FG)
    got = dict(((c, m), n) for c, m, n in out.group_by("contest_id", "shot_match").len().rows())
    # without the period, Rickey Ballard's 2nd-half miss at 19:08 (6630675) falls out of the time pass; without the
    # point value, 6613751 pairs a two with a three at the same second; without the result, 6625134's two makes and
    # two misses at 17:46 of the 2nd half swap shots
    assert got == {
        ("6613751", "time"): 113,
        ("6613751", None): 1,
        ("6630675", "time"): 119,
        ("6630675", None): 1,
        ("6625134", "time"): 159,
        ("6625134", None): 1,
    }


def test_a_clock_without_a_colon_falls_to_the_sequence_pass(
    mbb27: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    pbp, shots, _ = mbb27
    first = pbp.with_row_index("_i").filter(FG)["_i"][0]
    blanked = (
        pbp.with_row_index("_i")
        .with_columns(pl.when(pl.col("_i") == first).then(pl.lit("")).otherwise("clock").alias("clock"))
        .drop("_i")
    )
    out = ncaa_pbp_shot_locations(blanked, shots)
    assert out.height == pbp.height
    assert dict(out.filter(FG)["shot_match"].value_counts().rows()) == {"time": 277, "sequence": 1}


def test_a_chart_given_out_of_time_order_pairs_the_same() -> None:
    # 6650032: Giselle Grant misses a layup and then a tip-in in the 1st quarter's last second (chart 0.x s
    # apart, both 00:00 on the pbp clock), same shooter, result and value: sorting the chart by its whole
    # seconds alone would keep a reversed chart reversed and swap their locations
    pbp = pl.read_parquet(FIX / "shot_join_wbb_2027_pbp.parquet")
    shots = pl.read_parquet(FIX / "shot_join_wbb_2027_shots.parquet")
    backwards = shots.sort(["contest_id", "period", "sec_left"], descending=[False, False, False], maintain_order=True)
    assert ncaa_pbp_shot_locations(pbp, backwards).equals(ncaa_pbp_shot_locations(pbp, shots))


def test_women_quarters() -> None:
    pbp, shots = _load("wbb", 2027)
    out = ncaa_pbp_shot_locations(pbp, shots).filter(FG)
    assert dict(out["shot_match"].value_counts().rows()) == {"time": 139}


def test_missing_column_and_empty_input(mbb27: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    pbp, shots, _ = mbb27
    with pytest.raises(ValueError, match="shots is missing column"):
        ncaa_pbp_shot_locations(pbp, shots.drop("dist_ft"))
    with pytest.raises(ValueError, match="pbp is missing column"):
        ncaa_pbp_shot_locations(pbp.drop("clock"), shots)
    empty = ncaa_pbp_shot_locations(pbp.head(0), shots.head(0))
    assert empty.height == 0 and empty.columns == pbp.columns + list(_SHOT_ADDED)


def test_pandas(mbb27: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    pbp, shots, _ = mbb27
    pdf = ncaa_pbp_shot_locations(pbp, shots, return_as_pandas=True)
    assert len(pdf) == pbp.height and list(pdf.columns[-5:]) == list(_SHOT_ADDED)


@pytest.mark.parametrize(("league", "season"), [("mbb", 2027), ("mbb", 2026), ("wbb", 2027), ("join", 2027)])
def test_every_pair_is_one_shot_of_the_same_period_result_value_and_shooter(league: str, season: int) -> None:
    pbp, shots = _load(league, season)
    loc = ["contest_id", "shot_x", "shot_y", "shot_distance"]
    paired = (
        ncaa_pbp_shot_locations(pbp, shots)
        .filter(pl.col("shot_match").is_not_null())
        .select(
            *loc,
            (pl.col("event_result") == "made").alias("made"),
            pl.col("shot_value").alias("point_value"),
            "player_1_id",
            "period",
        )
    )
    chart = shots.select(
        "contest_id",
        "shot_x",
        "shot_y",
        pl.col("dist_ft").alias("shot_distance"),
        "made",
        "point_value",
        "shooter_player_id",
        pl.col("period").cast(pl.Int64),  # all-null as released for 2019-2026
    )
    # no shot is used twice: each location is paired at most as often as the chart has it
    used = paired.group_by(loc).len().join(chart.group_by(loc).len(), on=loc, how="left", suffix="_chart")
    assert (used["len"] <= used["len_chart"]).all()
    both = paired.join(
        chart.unique(loc, keep="none"), on=loc, how="inner", suffix="_chart"
    )  # locations the chart has once
    assert both.height > 0.8 * paired.height  # layups repeat a spot; the rest still pins most pairs
    assert (both["made"] == both["made_chart"]).all() and (both["point_value"] == both["point_value_chart"]).all()
    known = both.filter(pl.col("player_1_id").is_not_null() & pl.col("shooter_player_id").is_not_null())
    assert (known["player_1_id"] == known["shooter_player_id"]).all()
    timed = both.filter(pl.col("period_chart").is_not_null())
    assert (timed["period"] == timed["period_chart"]).all()


def test_a_nan_chart_time_is_a_missing_one(mbb27: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    # polars sorts NaN first and joins it to another NaN: it must behave as a null time
    pbp, shots, _ = mbb27
    idx = pl.int_range(pl.len()).is_in([0, 5, 9])
    nan = shots.with_columns(pl.when(idx).then(float("nan")).otherwise(pl.col("sec_left")).alias("sec_left"))
    null = shots.with_columns(pl.when(idx).then(None).otherwise(pl.col("sec_left")).alias("sec_left"))
    assert ncaa_pbp_shot_locations(pbp, nan).equals(ncaa_pbp_shot_locations(pbp, null))
    # the pairing order itself: a NaN-timed shot goes where a null-timed one does (last), not first
    assert _shot_keys(pbp, nan)[1].equals(_shot_keys(pbp, null)[1])


def test_a_float_shot_value(mbb27: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    pbp, shots, out = mbb27
    got = ncaa_pbp_shot_locations(pbp.with_columns(pl.col("shot_value").cast(pl.Float64)), shots)
    assert got.select(_SHOT_ADDED).equals(out.select(_SHOT_ADDED))


def test_summary_consumes_clock_ties_once_in_shooter_order() -> None:
    """Contest 6625134 has three makes at 17:46, two by the same player."""
    pbp, shots = _load("join", 2027)
    contest = pl.col("contest_id") == "6625134"
    rows = pbp.filter(
        contest, pl.col("clock") == "17:46", pl.col("period") == 2, pl.col("event_result") == "made"
    ).to_dicts()
    index = _shot_index(shots.filter(contest).to_dicts())
    first, second, third = index[2, 1066, "256", True]
    assert _claim_shot(index, rows[1], None) is None
    assert _claim_shot(index, rows[1], 1066) is second
    assert _claim_shot(index, rows[0], 1066) is first
    assert _claim_shot(index, rows[2], 1066) is third
    assert _claim_shot(index, rows[0], 1066) is None
