"""Stolen-base value oracle vs Savant's real 2024 leaderboard + as-of-date leakage check.

Corpus: ``tests/fixtures/mlb_fielding/steal_attempts_2024.parquet``, all 4,406 steal attempts StatsAPI
recorded in the 2024 regular season, vs ``lb_basestealing_rv_2024.parquet`` (full season too).

Until 2026-12-22 this file could only check the wiring (Pearson 0.007 over a full season): its attempts
were the 1 in 10 that Savant's pitch text narrates, and ``sb_run_value`` was what the attempts were
expected to earn, whatever came of them.

The as-of-date leakage boundary (`predict_sb_success`) is a hard property that does not depend on the
capture; it is checked with a small frame in
`test_mlb_stolen_base.py::test_predict_sb_success_as_of_boundary_excludes_future` and here on real dates.
"""

import datetime as dt

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_run_values import RUN_VALUES, as_of_split
from sportsdataverse.mlb.mlb_stolen_base import mlb_stolen_base_value, sb_attempts_from_pitches

FIXTURE_DIR = "tests/fixtures/mlb_fielding"


def _boards() -> "tuple[pl.DataFrame, pl.DataFrame]":
    def key(column: str, name: str) -> pl.Expr:
        return pl.col(column).cast(pl.Int64).cast(pl.Utf8).alias(name)

    speed = pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet").with_columns(key("player_id", "runner_id"))
    poptime = pl.read_parquet(f"{FIXTURE_DIR}/lb_poptime_2024.parquet").with_columns(key("entity_id", "catcher_id"))
    return speed, poptime


@pytest.fixture(scope="module")
def attempts() -> pl.DataFrame:
    return pl.read_parquet(f"{FIXTURE_DIR}/steal_attempts_2024.parquet")


def test_stolen_base_value_tracks_savant(attempts: pl.DataFrame):
    """Observed 2026-12-22 on 2024, held out: ``sb_run_value`` 0.910, ``sb_runs_above_expected`` 0.821 (n 384).

    The floors sit under the lowest season seen for each: 0.897 (2021) and 0.761 (2023). The modeled value
    this function returned before scored 0.45 to 0.73 on the same attempts in 2021-2023.
    """
    savant = pl.read_parquet(f"{FIXTURE_DIR}/lb_basestealing_rv_2024.parquet").select(
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("runner_id"), "runs_stolen_on_running_act"
    )
    mine = mlb_stolen_base_value(attempts, *_boards())
    assert mine.schema["runner_id"] == savant.schema["runner_id"] == pl.Utf8
    both = mine.join(savant, on="runner_id", how="inner")
    assert both.height == 384
    r = {c: both.select(pl.corr(c, "runs_stolen_on_running_act")).item() for c in mine.columns[-2:]}
    assert r["sb_run_value"] >= 0.88
    assert r["sb_runs_above_expected"] >= 0.74


def test_stolen_base_value_is_what_the_attempts_came_to(attempts: pl.DataFrame):
    out = mlb_stolen_base_value(attempts, *_boards())
    want = attempts.group_by("runner_id").agg(
        ((pl.col("outcome") == "success").sum() * RUN_VALUES["sb"]).alias("stolen"),
        ((pl.col("outcome") == "caught").sum() * RUN_VALUES["cs"]).alias("caught"),
        pl.len().alias("tries"),
    )
    both = out.join(want, on="runner_id", how="left")
    assert out["attempts"].sum() == attempts.height == 4406 and both["attempts"].to_list() == both["tries"].to_list()
    assert both["sb_run_value"].to_list() == pytest.approx((both["stolen"] + both["caught"]).to_list())
    assert out.null_count().sum_horizontal().item() == 0
    assert out.equals(out.sort(["sb_run_value", "runner_id"], descending=[True, False]))


def test_a_runner_on_no_board_gets_the_rate_of_the_others_like_him(attempts: pl.DataFrame):
    """Without a sprint speed or a pop time the attempts share one cell per base, not a made-up 0.5."""
    speed, poptime = _boards()
    out = mlb_stolen_base_value(attempts, speed.head(0), poptime.head(0))
    second_only = attempts.group_by("runner_id").agg((pl.col("base") == "2B").all().alias("only")).filter("only")
    rates = out.join(second_only, on="runner_id", how="semi")["p_success_mean"].unique().to_list()
    to_second = attempts.filter(pl.col("base") == "2B")["outcome"] == "success"
    assert rates == pytest.approx([(to_second.sum() + 2) / (to_second.len() + 4)] * len(rates))


def test_stolen_base_takes_the_attempts_the_pitch_text_narrates():
    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    narrated = sb_attempts_from_pitches(pitches)
    out = mlb_stolen_base_value(narrated, *_boards())
    assert narrated.height == out["attempts"].sum() == 54


def test_as_of_split_real_dates_exclude_cutoff_and_later():
    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    dated = pitches.with_columns(pl.col("game_date").str.to_date())
    cutoff = dt.date(2024, 6, 15)

    before = as_of_split(dated, cutoff)
    assert before.height > 0
    assert (before["game_date"] < cutoff).all()
    # The split must actually exclude something real -- confirm the source
    # frame has rows on/after the cutoff that `before` correctly dropped.
    assert dated.filter(pl.col("game_date") >= cutoff).height > 0
