"""Tests for the empirical win-expectancy table, per-play WE, WPA, and leverage."""

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states
from sportsdataverse.mlb.mlb_win_expectancy import (
    build_we_table,
    leverage_index,
    mlb_win_expectancy,
    mlb_win_probability_added,
)


def _blowout_pbp():
    # One game, two PAs in the bottom of the 8th (not excluded -- only
    # bottom-9th+ is excluded from RE24, and WE has no such exclusion). PA0
    # brings the score to 6-0; PA1 then has a genuine START-OF-PA (pre-play)
    # score_diff of +6, bases empty, 0 outs -- the lopsided state the table
    # test keys on. (score_diff is pre-play, so a single-PA game would show a
    # 0-0 pre-play diff -- the leading PA0 is what establishes the +6.)
    return pl.DataFrame(
        {
            "game_id": ["G1", "G1"],
            "about_inning": [8, 8],
            "about_half_inning": ["bottom", "bottom"],
            "about_at_bat_index": [0, 1],
            "count_outs": [0, 1],
            "result_home_score": [6, 6],
            "result_away_score": [0, 0],
            "matchup_post_on_first_id": [None, None],
            "matchup_post_on_second_id": [None, None],
            "matchup_post_on_third_id": [None, None],
        }
    )


def _results_blowout():
    return pl.DataFrame(
        {
            "game_id": ["G1"],
            "home_score": [8],
            "away_score": [1],
        }
    )


def test_we_table_and_lopsided_state_near_extremes():
    # Build a table from many repeated blowout observations plus one tie-state
    # observation, so both extremes are populated with n > 1.
    # Each _blowout_pbp() is a 2-PA game -> 2 state rows; relabel each pair as
    # its own game G0..G19 (40 rows, 2 per game).
    states = pl.concat(
        [pbp_base_out_states(_blowout_pbp()) for _ in range(20)],
        how="vertical",
    ).with_columns(pl.Series("game_id", [f"G{i}" for i in range(20) for _ in range(2)]))
    results = pl.DataFrame({"game_id": [f"G{i}" for i in range(20)], "home_score": [8] * 20, "away_score": [1] * 20})
    table = build_we_table(states, results)
    assert set(table.columns) == {
        "inning_capped",
        "half",
        "base_state",
        "outs_start",
        "score_diff_bucket",
        "scheduled_innings",
        "home_win_exp",
        "n",
    }
    row = table.filter(pl.col("score_diff_bucket") == 6)
    assert row.height == 1
    assert row["home_win_exp"][0] > 0.9

    we = mlb_win_expectancy(_blowout_pbp(), _results_blowout())
    assert we["home_win_exp"].min() >= 0.0 and we["home_win_exp"].max() <= 1.0
    assert set(we.columns) == {"game_id", "at_bat_index", "half", "home_win_exp"}


def test_wpa_is_the_change_from_its_own_row_to_the_next():
    # synthetic one-game WE path (home won); the last row is the terminal one
    we = pl.DataFrame(
        {
            "game_id": ["G"] * 4,
            "at_bat_index": [0, 1, 2, 3],
            "half": ["top"] * 4,
            "home_win_exp": [0.5, 0.6, 0.9, 1.0],
        }
    )
    wpa = mlb_win_probability_added(we)
    assert wpa["wpa"].to_list()[:3] == pytest.approx([0.1, 0.3, 0.1])
    assert wpa["wpa"][3] is None
    assert abs(wpa["wpa"].sum() - 0.5) < 1e-9
    away = mlb_win_probability_added(we, perspective="away")
    assert away["wpa"].to_list()[:3] == pytest.approx([-0.1, -0.3, -0.1])


def test_win_expectancy_is_null_for_a_pa_with_no_score_or_state():
    from sportsdataverse.mlb._win_expectancy_model import add_home_win_exp

    states = pl.DataFrame(
        {
            "game_id": ["1"] * 4,
            "inning": [1, None, 1, 1],
            "half": ["top"] * 4,
            "at_bat_index": [0, 1, 2, 3],
            "base_state": ["___", "___", "___", None],
            "outs_start": [0, 0, 1, 1],
            "score_diff": [0, 0, None, 0],
            "runs_rest_of_inning": [0, 0, 0, 0],
        }
    )
    we = add_home_win_exp(states)["home_win_exp"]
    assert abs(we[0] - 0.5) < 1e-12
    assert we[1:].to_list() == [None, None, None]


FIX = "tests/fixtures/mlb_game_state"


def _states_and_results(name: str, *extra: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    pbp = pl.read_parquet(f"{FIX}/{name}.parquet")
    last = pbp.sort("game_id", "about_at_bat_index").group_by("game_id", maintain_order=True).last()
    results = last.select(
        "game_id",
        pl.col("result_home_score").alias("home_score"),
        pl.col("result_away_score").alias("away_score"),
        *extra,
    )
    return pbp_base_out_states(pbp), results


def test_extra_innings_have_their_own_cells():
    # 718735 went 10 innings and 718511 went 11 (2023)
    states, results = _states_and_results("pbp_extra_innings_2023")
    table = build_we_table(states, results)
    for inning in (9, 10):
        played = states.filter(pl.col("inning") == 9) if inning == 9 else states.filter(pl.col("inning") > 9)
        assert table.filter(pl.col("inning_capped") == inning)["n"].sum() == played.height > 0
    assert table["scheduled_innings"].unique().to_list() == [9]


def test_a_seven_inning_game_ends_in_the_seventh():
    # doubleheader games scheduled for seven: 631674 went 9 innings (2020), 632822 went 10 (2021)
    states, results = _states_and_results("pbp_seven_inning_extras_2020_2021", "scheduled_innings")
    table = build_we_table(states, results)
    assert table["scheduled_innings"].unique().to_list() == [7]
    assert sorted(table["inning_capped"].unique()) == [1, 2, 3, 4, 5, 6, 7, 10]
    extra = table.filter(pl.col("inning_capped") == 10)
    assert extra["n"].sum() == states.filter(pl.col("inning") > 7).height
    assert table["n"].sum() == states.height
    # without the length nobody can tell: every game counts as nine innings
    nine = build_we_table(states, results.drop("scheduled_innings"))
    assert nine["scheduled_innings"].unique().to_list() == [9]
    assert nine.filter(pl.col("inning_capped") == 10)["n"].sum() == states.filter(pl.col("inning") > 9).height


def test_leverage_reads_a_seven_inning_game_by_the_innings_left():
    states, results = _states_and_results("pbp_seven_inning_extras_2020_2021", "scheduled_innings")
    corpus = pl.read_parquet(f"{FIX}/pbp_corpus.parquet")
    nine = build_we_table(pbp_base_out_states(corpus), pl.read_parquet(f"{FIX}/results_corpus.parquet"))
    li = leverage_index(states, nine, results=results)
    assert set(li["scheduled_innings"]) == {7}

    # the same plays, told as the last seven innings of nine-inning games
    later = states.with_columns(pl.col("inning") + 2)
    as_nine = leverage_index(later, nine)
    key = ["half", "base_state", "outs_start", "score_diff_bucket"]
    both = li.with_columns(
        pl.when(pl.col("inning_capped") == 10).then(10).otherwise(pl.col("inning_capped") + 2).alias("inning_capped")
    ).join(as_nine, on=["inning_capped", *key], suffix="_nine")
    assert both.height == li.height == as_nine.height
    assert (both["leverage_index"] - both["leverage_index_nine"]).abs().max() < 1e-12


def test_leverage_refuses_a_table_it_would_misread():
    states, results = _states_and_results("pbp_seven_inning_extras_2020_2021", "scheduled_innings")
    table = build_we_table(states, results)
    with pytest.raises(ValueError, match="pass results"):
        leverage_index(states, table)
    with pytest.raises(ValueError, match="scheduled_innings"):
        leverage_index(states, table.drop("scheduled_innings"), results=results)


def test_leverage_of_no_plays_is_an_empty_frame_of_the_type_asked_for():
    states = pbp_base_out_states(_blowout_pbp())
    table = build_we_table(states, _results_blowout())

    assert leverage_index(states.clear(), table).schema == leverage_index(states, table).schema
    as_pandas = leverage_index(states.clear(), table, return_as_pandas=True)
    assert isinstance(as_pandas, pd.DataFrame)
    assert list(as_pandas.columns) == leverage_index(states, table).columns
