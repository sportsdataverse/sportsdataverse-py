"""Run and win expectancy by era, against MLB's own feed and a plain replay of five real games."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mlb import (
    MLB_RUN_ERAS,
    mlb_retrosheet_base_out_states,
    mlb_retrosheet_play_values,
    mlb_retrosheet_run_expectancy,
    mlb_retrosheet_win_expectancy,
)

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_retrosheet" / "parsed"
#: The home team batted first; a tie; a steal of home; the 12-inning World Series game; 7 innings, then automatic runners.
FIRST, TIE, STEAL, SERIES, SEVEN = "CHN190807160", "CIN196805260", "CAL196805102", "BOS197510210", "CHN202105042"
EMPTY = {"base_state": "___", "outs": 0, "score_diff": 0}


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    return pl.read_parquet(FIX / "plays.parquet")


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    return pl.read_parquet(FIX / "games.parquet")


def _where(frame: pl.DataFrame, **values) -> pl.DataFrame:
    return frame.filter(pl.all_horizontal(pl.col(k) == v for k, v in values.items()))


def _replay(plays: pl.DataFrame) -> list[tuple]:
    """Every plate appearance, built row by row: game, inning, half, bases, outs, runs in it, runs to the end."""
    halves: dict[tuple, list[dict]] = {}
    for row in plays.sort("gid", "pn").iter_rows(named=True):
        halves.setdefault((row["gid"], row["inning"], row["top_bot"]), []).append(row)
    out = []
    for (gid, inning, side), rows in halves.items():
        turns: list[list[dict]] = [[]]
        for row in rows:
            turns[-1].append(row)
            if row["pa"]:
                turns.append([])
        turns = [turn for turn in turns if any(row["event"] != "NP" for row in turn)]
        for at, turn in enumerate(turns):
            first = turn[0]
            bases = "".join(str(b) if first[f"br{b}_pre"] else "_" for b in (1, 2, 3))
            now = sum(row["runs"] for row in turn)
            rest = sum(row["runs"] for later in turns[at:] for row in later)
            out.append((gid, inning, "bottom" if side else "top", bases, first["outs_pre"], now, rest))
    return sorted(out)


def test_each_plate_appearance_matches_a_row_by_row_replay(plays, games):
    states = mlb_retrosheet_base_out_states(plays, games)
    columns = ["game_id", "inning", "half", "base_state", "outs_start", "runs_on_play", "runs_rest_of_inning"]
    assert sorted(states.select(columns).iter_rows()) == _replay(plays)
    lengths = dict(states.group_by("game_id").agg(pl.col("scheduled_innings").first()).iter_rows())
    assert lengths == {FIRST: 9, TIE: 9, STEAL: 9, SERIES: 9, SEVEN: 7}
    assert set(mlb_retrosheet_base_out_states(plays)["scheduled_innings"]) == {9}


def test_the_score_is_the_last_to_bat_less_the_first(plays, games):
    states = mlb_retrosheet_base_out_states(plays, games)
    last = states.group_by("game_id", maintain_order=True).last()
    swing = pl.when(pl.col("half") == "bottom").then("runs_on_play").otherwise(-pl.col("runs_on_play"))
    ours = dict(last.select("game_id", pl.col("score_diff") + swing).iter_rows())
    for gid, home, away, home_first in games.select("gid", "hruns", "vruns", "htbf").iter_rows():
        if gid in ours:
            assert ours[gid] == (away - home if home_first else home - away), gid


def test_run_expectancy_equals_the_table_made_from_mlbs_own_feed():
    oracle = pl.read_parquet(FIX / "mlb_re24_matrix_2023_2024.parquet")
    ours = mlb_retrosheet_run_expectancy({"2023": (2023, 2023), "2024": (2024, 2024)})
    both = ours.join(
        oracle, left_on=["first_season", "base_state", "outs"], right_on=["season", "base_state", "outs"], suffix="_mlb"
    )
    assert both.height == 48
    assert (both["re"] - both["re_mlb"]).abs().max() < 1e-12
    assert both["n"].to_list() == both["n_mlb"].to_list()


def test_eras_together_count_every_plate_appearance():
    table = mlb_retrosheet_run_expectancy()
    assert table["era"].unique(maintain_order=True).to_list() == list(MLB_RUN_ERAS)
    assert table.group_by("era").len()["len"].to_list() == [24] * len(MLB_RUN_ERAS)
    whole = mlb_retrosheet_run_expectancy({"all": (1907, 2026)})
    assert whole["n"].sum() == table["n"].sum()
    start = _where(table, base_state="___", outs=0)
    runs = dict(zip(start["era"], start["re"]))
    low_to_high = sorted(runs, key=runs.__getitem__)
    assert low_to_high[:2] == ["1907-1919", "1961-1968"] and set(low_to_high[-2:]) == {"1920-1941", "1993-2009"}


def test_win_expectancy_of_equal_teams():
    table = mlb_retrosheet_win_expectancy()
    assert table["home_win_exp"].is_between(0, 1).all()
    start = _where(table, inning=1, half="top", **EMPTY)
    assert start["home_win_exp"].to_list() == pytest.approx([0.5] * len(MLB_RUN_ERAS))
    order = ["era", "inning", "automatic_runner", "half", "base_state", "outs"]
    steps = table.sort(*order, "score_diff").select(step=pl.col("home_win_exp").diff().over(order)).drop_nulls()
    assert steps["step"].min() >= -1e-12  # a bigger lead is never worse
    # One run behind with three outs left: a run is dearest in the era with the fewest.
    behind = _where(table, inning=9, half="bottom", **(EMPTY | {"score_diff": -1})).sort("home_win_exp")
    assert set(behind["era"].head(2)) == {"1907-1919", "1961-1968"}


def test_extra_innings_have_a_row_with_and_without_the_automatic_runner():
    table = mlb_retrosheet_win_expectancy({"now": (2023, 2026)}, scheduled_innings=7)
    assert table["inning"].max() == 8
    extra = _where(table, inning=8, half="top", **EMPTY)
    assert extra["automatic_runner"].to_list() == [False, True]
    assert extra["home_win_exp"][0] == pytest.approx(0.5)


def test_win_probability_added_sums_to_the_result(plays, games):
    values = mlb_retrosheet_play_values(plays, games)
    total = dict(values.group_by("game_id").agg(pl.col("delta_home_win_exp").sum()).iter_rows())
    expected = {FIRST: 0.5, TIE: 0.0, STEAL: -0.5, SERIES: 0.5, SEVEN: 0.5}
    assert total == pytest.approx(expected)
    runs = dict(values.group_by("game_id").agg(pl.col("runs_on_play").sum()).iter_rows())
    scored = games.select("gid", pl.col("hruns") + pl.col("vruns")).iter_rows()
    assert runs == {gid: n for gid, n in scored if gid in runs}
    half = values.group_by("game_id", "inning", "half").agg(
        pl.col("re24").sum(), pl.col("runs_on_play").sum(), pl.col("re_start").first()
    )
    assert (half["re24"] - half["runs_on_play"] + half["re_start"]).abs().max() < 1e-9


def test_the_biggest_plays_of_the_sixth_game_of_1975(plays, games):
    values = _where(mlb_retrosheet_play_values(plays, games), game_id=SERIES)
    top = values.sort("bat_wpa", descending=True).head(2)
    assert top["batter"].to_list() == ["carbb101", "fiskc001"]  # the tying home run and the winning one
    assert top["bat_wpa"].to_list() == pytest.approx([0.4471, 0.3727], abs=1e-3)
    assert set(values["era"]) == {"1969-1976"}


def test_a_season_outside_every_era_has_no_value(plays, games):
    values = mlb_retrosheet_play_values(plays, games, {"modern": (1969, 2026)})
    outside = values.filter(pl.col("season") < 1969)
    assert outside.height and outside["era"].null_count() == outside.height
    assert outside.select("re24", "bat_wpa", "home_win_exp").null_count().row(0) == (outside.height,) * 3
    assert values.filter(pl.col("season") >= 1969)["bat_wpa"].null_count() == 0


def test_own_states_in_place_of_the_bundled_counts(plays, games):
    states = mlb_retrosheet_base_out_states(plays, games)
    table = mlb_retrosheet_run_expectancy({"1975": (1975, 1975), "none": (1950, 1951)}, states=states)
    whole = _where(states, season=1975).filter((pl.col("half") == "top") | (pl.col("inning") < 9))
    assert set(table["era"]) == {"1975"} and table["n"].sum() == whole.height
    wins = mlb_retrosheet_win_expectancy({"1975": (1975, 1975)}, states=states)
    assert wins["home_win_exp"].null_count() == 0
    assert mlb_retrosheet_win_expectancy({"none": (1950, 1951)}, states=states).height == 0


@pytest.mark.parametrize(
    ("eras", "message"),
    [
        ({}, "empty"),
        ({"a": (1920, 1910)}, "before it starts"),
        ({"a": (1910, 1920), "b": (1920, 1930)}, "share the season 1920"),
    ],
)
@pytest.mark.parametrize("function", [mlb_retrosheet_run_expectancy, mlb_retrosheet_win_expectancy])
def test_eras_that_make_no_sense_are_refused(function, eras, message):
    with pytest.raises(ValueError, match=message):
        function(eras)


def test_a_game_of_no_innings_is_refused():
    with pytest.raises(ValueError, match="scheduled_innings"):
        mlb_retrosheet_win_expectancy(scheduled_innings=0)


def test_no_plays_give_no_rows_and_every_column(plays, games):
    for function in (mlb_retrosheet_base_out_states, mlb_retrosheet_play_values):
        empty, full = function(plays.clear(), games), function(plays, games)
        assert empty.height == 0 and empty.schema == full.schema


def test_return_as_pandas(plays, games):
    one = {"1975": (1975, 1975)}
    for frame in (
        mlb_retrosheet_base_out_states(plays, games, return_as_pandas=True),
        mlb_retrosheet_play_values(plays, games, return_as_pandas=True),
        mlb_retrosheet_run_expectancy(one, return_as_pandas=True),
        mlb_retrosheet_win_expectancy(one, return_as_pandas=True),
    ):
        assert type(frame).__module__.startswith("pandas") and len(frame)


def test_final_era_overlap_and_gaps_across_captured_seasons(plays, games):
    eras = {"series": (1975, 1975), "early": (1908, 1967), "pitching": (1968, 1968)}
    values = mlb_retrosheet_play_values(plays, games, eras)
    assert dict(values.select("season", "era").unique().iter_rows()) == {
        1908: "early",
        1968: "pitching",
        1975: "series",
        2021: None,
    }
    with pytest.raises(ValueError, match="share the season 1975"):
        mlb_retrosheet_run_expectancy({**eras, "later": (1975, 2021)})
