"""The season WP compile keeps the repaired event order (``order_index``) of ESPN basketball pbp.

Real stored finals from ``tests/fixtures/espn/basketball_pbp/`` (provenance in that directory's README),
the same games ``tests/test_espn_bb_order_repairs.py`` pins:

* ``mbb_final_401574445`` (MBB 2023-24): R1 moves the and-one LayUpShot (game_play_number 227) to
  order_index 224, ahead of its foul and free throw;
* ``wbb_final_401582323`` (WBB 2023-24): R1 moves the and-one LayUpShot (game_play_number 119) to
  order_index 115;
* ``mbb_final_401582162`` (MBB 2023-24): nothing to repair;
* ``release_mbb_2024_401574445.parquet``: the 2024 release frame of the first game (no ``order_index``).

``_compile_season_wp`` used to sort every game by ``game_play_number`` (ESPN's array position), which put
the moved rows back and scored the possession lag and the score carry-forward in the unrepaired order.
"""

from __future__ import annotations

import gzip
import importlib
import json
import math
from pathlib import Path

import polars as pl
import pytest

pytest.importorskip("xgboost")

from sportsdataverse.basketball.espn_order_repairs import ORDER_COLUMNS  # noqa: E402
from sportsdataverse.mbb.mbb_game_predict import (  # noqa: E402
    in_game_features,
    mbb_in_game_win_prob,
    predict_margin,
    win_prob_from_margin,
)
from sportsdataverse.mbb.mbb_win_prob import _compile_season_wp  # noqa: E402
from sportsdataverse.nba.nba_game_page import (  # noqa: E402
    _CLOCK_COLUMNS,
    game_regulation_periods,
    ot_adjusted_seconds,
)

PBP = Path(__file__).resolve().parents[1] / "fixtures" / "espn" / "basketball_pbp"
LEAGUE = {"mbb": "mens", "wbb": "womens"}
# (fixture, game_play_number of the row R1 moves, its order_index)
MOVED = [("mbb_final_401574445", 227, 224), ("wbb_final_401582323", 119, 115)]


def _build(name: str, *, order_repairs: bool) -> pl.DataFrame:
    lg = name.split("_")[0]
    with gzip.open(PBP / "final" / f"{name}.json.gz", "rt", encoding="utf-8") as f:
        raw = json.load(f)
    helper = getattr(importlib.import_module(f"sportsdataverse.{lg}.{lg}_play_by_play"), f"helper_{lg}_play_by_play")
    return helper(raw, order_repairs=order_repairs)


def _compile(pbp: pl.DataFrame, league: str) -> pl.DataFrame:
    # no schedule or boxscores: every game takes the HFA-only anchor, which is all the order needs
    return _compile_season_wp(pbp, pl.DataFrame(), pl.DataFrame(), league=league)


def _array_order_compile(pbp: pl.DataFrame, league: str) -> pl.DataFrame:
    """The compile as it was before ``order_index`` was read: every game in ``game_play_number`` order."""
    p0 = win_prob_from_margin(predict_margin(0.0, 0.0, neutral=False, league=league), league=league)
    assert math.isfinite(p0)
    reclock = "period_number" in pbp.columns and any(c in pbp.columns for c in _CLOCK_COLUMNS)
    seasons = pbp["season"].drop_nulls() if "season" in pbp.columns else pl.Series([], dtype=pl.Int64)
    reg = game_regulation_periods(
        "wbb" if league == "womens" else "mbb", season=int(seasons[0]) if seasons.len() else None
    )
    frames = []
    for _, sub in pbp.sort("game_id", "game_play_number").group_by("game_id", maintain_order=True):
        model_in = sub.with_columns(pl.col("home_score", "away_score").forward_fill().fill_null(0))
        if reclock:
            model_in = ot_adjusted_seconds(model_in, regulation_periods=reg)
        wp = mbb_in_game_win_prob(model_in, p0, league=league)
        frames.append(
            sub.with_columns(
                pl.lit(p0, dtype=pl.Float64).alias("pregame_home_prob"),
                wp.get_column("home_win_prob").cast(pl.Float64),
                pl.lit(False).alias("wp_pace_prior"),
            )
        )
    return pl.concat(frames).sort(["game_id", "game_play_number"])


@pytest.mark.parametrize(("name", "gpn", "idx"), MOVED)
def test_wp_rows_follow_order_index(name: str, gpn: int, idx: int) -> None:
    repaired = _build(name, order_repairs=True)
    out = _compile(repaired, LEAGUE[name.split("_")[0]])

    assert out["order_index"].to_list() == list(range(out.height))
    moved = out.filter(pl.col("order_repair").is_not_null())
    assert moved.select("game_play_number", "order_index").rows() == [(gpn, idx)]
    # the moved row sits at its repaired position, ahead of rows with a lower game_play_number
    assert out["game_play_number"][idx] == gpn
    assert out["game_play_number"].to_list() != sorted(out["game_play_number"].to_list())
    # game_play_number keeps ESPN's sequence: no value changes, every play keeps its own
    assert out.select("id", "game_play_number").sort("id").equals(repaired.select("id", "game_play_number").sort("id"))


@pytest.mark.parametrize(("name", "gpn", "idx"), MOVED)
def test_wp_is_scored_in_the_repaired_order(name: str, gpn: int, idx: int) -> None:
    """``home_win_prob`` reads the possession lag and the carried score in ``order_index`` order.

    The expected scoring relabels ``game_play_number`` with the repaired position and runs the
    array-order compile, so it scores the same rows in the repaired order by construction.
    """
    league = LEAGUE[name.split("_")[0]]
    repaired = _build(name, order_repairs=True)
    out = _compile(repaired, league)

    relabelled = repaired.with_columns(pl.col("order_index").cast(pl.Int32).alias("game_play_number")).drop(
        ORDER_COLUMNS
    )
    expected = _array_order_compile(relabelled, league)
    got = out.select("id", "home_win_prob")
    want = expected.select("id", "home_win_prob")
    assert got.equals(want)

    # not vacuous: in ESPN's array order the foul follows the rebound, in the repaired order it follows
    # the moved basket, so the possession the model carries into that foul (a lag of the previous play)
    # flips, and that row's WP is the one that differs
    follower = out.filter(pl.col("order_index") == idx + 1)
    assert follower["type_text"].item() == "PersonalFoul"
    feats = in_game_features(out.with_columns(pl.col("home_score", "away_score").forward_fill().fill_null(0)), 0.5)
    arr_in = _array_order_compile(repaired.drop(ORDER_COLUMNS), league)
    arr_feats = in_game_features(
        arr_in.with_columns(pl.col("home_score", "away_score").forward_fill().fill_null(0)), 0.5
    )
    pos = dict(zip(out["id"].to_list(), feats["home_possession"].to_list(), strict=True))
    arr_pos = dict(zip(arr_in["id"].to_list(), arr_feats["home_possession"].to_list(), strict=True))
    fid = follower["id"].item()
    assert pos[fid] != arr_pos[fid]
    array = arr_in.select("id", pl.col("home_win_prob").alias("a"))
    diff = got.join(array, on="id", how="inner").filter(pl.col("home_win_prob") != pl.col("a"))
    assert diff["id"].to_list() == [fid]


@pytest.mark.parametrize(
    "frame",
    [
        pytest.param(lambda: pl.read_parquet(PBP / "release_mbb_2024_401574445.parquet"), id="release-2024"),
        pytest.param(lambda: _build("mbb_final_401574445", order_repairs=True).drop(ORDER_COLUMNS), id="cols-dropped"),
        pytest.param(
            lambda: _build("mbb_final_401574445", order_repairs=False).sample(fraction=1.0, seed=7, shuffle=True),
            id="shuffled",
        ),
    ],
)
def test_frame_without_order_index_is_unchanged(frame) -> None:
    """Without ``order_index`` the output is exactly the array-order compile it was before."""
    pbp = frame()
    assert "order_index" not in pbp.columns
    out = _compile(pbp, "mens")
    assert out.equals(_array_order_compile(pbp, "mens"))
    assert out.schema == _array_order_compile(pbp, "mens").schema


def test_partial_order_index_keeps_that_game_in_array_order() -> None:
    """A game with any null ``order_index`` falls back to ``game_play_number``; a full game keeps its index."""
    repaired = _build("mbb_final_401574445", order_repairs=True)
    clean = _build("mbb_final_401582162", order_repairs=True)
    assert "order_index" in clean.columns
    # the clean game loses one index: it must fall back to the array order as a whole
    partial = clean.with_columns(
        pl.when(pl.col("game_play_number") == 10).then(None).otherwise(pl.col("order_index")).alias("order_index")
    )
    out = _compile(pl.concat([partial, repaired], how="vertical_relaxed"), "mens")

    rep_out = out.filter(pl.col("game_id") == repaired["game_id"][0])
    assert rep_out["order_index"].to_list() == list(range(rep_out.height))
    part_out = out.filter(pl.col("game_id") == clean["game_id"][0])
    assert part_out["game_play_number"].to_list() == sorted(part_out["game_play_number"].to_list())
    assert part_out.drop(ORDER_COLUMNS).equals(_array_order_compile(clean.drop(ORDER_COLUMNS), "mens"))


def _with_index_dtype(df: pl.DataFrame, dtype: pl.DataType) -> pl.DataFrame:
    col = pl.col("order_index")
    if dtype == pl.Categorical:
        col = col.cast(pl.String)
    return df.with_columns(col.cast(dtype))


@pytest.mark.parametrize("dtype", [pl.Int32, pl.Float64, pl.String, pl.Categorical], ids=str)
def test_order_index_of_another_dtype_orders_the_same(dtype: pl.DataType) -> None:
    """A CSV round trip (String) or a pandas hop (Float64) still orders by the index's value.

    The game has over 300 plays, so a String index sorted as text ("10" before "2") would scramble it.
    """
    repaired = _build("mbb_final_401574445", order_repairs=True)
    assert repaired.height > 100
    want = _compile(repaired, "mens")
    got = _compile(_with_index_dtype(repaired, dtype), "mens")
    assert got["id"].to_list() == want["id"].to_list()
    assert got["home_win_prob"].to_list() == want["home_win_prob"].to_list()


def test_duplicated_order_index_keeps_that_game_in_array_order() -> None:
    """A duplicated index (the same game concatenated twice, say) cannot order the game: array order."""
    repaired = _build("mbb_final_401574445", order_repairs=True)
    dup = repaired.with_columns(
        pl.when(pl.col("order_index") == 0).then(1).otherwise(pl.col("order_index")).alias("order_index")
    )
    out = _compile(dup, "mens")
    assert out["game_play_number"].to_list() == sorted(out["game_play_number"].to_list())
    assert out.drop(ORDER_COLUMNS).equals(_array_order_compile(repaired.drop(ORDER_COLUMNS), "mens"))


def test_boolean_order_index_is_not_an_order() -> None:
    repaired = _build("mbb_final_401574445", order_repairs=True)
    out = _compile(repaired.with_columns(pl.col("order_index") > 100), "mens")
    assert out.drop(ORDER_COLUMNS).equals(_array_order_compile(repaired.drop(ORDER_COLUMNS), "mens"))


def test_input_columns_survive_the_sort() -> None:
    """The sort adds no column, so an input column of any name (once the temporary key's) passes through."""
    repaired = _build("mbb_final_401574445", order_repairs=True).with_columns(
        pl.col("game_play_number").alias("__wp_play_order")
    )
    out = _compile(repaired, "mens")
    assert out.columns == [*repaired.columns, "pregame_home_prob", "home_win_prob", "wp_pace_prior"]
    assert out.select("id", "__wp_play_order").sort("id").equals(repaired.select("id", "__wp_play_order").sort("id"))


def test_a_game_without_a_usable_index_sorts_as_the_frame_without_one() -> None:
    """Nulls in the fallback keys land where the plain ``game_play_number`` sort puts them (first)."""
    from sportsdataverse.basketball.espn_order_repairs import _sort_in_play_order

    pbp = _build("mbb_final_401582162", order_repairs=True).with_columns(
        pl.lit(None, dtype=pl.Int64).alias("order_index"),
        pl.when(pl.col("game_play_number") == 10)
        .then(None)
        .otherwise(pl.col("game_play_number"))
        .alias("game_play_number"),
    )
    got = _sort_in_play_order(pbp)
    assert got.drop("order_index").equals(pbp.drop("order_index").sort("game_id", "game_play_number"))
    assert got["game_play_number"][0] is None
