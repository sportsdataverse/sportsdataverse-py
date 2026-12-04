"""The WNBA season WP compile keeps an ``order_index`` play order (the ESPN builders' ``order_repairs`` /
``v3_placement`` output), as the college compile does.

Real stored final ``tests/fixtures/espn/basketball_pbp/final/wnba_final_401736318.json.gz`` (WNBA 2025,
provenance in that directory's README). R1 / R2 move nothing in it, so the tests swap two adjacent
``order_index`` values, which is the shape a repair or a v3 placement leaves.

The WNBA in-game model reads each row on its own (no swap of adjacent rows in this game changes any
``home_win_prob``), so the order only shows in the output rows; the loop still scores in play order so a
future lag feature reads the right row.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

pytest.importorskip("xgboost")

from sportsdataverse.basketball.espn_order_repairs import ORDER_COLUMNS  # noqa: E402
from sportsdataverse.wnba.wnba_play_by_play import helper_wnba_play_by_play  # noqa: E402
from sportsdataverse.wnba.wnba_win_prob import _compile_season_wp  # noqa: E402

FINAL = Path(__file__).resolve().parents[1] / "fixtures" / "espn" / "basketball_pbp" / "final"


def _built() -> pl.DataFrame:
    with gzip.open(FINAL / "wnba_final_401736318.json.gz", "rt", encoding="utf-8") as f:
        return helper_wnba_play_by_play(json.load(f), order_repairs=True)


def _swapped(df: pl.DataFrame, i: int) -> pl.DataFrame:
    idx = pl.col("order_index")
    return df.with_columns(pl.when(idx == i).then(i + 1).when(idx == i + 1).then(i).otherwise(idx).alias("order_index"))


def _old_compile(pbp: pl.DataFrame) -> pl.DataFrame:
    """The compile before ``order_index`` was read: scored in arrival order, output by ``game_play_number``."""
    from sportsdataverse.wnba import wnba_win_prob as m

    fallback = m.wnba_win_prob_from_margin(m.wnba_predict_margin(0.0, 0.0, home_pace=1.0, away_pace=1.0, neutral=False))
    frames = []
    for _, sub in pbp.group_by("game_id", maintain_order=True):
        wp = m.wnba_in_game_win_prob(sub, fallback)
        frames.append(
            sub.with_columns(
                pl.lit(fallback, dtype=pl.Float64).alias("pregame_home_prob"),
                wp.get_column("home_win_prob").cast(pl.Float64),
            )
        )
    return pl.concat(frames).sort(["game_id", "game_play_number"])


def test_output_follows_order_index() -> None:
    df = _swapped(_built(), 100)
    out = _compile_season_wp(df, pl.DataFrame(), pl.DataFrame())
    assert out["order_index"].to_list() == list(range(out.height))
    gpn = out["game_play_number"].to_list()
    assert gpn != sorted(gpn)  # the swapped pair comes out in index order, not ESPN's
    # every play keeps its own game_play_number
    assert out.select("id", "game_play_number").sort("id").equals(df.select("id", "game_play_number").sort("id"))


def test_without_order_index_output_is_unchanged() -> None:
    """Without ``order_index`` the output matches the old compile, even from a shuffled frame."""
    pbp = _built().drop(ORDER_COLUMNS).sample(fraction=1.0, seed=7, shuffle=True)
    assert not pbp.get_column("game_play_number").is_sorted()
    out = _compile_season_wp(pbp, pl.DataFrame(), pl.DataFrame())
    assert out.equals(_old_compile(pbp))
