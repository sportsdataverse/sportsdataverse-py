"""PWHL arena correction on every shot on goal of 2024-25 and 2025-26 (``arena_shots.parquet``)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.pwhl import pwhl_arena_adjusted_shots
from sportsdataverse.pwhl._impact_contract import adapt_pwhl_pbp

FIX = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact"


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "arena_shots.parquet")


def test_only_the_season_whose_rinks_disagree_is_corrected(pbp: pl.DataFrame) -> None:
    """2024-25: six rinks 2.9 feet apart (one sd) against .8 of chance. 2025-26: .80 against .84, so nothing moves."""
    plays = adapt_pwhl_pbp(pbp)
    out = pwhl_arena_adjusted_shots(pbp).join(plays, on=["game_id", "event_id"], validate="1:1")
    assert out.height == pbp.height == 13_109
    out = out.with_columns(move=pl.col("arena_adjusted_distance") - pl.col("distance"))
    assert out.filter(pl.col("season") == 20252026)["move"].abs().max() == 0
    rinks = dict(out.filter(pl.col("season") == 20242025).group_by("home_abbr").agg(pl.col("move").mean()).rows())
    assert len(rinks) == 6
    # Minnesota's and Ottawa's scorers put shots near the net, Boston's and Montréal's far from it
    assert rinks["Minnesota Frost"] > 2 and rinks["Ottawa Charge"] > 1.5
    assert rinks["Boston Fleet"] < -2 and rinks["Montréal Victoire"] < -2


def test_a_corrected_shot_stays_on_its_own_side_of_the_ice(pbp: pl.DataFrame) -> None:
    """The feed's fixed coordinates turn the rink half round, so its plain ``y`` is the mirror image of them."""
    plays = adapt_pwhl_pbp(pbp)
    assert plays.sort("event_id")["y_fixed"].sum() == pytest.approx(pbp["y_coord_fixed"].sum())
    out = pwhl_arena_adjusted_shots(pbp).join(plays, on=["game_id", "event_id"], validate="1:1")
    still = out.filter(pl.col("season") == 20252026)
    assert (still["arena_adjusted_y"] - still["y_fixed"]).abs().max() < 1e-9
    assert (still["arena_adjusted_x"] - still["x_fixed"]).abs().max() < 1e-9
    wide = out.filter(pl.col("y_fixed").abs() > 1, pl.col("arena_adjusted_distance") > 0)
    assert wide.height > 10_000
    assert (wide["arena_adjusted_y"].sign() == wide["y_fixed"].sign()).all()
