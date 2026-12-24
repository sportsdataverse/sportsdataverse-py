"""Arena-corrected shot locations on the whole 2009-10 regular season, the season its rinks disagreed most.

``arena_shots_2010.parquet`` holds every unblocked shot with a location. ``mp_arena_moves_2010.csv`` is the mean
change MoneyPuck.com's own arena correction makes at each rink that season, from its public shot file.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nhl import nhl_arena_adjusted_shots
from sportsdataverse.nhl.nhl_arena import _season_shifts, _shots

FIX = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact"


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "arena_shots_2010.parquet")


@pytest.fixture(scope="module")
def moved(pbp: pl.DataFrame) -> pl.DataFrame:
    """Each shot's two locations beside its play."""
    out = nhl_arena_adjusted_shots(pbp)
    assert out.height == pbp.height == 104_081
    assert out.null_count().sum_horizontal().item() == 0
    return out.join(pbp, on=["game_id", "event_id"], validate="1:1").with_columns(
        move=pl.col("arena_adjusted_distance") - pl.col("distance"),
        sign=pl.when(pl.col("event_team_abbr") == pl.col("home_abbr")).then(1).otherwise(-1),
    )


def test_rinks_move_as_moneypucks_correction_moves_them(moved: pl.DataFrame) -> None:
    """Observed correlation .948 over the 30 rinks; Madison Square Garden is the outlier in both (+8.9 and +10.0)."""
    theirs = pl.read_csv(FIX / "mp_arena_moves_2010.csv")
    j = moved.group_by("home_abbr").agg(pl.col("move").mean()).join(theirs, on="home_abbr").sort("move")
    assert j.height == 30
    assert np.corrcoef(j["move"], j["mean_move"])[0, 1] > 0.9
    assert j["home_abbr"][-1] == "NYR" and j["mean_move"].max() == j["mean_move"][-1]


def test_a_fit_on_half_the_season_evens_out_the_other_half(pbp: pl.DataFrame) -> None:
    """Fitted on one half of the games and judged on the other, the spread between rinks falls by over half."""

    def spread(shots: pl.DataFrame, distance: str) -> float:
        home = shots.group_by(team="home_abbr").agg(home=pl.col(distance).mean())
        road = shots.group_by(team="away_abbr").agg(road=pl.col(distance).mean())
        return home.join(road, on="team").select((pl.col("home") - pl.col("road")).std()).item()

    shots = _shots(pbp).filter(pl.col("_zone"))
    half = pl.col("game_id") % 2 == 0
    for fitted, unseen in ((shots.filter(half), shots.filter(~half)), (shots.filter(~half), shots.filter(half))):
        distance, rink = unseen["distance"].to_numpy(), unseen["home_abbr"].to_numpy()
        fixed = distance.copy()
        for team, (at, by) in _season_shifts(fitted).items():
            here = rink == team
            fixed[here] += np.interp(distance[here], at, by)
        assert spread(unseen.with_columns(fixed=pl.Series(fixed)), "fixed") < 0.55 * spread(unseen, "distance")


def test_a_shot_moves_along_its_own_line_to_the_net(moved: pl.DataFrame) -> None:
    out = pl.col("arena_adjusted_x") * pl.col("sign")
    seen = moved.with_columns(
        before=pl.arctan2(pl.col("y_fixed"), 89 - pl.col("x_fixed") * pl.col("sign")),
        after=pl.arctan2(pl.col("arena_adjusted_y"), 89 - out),
        back=((89 - out) ** 2 + pl.col("arena_adjusted_y") ** 2).sqrt(),
    ).filter(pl.col("arena_adjusted_distance") > 0)
    assert (seen["before"] - seen["after"]).abs().max() < 1e-9
    assert (seen["back"] - seen["arena_adjusted_distance"]).abs().max() < 1e-9
    assert (moved["arena_adjusted_x"].abs() == moved["arena_adjusted_x_abs"]).all()
    assert (moved["arena_adjusted_y"].abs() == moved["arena_adjusted_y_abs"]).all()


def test_only_offensive_zone_shots_move(moved: pl.DataFrame) -> None:
    along = pl.col("x_fixed") * pl.col("sign")
    outside = moved.filter((along <= 25) | (along >= 89))
    assert outside.height > 1000 and outside["move"].abs().max() == 0
    assert outside.select((pl.col("arena_adjusted_x") - pl.col("x_fixed")).abs().max()).item() < 1e-9


def test_seasons_are_fitted_apart_and_a_few_games_are_left_alone(pbp: pl.DataFrame, moved: pl.DataFrame) -> None:
    few = pbp.filter(pl.col("game_id") <= pbp["game_id"].min() + 60)
    same = nhl_arena_adjusted_shots(few)
    assert (same["arena_adjusted_distance"] == same["distance"]).all()
    # another season beside it changes nothing in this one
    other = few.with_columns(season=pl.lit("20102011"), game_id=pl.col("game_id") + 1_000_000)
    both = nhl_arena_adjusted_shots(pl.concat([pbp, other]))
    first = both.filter(pl.col("game_id") < 2010000000)
    assert first.equals(moved.select(first.columns))
    assert nhl_arena_adjusted_shots(pbp.head(0)).height == 0


def test_a_missing_column_is_named(pbp: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="home_abbr"):
        nhl_arena_adjusted_shots(pbp.drop("home_abbr"))
    with pytest.raises(ValueError, match="y_fixed"):
        nhl_arena_adjusted_shots(pbp.drop("y_fixed"))


def test_the_2020_playoffs_are_left_out_of_the_fit_and_the_correction(pbp: pl.DataFrame) -> None:
    """These games' own shots, relabelled as played in the Toronto and Edmonton bubbles: no rink's habits apply."""
    ids = pbp["game_id"].unique().sort()
    bubble = ids[:100].to_list()
    new = {g: 2019030000 + n for n, g in enumerate(bubble)}
    out = nhl_arena_adjusted_shots(pbp.with_columns(pl.col("game_id").replace(new)))
    there = out.filter(pl.col("game_id") // 10_000 == 201903)
    was = pbp.with_columns(pl.col("game_id").replace(new)).join(there, on=["game_id", "event_id"])
    assert was.height > 7_000
    assert (was["arena_adjusted_distance"] - was["distance"]).abs().max() == 0
    rest = nhl_arena_adjusted_shots(pbp.filter(~pl.col("game_id").is_in(bubble)))
    order = ["game_id", "event_id"]
    mine = out.filter(pl.col("game_id") // 10_000 != 201903).sort(order)
    assert mine.equals(rest.sort(order))


def test_no_shot_is_moved_past_the_side_boards(moved: pl.DataFrame) -> None:
    """Unlimited, the correction puts some of these shots 49 feet from the middle of an 85-foot rink."""
    inside = moved.filter(pl.col("y_fixed").abs() <= 42.5)
    assert inside["arena_adjusted_y"].abs().max() <= 42.5 + 1e-9
    assert (inside["arena_adjusted_y"].abs() > 42.5 - 1e-9).sum() > 10  # some do stop there
