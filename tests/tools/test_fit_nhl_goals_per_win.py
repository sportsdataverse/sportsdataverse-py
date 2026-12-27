"""``tools/fit_nhl_goals_per_win.py`` on the real results of 2021-22 to 2025-26: the shipped value and the one it replaced."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nhl.nhl_player_impact_constants import get_constants
from tools import fit_nhl_goals_per_win as fit

RESULTS = Path(__file__).resolve().parents[1] / "fixtures" / "nhl_player_impact" / "results_2022_2026.parquet"


@pytest.fixture(scope="module")
def all_results() -> pl.DataFrame:
    return pl.read_parquet(RESULTS)


@pytest.fixture(scope="module")
def results(all_results) -> pl.DataFrame:
    """2024-25 alone, the season the previous value was fitted on."""
    return all_results.filter(pl.col("season") == 2025)


def test_the_shipped_value_is_the_pooled_fit_of_32_clubs(all_results):
    clubs = fit.club_seasons(all_results)
    assert clubs.height == 5 * 32 and clubs["games"].unique().to_list() == [82]
    assert tuple(clubs["season"].unique().sort().to_list()) == fit.FIT_SEASONS
    assert clubs["wins"].sum() == all_results.height == 5 * 1312
    assert clubs["goal_diff"].sum() == 0
    got = fit.goals_per_win(clubs)
    assert round(got.value, 3) == get_constants("nhl").goals_per_win == 6.081
    assert round(got.se, 3) == 0.145


def test_the_previous_value_counted_the_two_new_york_clubs_as_one(results):
    merged = fit.club_seasons(results, merge_new_york=True)
    assert merged.height == 31 and merged["games"].max() == 164
    assert round(fit.goals_per_win(merged).value, 3) == fit.PREVIOUS_VALUE
    apart = fit.goals_per_win(fit.club_seasons(results))
    assert (round(apart.value, 3), round(apart.se, 3)) == (5.772, 0.336)


def test_each_season_has_its_own_intercept(results):
    # The second season is the first 700 games of the same one: fewer games, so fewer wins a club.
    short = results.head(700).with_columns(season=pl.lit(2024, dtype=results.schema["season"]))
    clubs = fit.club_seasons(pl.concat([results, short]))
    y, x = clubs["wins"].to_numpy().astype(float), clubs["goal_diff"].to_numpy().astype(float)
    design = np.column_stack([x, clubs["season"] == 2024, clubs["season"] == 2025]).astype(float)
    coef, *_ = np.linalg.lstsq(design, y, rcond=None)
    residual = y - design @ coef
    se = np.sqrt(residual @ residual / (64 - 3) * np.linalg.inv(design.T @ design)[0, 0])
    got = fit.goals_per_win(clubs)
    assert got.rows == 64 and coef[2] - coef[1] > 15
    assert got.value == pytest.approx(1 / coef[0])
    assert got.se == pytest.approx(se / coef[0] ** 2)


def test_only_finished_regular_season_games_count(results):
    schedule = results.with_columns(game_type=pl.lit("R"), game_state=pl.lit("OFF"))
    first = pl.col("game_id") == results["game_id"][0]
    second = pl.col("game_id") == results["game_id"][1]
    schedule = schedule.with_columns(
        game_type=pl.when(first).then(pl.lit("P")).otherwise("game_type"),
        game_state=pl.when(second).then(pl.lit("FUT")).otherwise("game_state"),
    )
    kept = fit.regular_season_results(pl.concat([schedule, schedule]))
    assert kept.equals(results[2:].sort("game_id"))


def test_too_few_clubs_raise(results):
    with pytest.raises(ValueError, match="too few"):
        fit.goals_per_win(fit.club_seasons(results).head(2))


def test_the_commands(capsys, monkeypatch):
    source = ["--results", str(RESULTS)]
    assert fit.main(["reproduce", *source]) == 0
    assert "pooled 2022-2026: 6.081 (SE 0.145, 160 club seasons), +0.000 from the shipped" in capsys.readouterr().out
    assert fit.main(["previous", *source]) == 0
    assert "2025, New York merged: 6.596" in capsys.readouterr().out
    assert fit.main(["fit", "--seasons", "2025", *source]) == 0
    assert "2025: 5.772 (SE 0.336, 32 club seasons), -0.309 from the shipped 6.081" in capsys.readouterr().out
    assert fit.main(["fit", "--seasons", "2021", "2025", *source]) == 1
    assert "[2021]" in capsys.readouterr().err
    monkeypatch.setattr(fit, "FIT_SEASONS", (2024, 2025))  # a fit that no longer gives the shipped value fails
    assert fit.main(["reproduce", *source]) == 1
