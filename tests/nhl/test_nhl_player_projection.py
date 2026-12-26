"""``nhl_player_projection`` on real boxscores: the constants are the fit's, and they beat the simple alternatives."""

from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nhl import nhl_player_projection
from sportsdataverse.nhl.nhl_player_projection import project_skaters, scheduled_games, skater_seasons
from tools.fit_nhl_player_projection import HOLD, TUNE, fit, pairs, score, shipped

FIXTURES = Path(__file__).parents[1] / "fixtures" / "nhl_player_projection"


@pytest.fixture(scope="module")
def boxscores() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "skater_boxscores_sample.parquet")


@pytest.fixture(scope="module")
def seasons() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "skater_seasons_2010_2026.parquet").with_columns(pl.col("season").cast(pl.Int64))


def test_the_constants_are_what_the_tuning_seasons_give(seasons):
    assert fit(pairs(seasons, TUNE)) == shipped()


def test_every_rate_beats_the_simple_alternatives_on_unseen_seasons(seasons, capsys):
    """Observed 2026-12-26: forward goals 0.0885 against 0.1802, 0.1251 and 0.1521; every line is ``ok``."""
    assert score(seasons, HOLD)
    lines = [line for line in capsys.readouterr().out.splitlines() if not line.startswith("--")]
    assert len(lines) == 16 and all(line.startswith("ok") for line in lines)


def test_seasons_count_regular_season_games_only(boxscores):
    rows = skater_seasons(boxscores)
    assert rows.height == 72  # two games of 36 skaters; the playoff game is left out
    nazar = rows.row(by_predicate=pl.col("player_id") == 8483493, named=True)
    assert (nazar["season"], nazar["team_abbrev"], nazar["position_group"]) == (2026, "CHI", "F")
    assert (nazar["gp"], nazar["goals"], nazar["assists"], nazar["share"]) == (1, 1, 1, 1)
    assert nazar["hours"] == pytest.approx((20 * 60 + 14) / 3600)


def test_one_skater_by_hand(seasons):
    """Connor McDavid's 2025-26 goals, from his three seasons before it and the league's forward rates."""
    forwards = seasons.filter(pl.col("position_group") == "F")
    top = bottom = 10.0
    for season, weight in ((2025, 1.0), (2024, 0.7), (2023, 0.5)):
        league = (
            forwards.filter(pl.col("season") == season).select(pl.col("goals").sum() / pl.col("hours").sum()).item()
        )
        his = seasons.row(by_predicate=(pl.col("season") == season) & (pl.col("player_id") == 8478402), named=True)
        top += weight * his["goals"] / league
        bottom += weight * his["hours"]
        if season == 2025:
            last = league
    row = project_skaters(seasons, 2026).row(by_predicate=pl.col("player_id") == 8478402, named=True)
    # a few skaters changed position, which moves the league rate in the fourth decimal
    assert row["goals_per_60"] == pytest.approx(last * top / bottom, rel=2e-3)
    assert row["goals"] == pytest.approx(row["goals_per_60"] * row["games"] * row["toi_per_game"] / 60)
    assert row["points"] == pytest.approx(row["goals"] + row["assists"])


def test_later_seasons_are_never_read(seasons):
    assert project_skaters(seasons, 2023).equals(project_skaters(seasons.filter(pl.col("season") < 2023), 2023))


def test_who_gets_a_row_and_how_many_games(seasons):
    projection = project_skaters(seasons, 2026)
    seen = seasons.filter(pl.col("season").is_between(2023, 2025))["player_id"].unique()
    assert set(projection["player_id"]) == set(seen) and projection["player_id"].is_unique().all()
    assert projection.null_count().sum_horizontal().item() == 0
    assert projection["games"].is_between(0, 82).all()
    longer = project_skaters(seasons, 2026, season_games=84)
    assert longer["games"].sum() == pytest.approx(projection["games"].sum() * 84 / 82)
    assert [scheduled_games(s) for s in (2013, 2021, 2026, 2027)] == [48, 56, 82, 84]


def test_the_public_function(boxscores):
    projection = nhl_player_projection(2027, boxscores=boxscores)
    assert projection.height == 72 and projection["season"].unique().to_list() == [2027]
    assert projection["points"].is_sorted(descending=True)
    pandas = nhl_player_projection(2027, boxscores=boxscores, return_as_pandas=True)
    assert isinstance(pandas, pd.DataFrame) and list(pandas.columns) == projection.columns
    with pytest.raises(ValueError, match="2013 or later"):
        nhl_player_projection(2012, boxscores=boxscores)
    with pytest.raises(ValueError, match="no regular-season boxscores of 2025"):
        nhl_player_projection(2026, boxscores=boxscores)
