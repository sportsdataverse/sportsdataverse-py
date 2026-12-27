# tests/hockeytech/test_translation.py
"""``hockey_league_translation`` on 16,220 real moves between leagues: the numbers are the fit's, and they pass the rule."""

from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.hockeytech import hockey_league_translation
from sportsdataverse.hockeytech._translation import STATS, _SCHEMA, constants, skater_seasons, translate
from tests.hockeytech.test_crosswalk import crosswalk, feeds  # noqa: F401
from tools import fit_hockey_league_translation as tool

MOVES = Path(__file__).parents[1] / "fixtures/hockeytech/crosswalk/league_moves_2011_2026.parquet"


@pytest.fixture(scope="module")
def moves() -> pl.DataFrame:
    counts = pl.read_parquet(MOVES)
    rates = {f"{stat}_per_game": pl.col(stat) / pl.col("games") for stat in STATS}
    rates |= {f"new_{stat}_per_game": pl.col(f"new_{stat}") / pl.col("new_games") for stat in STATS}
    whole = pl.col("season", "games", "new_games").cast(pl.Int64)
    return counts.with_columns(whole, pl.selectors.float().cast(pl.Float64), hockey_id="person", **rates)


def test_the_numbers_are_what_the_fitted_seasons_give(moves):
    assert tool.fit(moves.filter(pl.col("season") <= tool.FIT_THROUGH)) == constants()


def test_the_translation_passes_its_rule_on_unseen_seasons(moves, capsys):
    """Observed 2026-12-27: points a game miss by 0.254, against 0.523 (old rate), 0.317 (newcomers), 0.494 (averages)."""
    unseen = moves.filter(pl.col("season") > tool.FIT_THROUGH)
    assert unseen.height == 3685
    assert tool.score(tool.with_alternatives(unseen, constants()))
    assert "WORSE" not in capsys.readouterr().out


def test_the_rule_fails_a_translation_worse_on_one_pair(moves, capsys):
    """The same rates, except that ECHL skaters going up are given their old ones: worse there, better overall."""
    unseen = tool.with_alternatives(moves.filter(pl.col("season") > tool.FIT_THROUGH), constants())
    up = (pl.col("from_league") == "echl") & (pl.col("to_league") == "ahl")
    spoiled = {
        f"translated_{s}_per_game": pl.when(up)
        .then(pl.col(f"{s}_per_game"))
        .otherwise(pl.col(f"translated_{s}_per_game"))
        for s in ("points", *STATS)
    }
    assert not tool.score(unseen.with_columns(**spoiled))
    assert "echl to ahl than newcomers" in capsys.readouterr().out


def test_one_skater_by_hand(crosswalk):  # noqa: F811
    """An AHL skater's 2025-26 goals in the NHL, from the shipped numbers."""
    nhl = hockey_league_translation(crosswalk, "nhl", 2027)
    row = nhl.filter(from_league="ahl").row(0, named=True)
    numbers, games = constants(), row["games"]
    ahl, to = numbers["leagues"]["ahl"]["goals"], numbers["leagues"]["nhl"]["goals"]
    weight = games / (games + numbers["games_of_usual"]["goals"])
    usual = to[row["position_group"]] * ahl["source"]
    expected = weight * row["goals_per_game"] * to["level"] / ahl["level"] + (1 - weight) * usual
    assert row["translated_goals_per_game"] == pytest.approx(expected)
    assert row["translated_points_per_game"] == pytest.approx(
        row["translated_goals_per_game"] + row["translated_assists_per_game"]
    )
    assert row["past_moves"] == 1853
    before = crosswalk.filter(hockey_id=row["hockey_id"], league="ahl", season=2026)
    assert before["goals"].sum() == pytest.approx(row["goals_per_game"] * games)


def test_who_is_translated(crosswalk):  # noqa: F811
    up = hockey_league_translation(crosswalk, "nhl", 2027)
    assert up.schema == pl.Schema(_SCHEMA)
    assert set(up["from_league"]) == {"ahl", "echl"} and (up["games"] >= 20).all()
    assert up["translated_points_per_game"].is_sorted(descending=True) and not up.null_count().sum_horizontal().item()
    skaters = skater_seasons(crosswalk)
    goalies = crosswalk.filter(pl.col("position").str.starts_with("G"))["hockey_id"].unique()
    assert goalies.len() > 0 and not skaters["hockey_id"].is_in(goalies.implode()).any()
    everyone = hockey_league_translation(crosswalk, "nhl", 2027, min_games=1)
    assert everyone.height == skaters.filter(pl.col("season") == 2026, pl.col("league") != "nhl").height
    down = hockey_league_translation(crosswalk, "echl", 2027, return_as_pandas=True)
    assert isinstance(down, pd.DataFrame) and "echl" not in set(down["from_league"])


def test_a_player_without_a_position_is_left_out(crosswalk):  # noqa: F811
    unknown = crosswalk.with_columns(position=pl.lit(None, pl.String))
    assert skater_seasons(unknown).is_empty()


def test_a_better_league_lowers_the_rate():
    same = {"position_group": "F", "games": 60, "goals_per_game": 0.5, "assists_per_game": 0.5}
    down_the_ladder = ["nhl", "ahl", "echl", "sphl"]
    rows = pl.DataFrame([{**same, "from_league": "whl", "to_league": league} for league in down_the_ladder])
    points = translate(rows, constants()).select(pl.sum_horizontal(f"translated_{s}_per_game" for s in STATS))
    assert points.to_series().is_sorted() and points.to_series().n_unique() == 4


def test_what_is_refused(crosswalk):  # noqa: F811
    for league in ("pwhl", "chl", "nba"):
        with pytest.raises(ValueError, match="no translation to"):
            hockey_league_translation(crosswalk, league, 2027)
    with pytest.raises(ValueError, match="no skater of 2027"):
        hockey_league_translation(crosswalk, "nhl", 2028)
