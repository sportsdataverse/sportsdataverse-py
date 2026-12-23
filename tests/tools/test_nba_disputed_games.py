import json
from pathlib import Path

import polars as pl
import pytest

from tools.nba_disputed_games import GAMES, disputed, inspect_game

CAPTURE = Path(__file__).parents[1] / "fixtures" / "nba_disputes"
LEDGER = json.loads((CAPTURE / "producer_ledger.json").read_bytes())


@pytest.mark.parametrize(("year", "expected"), [(1997, [40, 0, 4]), (2004, [0])])
def test_new_captures_still_reproduce_the_producer_hold(year, expected):
    games = [inspect_game(CAPTURE, year, gid) for gid in GAMES[year]]
    assert all(disputed(game) for game in games)
    assert [len(game.pop("review_order_indices")) for game in games] == expected
    assert all(game.pop("review_possession_numbers") == [] for game in games)
    assert games == LEDGER[str(year)]


def test_missing_game_cannot_clear_a_hold():
    with pytest.raises(ValueError, match="game sources"):
        inspect_game(CAPTURE, 2004, GAMES[1997][0])


def test_score_reassignment_can_leave_game_totals_unchanged(tmp_path):
    for path in CAPTURE.glob("*_2004.parquet"):
        (tmp_path / path.name).write_bytes(path.read_bytes())
    path = tmp_path / "nba_possessions_2004.parquet"
    rows = pl.read_parquet(path)
    team = rows["offense_team_id"][0]
    same = rows.filter(pl.col("offense_team_id") == team)
    miss = same.filter(pl.col("points") == 0)["possession_number"][0]
    basket = same.filter(pl.col("points") == 2)["possession_number"][0]
    n = pl.col("possession_number")
    rows.with_columns(points=pl.when(n == miss).then(2).when(n == basket).then(0).otherwise("points")).write_parquet(
        path
    )
    result = inspect_game(tmp_path, 2004, GAMES[2004][0])
    assert result["home"] == LEDGER["2004"][0]["home"]
    assert result["away"] == LEDGER["2004"][0]["away"]
    assert result["review_possession_numbers"] == sorted([miss, basket])
    rows.with_columns(possession_number=pl.when(n != miss).then(n)).write_parquet(path)
    with pytest.raises(ValueError, match="possession or event key"):
        inspect_game(tmp_path, 2004, GAMES[2004][0])
