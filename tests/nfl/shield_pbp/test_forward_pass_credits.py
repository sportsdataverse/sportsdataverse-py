"""Shield driveChart plays and official player totals for sportsdataverse-py #415.

Captures project nfl-raw@0b7c99bd nfl/{raw,box_scores}/YEAR/GAME.json.
Each game retains every undeleted driveChart play and both teams' rushing,
passing and receiving totals for the athletes involved in the double credit.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.shield_pbp.build import build_pbp


@pytest.mark.parametrize(
    "game", ["2004_08_NYG_MIN", "2004_10_PHI_DAL", "2005_08_GB_CIN", "2005_02_BUF_TB", "2005_10_ARI_DET"]
)
def test_illegal_forward_pass_box_credits(game):
    path = Path(__file__).parent / "fixtures" / "forward_pass" / f"{game}.json.gz"
    with gzip.open(path, "rt", encoding="utf8") as f:
        capture = json.load(f)
    frame = build_pbp(capture["raw"], game_id=game).filter(pl.col("two_point_attempt") == 0)
    row = frame.filter(pl.col("play_id") == capture["play_id"]).row(0, named=True)
    # Only three games have an excess pass attempt compared with the player box.
    counted = game in {"2005_02_BUF_TB", "2005_10_ARI_DET"}
    assert row["pass_attempt"] == int(counted) and row["rush_attempt"] == 1
    if not counted:
        assert row["passer_player_name"] is row["passer_player_id"] is None
        assert row["receiver_player_name"] is row["receiver_player_id"] is None
        assert row["complete_pass"] == row["incomplete_pass"] == 0
        assert row["play_type"] == "run" and row["yards_gained"] == row["rushing_yards"]
    for player in capture["players"]:
        pid = player["gsisPlayerId"]
        passes = frame.filter(pl.col("passer_player_id") == pid)
        runs = frame.filter(pl.col("rusher_player_id") == pid)
        catches = frame.filter(pl.col("receiver_player_id") == pid)
        assert passes["pass_attempt"].sum() - passes["sack"].sum() == player["passingAttempts"]
        assert passes["complete_pass"].sum() == player["passingCompletions"]
        assert passes["passing_yards"].sum() == player["passingYards"]
        assert runs["rush_attempt"].sum() == player["rushingAttempts"]
        assert runs["rushing_yards"].sum() == player["rushingYards"]
        assert catches["complete_pass"].sum() == player["receptions"]
        assert catches["receiving_yards"].sum() == player["receptionsYards"]
