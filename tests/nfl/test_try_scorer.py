"""Scorer and model state from captured 2014-26 ESPN plays, checked against nflverse.

try_scorer.parquet projects the ESPN season PBP to the try inputs. The 29
verified rows include the nflverse touchdown and following try team. Match
the game and play IDs, except 2014 GB at CHI, where the Rodgers to Cobb
touchdown is 3318 and Crosby's kick 3351 (ESPN folded both into 3367).
The other 17 include five two-point returns and twelve unclear score changes.
"""

from pathlib import Path

import polars as pl

from sportsdataverse.football.try_scorer import touchdown_by_start_team
from sportsdataverse.nfl.nfl_pbp import _espn_try_view

CAPTURE = Path(__file__).parent / "fixtures" / "try_scorer.parquet"


def test_espn_try_uses_nflverse_scorer_margin_and_timeouts():
    plays = pl.read_parquet(CAPTURE).filter(pl.col("nflverse_try_team").is_not_null())
    assert plays.height == 29
    for game in plays.partition_by("game_id"):
        view = _espn_try_view(game, game["game_id"][0], [])
        for play, state in zip(game.to_dicts(), view.to_dicts(), strict=True):
            team = play["nflverse_try_team"]
            home = team == play["homeTeamAbbrev"].replace("WSH", "WAS")
            assert home or team == play["awayTeamAbbrev"].replace("WSH", "WAS")
            scorer = play["homeTeamId" if home else "awayTeamId"]
            assert state["posteam"] == str(scorer)
            assert state["defteam"] == str(play["awayTeamId" if home else "homeTeamId"])
            margin = play["start.homeScore"] - play["start.awayScore"]
            assert state["score_differential"] == 6 + (margin if home else -margin)
            pos, opp = play["start.posTeamTimeouts"], play["start.defPosTeamTimeouts"]
            assert (state["posteam_timeouts_remaining"], state["defteam_timeouts_remaining"]) == (
                (pos, opp) if scorer == play["start.pos_team.id"] else (opp, pos)
            )


def test_return_on_try_does_not_steal_touchdown_and_unclear_scores_fall_back():
    plays = pl.read_parquet(CAPTURE).filter(pl.col("nflverse_try_team").is_null())
    side = plays.select(touchdown_by_start_team(plays).alias("side"))["side"]
    assert side.null_count() == 12
    assert len(side.drop_nulls()) == 5
    assert side.drop_nulls().equals(plays.filter(side.is_not_null())["offense_score_play"])
    for game in plays.partition_by("game_id"):
        view = _espn_try_view(game, game["game_id"][0], [])
        for play, state in zip(game.to_dicts(), view.to_dicts(), strict=True):
            key = "start.pos_team.id" if play["offense_score_play"] else "start.def_pos_team.id"
            assert state["posteam"] == str(play[key])
