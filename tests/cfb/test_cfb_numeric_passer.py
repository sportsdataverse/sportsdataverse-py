"""ESPN summaries and roster rows from cfbfastR-cfb-raw@e76013546f for #415."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.cfb.cfb_player_ids import _fill_sole_passer

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")
FIX = Path(__file__).parent / "fixtures" / "player_ids"


def _capture(game):
    with gzip.open(FIX / f"numeric_{game}.json.gz", "rt", encoding="utf8") as f:
        raw = json.load(f)
    roster = raw.pop("roster")
    proc = CFBPlayProcess(gameId=game, join_participants=False, game_roster=roster)
    proc.espn_cfb_pbp(summary=raw)
    proc.run_processing_pipeline()
    return proc.plays_frame, raw["boxscore"], roster


def test_summers_matches_the_roster_and_the_entire_passing_line():
    frame, box, roster = _capture(292480221)
    target = pl.col("id").is_in([292480221003, 292480221004])
    assert frame.filter(target).select("text", "passer_player_name", "passer_player_id").rows() == [
        ("- 6 pass incomplete.", "Brandon Summers", 169492),
        (
            "- 6 pass complete to - 8 for 4 yards to the YngSt 28, tackled by Jovani Chappel and Max Gruder.",
            "Brandon Summers",
            169492,
        ),
    ]
    # The original release has no names or ids for these throws.
    original = frame.with_columns(
        pl.when(target).then(None).otherwise(pl.col(c)).alias(c) for c in ("passer_player_name", "passer_player_id")
    )
    absent_id = original.with_columns(pl.when(pl.col("id") != 292480221022).then(pl.col("id")))
    for partial, players in [
        (original, []),
        (original.filter(pl.col("id") != 292480221022), roster),
        (absent_id, roster),
    ]:
        assert _fill_sole_passer(partial, box, players).filter(target)["passer_player_name"].null_count() == 2


def test_jenkins_totals_match_but_his_jersey_does_not():
    frame, _, _ = _capture(283342348)
    assert frame.filter(pl.col("id") == 283342348164).select("passer_player_name", "passer_player_id").row(0) == (
        None,
        None,
    )
